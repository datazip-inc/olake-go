package destination

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/indexdb"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/typeutils"
)

type (
	initWriter func(config any) (Writer, func(ctx context.Context), error)

	Options struct {
		Backfill                 bool
		ThreadID                 string
		ApplyFilter              bool
		KeepDeletesThroughFilter bool
		// TableIndex maps _olake_id to the row's location in the destination table.
		TableIndex types.StreamIndex
	}

	ThreadOptions func(opt *Options)
	writerSchema  struct {
		mu          sync.RWMutex
		schema      any
		streamIndex types.StreamIndex
	}

	Stats struct {
		TotalRecordsToSync atomic.Int64 // total record that are required to sync
		ReadCount          atomic.Int64 // records that got read
		RecordsFiltered    atomic.Int64 // records that got filtered
		ThreadCount        atomic.Int64 // total number of writer threads
		BytesRead          atomic.Int64 // source bytes read (added live per record via Push, rolled back on chunk/run failure)
	}

	WriterPool struct {
		stats        *Stats
		initWriter   initWriter
		shutdown     func(ctx context.Context)
		writerSchema sync.Map
		batchSize    int64
	}

	// writer thread used by reader
	WriterThread struct {
		stats          *Stats
		buffer         []types.RawRecord
		threadID       string
		writer         Writer
		batchSize      int64
		streamArtifact *writerSchema
		group          *utils.CxGroup
		// recordsPushed / recordsFiltered / bytesPushed track this thread's own
		// contribution to the pool-wide ReadCount / RecordsFiltered / BytesRead
		// stats. The stats are updated live as records are read; if the chunk/run
		// fails (or is retried), Close rolls these contributions back so the stats —
		// and the RPS derived from them — reflect only committed data.
		recordsPushed   atomic.Int64
		recordsFiltered atomic.Int64
		bytesPushed     atomic.Int64
		bufferBytes     int64 // source bytes currently held in buffer (for byte-based flush)
		// flattenQueue and flattenGroup are set when the stream is normalized: Push sends records to a
		// goroutine that flattens and buffers them. While it runs, only it touches buffer and bufferBytes.
		flattenQueue chan pushedRecord
		flattenGroup *utils.CxGroup
	}

	// pushedRecord is a record waiting in flattenQueue, with the source bytes Push was given for it.
	pushedRecord struct {
		record      types.RawRecord
		sourceBytes int64
	}
)

// flattenQueueSize is kept small: queued records are not flattened yet and their bytes are not in
// bufferBytes, so a thread holds up to flattenQueueSize+2 of them outside MaxDestinationBatchBytes.
const flattenQueueSize = 2

var RegisteredWriters = map[types.DestinationType]initWriter{}

func WithBackfill(backfill bool) ThreadOptions {
	return func(opt *Options) {
		opt.Backfill = backfill
	}
}

func WithThreadID(threadID string) ThreadOptions {
	return func(opt *Options) {
		opt.ThreadID = threadID
	}
}
func WithApplyFilter(applyFilter bool) ThreadOptions {
	return func(opt *Options) {
		opt.ApplyFilter = applyFilter
	}
}

func WithKeepDeletesThroughFilter(keep bool) ThreadOptions {
	return func(opt *Options) {
		opt.KeepDeletesThroughFilter = keep
	}
}

// NewWriterPool manages a destination's shared resources (e.g., Iceberg JVM) and connection health.
// It initializes global state, runs checks, and provides thread-level writers. Call Close() to clean up.
func NewWriterPool(ctx context.Context, config *types.WriterConfig, syncStreams []types.StreamInterface, batchSize int64) (*WriterPool, error) {
	initWriter, found := RegisteredWriters[config.Type]
	if !found {
		return nil, errs.Precondition(errs.ConfigInvalid, codeDestinationTypeInvalid,
			fmt.Errorf("invalid destination type has been passed [%s]", config.Type))
	}

	adapter, shutdown, err := initWriter(config.WriterConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize destination: %w", err)
	}
	pool := &WriterPool{
		stats: &Stats{
			TotalRecordsToSync: atomic.Int64{},
			ThreadCount:        atomic.Int64{},
			ReadCount:          atomic.Int64{},
			RecordsFiltered:    atomic.Int64{},
		},
		initWriter: initWriter,
		shutdown:   shutdown,
		batchSize:  batchSize,
	}

	stopCheck := logger.TrackTiming("destination", "check")
	err = adapter.Check(ctx)
	stopCheck()
	if err != nil {
		// TODO: shut the pool down before returning; a failed Check leaves the writer, such as Iceberg's JVM, running.
		return nil, fmt.Errorf("failed to test destination: %w", err)
	}

	for _, stream := range syncStreams {
		artifact := &writerSchema{
			mu:     sync.RWMutex{},
			schema: nil,
		}

		if !stream.AppendModeEnabled() && stream.GetUpdateType().NeedsTableIndex(config.Type) {
			streamIndex, err := indexdb.Open(stream)
			if err != nil {
				pool.Shutdown(ctx)
				return nil, err
			}
			artifact.streamIndex = streamIndex
		}

		pool.writerSchema.Store(stream.ID(), artifact)
	}

	return pool, nil
}

// Shutdown tears down destination-level process resources (like the Iceberg Java server)
func (w *WriterPool) Shutdown(ctx context.Context) {
	w.writerSchema.Range(func(key, value any) bool {
		if artifact, ok := value.(*writerSchema); ok && artifact.streamIndex != nil {
			if err := artifact.streamIndex.Close(); err != nil {
				logger.Errorf("failed to close stream index for stream[%v]: %s", key, err)
			}
		}
		return true
	})

	if w.shutdown != nil {
		w.shutdown(ctx)
	}
}

func (w *WriterPool) AddRecordsToSyncStats(count int64) {
	w.stats.TotalRecordsToSync.Add(count)
}

func (w *WriterPool) GetStats() *Stats {
	return w.stats
}

func (w *WriterPool) NewWriter(ctx context.Context, stream types.StreamInterface, options ...ThreadOptions) (*WriterThread, *types.MetadataState, error) {
	w.stats.ThreadCount.Add(1)

	opts := &Options{}
	for _, one := range options {
		one(opts)
	}

	rawStreamArtifact, ok := w.writerSchema.Load(stream.ID())
	if !ok {
		return nil, nil, fmt.Errorf("failed to get stream artifacts for stream[%s]", stream.ID())
	}

	streamArtifact, ok := rawStreamArtifact.(*writerSchema)
	if !ok {
		return nil, nil, fmt.Errorf("failed to convert raw stream artifact[%T] to *StreamArtifact struct", rawStreamArtifact)
	}

	// Threads of one stream share the stream's index; it is nil in equality mode.
	// TODO: can we pass things through contexts like streamContext ?
	opts.TableIndex = streamArtifact.streamIndex

	writerThread, prevStreamState, err := func() (Writer, *types.MetadataState, error) {
		// init writer and point it at the config parsed once at pool creation,
		// shared read-only across all writer threads.
		writerThread, _, err := w.initWriter(nil)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to initialize writer: %w", err)
		}

		// setup table and schema
		streamArtifact.mu.Lock()
		defer streamArtifact.mu.Unlock()

		threadSchema, prevStreamState, err := writerThread.Setup(ctx, stream, streamArtifact.schema, opts)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create writer thread: %w", err)
		}

		if streamArtifact.schema == nil {
			// First thread for this stream: cache the schema so subsequent threads
			// skip parsing the schema out of the GET_OR_CREATE_TABLE response.
			// metadataState is intentionally NOT cached, every NewWriter call must
			// receive a fresh olake_2pc snapshot from Java so that retries see the
			// up-to-date committed chunk IDs / cursor positions.
			streamArtifact.schema = threadSchema
		}

		return writerThread, prevStreamState, nil
	}()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to setup writer thread: %w", err)
	}

	thread := &WriterThread{
		buffer:         []types.RawRecord{},
		batchSize:      w.batchSize,
		threadID:       opts.ThreadID,
		writer:         writerThread,
		stats:          w.stats,
		streamArtifact: streamArtifact,
		group:          utils.NewCGroupWithLimit(ctx, 1), // currently only one thread (To make sure flush can run parallel when buffer filling)
	}
	thread.startFlattening(ctx, stream)
	return thread, prevStreamState, nil
}

// Push buffers a record (directly, or through the flatten goroutine) and updates the live stats. sourceBytes
// is the record's source read size (0 if the driver does not report it). Buffer batching
// flushes when buffered source bytes would exceed MaxDestinationBatchBytes. sourceBytes
// is added live to stats and rolled back by Close if the chunk/run fails (see rollbackStats).
func (wt *WriterThread) Push(ctx context.Context, record types.RawRecord, sourceBytes int64) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wt.group.Ctx().Done():
		// if group context is done, return the group err (retry error as there can be rate limits on s3)
		if wt.flattenQueue != nil {
			// the flatten goroutine adds the flushes: it returns the group err once it stops adding them
			return wt.flattenGroup.Block()
		}
		return wt.group.Block()
	default:
		wt.stats.ReadCount.Add(1)
		wt.recordsPushed.Add(1)
		if sourceBytes != 0 {
			wt.stats.BytesRead.Add(sourceBytes)
			wt.bytesPushed.Add(sourceBytes)
		}
		if wt.flattenQueue == nil {
			wt.bufferRecord(record, sourceBytes)
			return nil
		}
		select {
		case wt.flattenQueue <- pushedRecord{record: record, sourceBytes: sourceBytes}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-wt.flattenGroup.Ctx().Done():
			return wt.flattenGroup.Block()
		}
	}
}

// bufferRecord appends a record to the buffer and starts a flush once the buffer is full.
func (wt *WriterThread) bufferRecord(record types.RawRecord, sourceBytes int64) {
	wt.buffer = append(wt.buffer, record)
	wt.bufferBytes += sourceBytes
	if len(wt.buffer) >= int(wt.batchSize) || wt.bufferBytes >= constants.MaxDestinationBatchBytes {
		buf := make([]types.RawRecord, len(wt.buffer))
		copy(buf, wt.buffer)
		clear(wt.buffer)
		wt.buffer = wt.buffer[:0]
		wt.bufferBytes = 0
		wt.group.Add(func(ctx context.Context) error {
			return wt.flush(ctx, buf)
		})
	}
}

// startFlattening starts, for a normalized stream, the goroutine that flattens records as they are pushed, so the
// buffer holds no nested source record. Its flattener's key cache lasts the thread.
func (wt *WriterThread) startFlattening(ctx context.Context, stream types.StreamInterface) {
	if !stream.NormalizationEnabled() {
		return
	}
	flattener := typeutils.NewFlattener(stream.ResolveColumnName)
	wt.flattenQueue = make(chan pushedRecord, flattenQueueSize)
	wt.flattenGroup = utils.NewCGroup(ctx)
	wt.flattenGroup.Add(func(context.Context) error {
		return wt.flattenPushed(flattener)
	})
}

// flattenPushed flattens the records Push sends and buffers them in order, until Close closes the queue.
func (wt *WriterThread) flattenPushed(flattener typeutils.Flattener) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic recovered in flattenPushed: %v", rec)
		}
	}()

	for {
		select {
		case <-wt.group.Ctx().Done():
			// a flush failed or the thread was aborted: buffer nothing more, as Push would not
			return cmp.Or(wt.group.Block(), wt.group.Ctx().Err())
		case pushed, ok := <-wt.flattenQueue:
			if !ok {
				return nil
			}
			data, flattenErr := flattener.Flatten(pushed.record.Data)
			if flattenErr != nil {
				return fmt.Errorf("failed to flatten record: %w", flattenErr)
			}
			pushed.record.Data = data
			wt.bufferRecord(pushed.record, pushed.sourceBytes)
		}
	}
}

// closeFlattening closes the queue and waits for the flatten goroutine; nil means every pushed record was buffered.
func (wt *WriterThread) closeFlattening() error {
	if wt.flattenQueue == nil {
		return nil
	}
	close(wt.flattenQueue)
	return wt.flattenGroup.Block()
}

func (wt *WriterThread) flush(ctx context.Context, buf []types.RawRecord) (err error) {
	// skip empty buffers
	if len(buf) == 0 {
		return nil
	}

	defer func() {
		if err == nil {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("panic recovered in flush: %v", rec)
			}
		}
	}()

	// create flush context
	flushCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	resolver, recovers := wt.writer.(ValueResolver)
	written := 0
	for len(buf) > 0 {
		chunk := len(buf)
		if recovers {
			if chunk, err = resolver.RecoverUnavailableValues(flushCtx, buf); err != nil {
				return fmt.Errorf("failed to recover unavailable values: %w", err)
			}
		}

		count, err := wt.write(flushCtx, buf[:chunk])
		if err != nil {
			return err
		}
		written += count
		// release the written records before the next prefix is recovered
		clear(buf[:chunk])
		buf = buf[chunk:]
	}

	logger.Infof("Thread[%s]: successfully wrote %d records", wt.threadID, written)
	return nil
}

// write filters records, evolves the schema when they need it and writes them, returning how
// many records were written after filtering.
func (wt *WriterThread) write(ctx context.Context, records []types.RawRecord) (int, error) {
	recordsCountBeforeFiltering := len(records)
	evolution, records, threadSchema, err := wt.writer.FilterAndDetectSchemaChange(ctx, records)
	if err != nil {
		return 0, fmt.Errorf("failed to filter records and detect schema change: %w", err)
	}
	filtered := int64(recordsCountBeforeFiltering - len(records))
	wt.stats.RecordsFiltered.Add(filtered)
	wt.recordsFiltered.Add(filtered)
	// TODO: after flattening record type raw_record not make sense
	if evolution {
		wt.streamArtifact.mu.Lock()
		newSchema, err := wt.writer.EvolveSchema(ctx, wt.streamArtifact.schema, threadSchema)
		if err == nil && newSchema != nil {
			wt.streamArtifact.schema = newSchema
		}
		wt.streamArtifact.mu.Unlock()
		if err != nil {
			return 0, fmt.Errorf("failed to evolve schema: %w", err)
		}
	}

	if err := wt.writer.Write(ctx, records); err != nil {
		return 0, fmt.Errorf("failed to write records: %w", err)
	}

	return len(records), nil
}

// rollbackStats removes this thread's live contribution to the pool-wide
// read/filtered/byte counters. Called when the chunk/run does not commit (failure,
// retry or abort) so the stats reflect only committed data and retried attempts are
// not double-counted.
func (wt *WriterThread) rollbackStats() {
	wt.stats.ReadCount.Add(-wt.recordsPushed.Load())
	wt.stats.RecordsFiltered.Add(-wt.recordsFiltered.Load())
	wt.stats.BytesRead.Add(-wt.bytesPushed.Load())
}

func (wt *WriterThread) Close(closeCtx context.Context, finalMetadataState any) (err error) {
	select {
	case <-closeCtx.Done():
		// Wait for the flatten goroutine and in-flight flushes so rollback below can't race their stat
		// updates. Their errors are ignored: the abort that brought us here ends the thread.
		_ = wt.closeFlattening()
		_ = wt.group.Block()
		// Aborted before commit: writer.Close releases resources without committing,
		// so nothing this thread pushed reaches the destination — roll its stats back.
		wt.rollbackStats()
		if closeErr := wt.writer.Close(closeCtx, finalMetadataState); closeErr != nil {
			return fmt.Errorf("failed to close writer: %w", closeErr)
		}
		return nil
	default:
		defer wt.stats.ThreadCount.Add(-1)

		// for canceling on flush error
		ctx, cancel := context.WithCancel(closeCtx)
		defer cancel()

		defer func() {
			if err != nil {
				cancel()
			}

			wt.streamArtifact.mu.Lock()
			defer wt.streamArtifact.mu.Unlock()

			// if error occurred, cancel the context
			if err != nil {
				cancel()
			}

			if closeErr := wt.writer.Close(ctx, finalMetadataState); closeErr != nil {
				err = utils.Ternary(err == nil, closeErr, fmt.Errorf("%w: flush error: %w", closeErr, err)).(error)
			}

			// Commit is successful only when both the final flush and writer.Close (dest
			// COMMIT) returned no error. All source bytes were already added live via
			// Push, so success needs no action; on any failure roll back this thread's
			// live read/filtered/byte stats so they count committed data only.
			if err != nil {
				wt.rollbackStats()
			}
		}()

		if err := wt.closeFlattening(); err != nil {
			// wait for its flushes before the writer closes; if a flush failed, report that
			if flushErr := wt.group.Block(); flushErr != nil {
				return fmt.Errorf("failed to flush data while closing: %w", flushErr)
			}
			return fmt.Errorf("failed to finish pushed records while closing: %w", err)
		}

		wt.group.Add(func(flushCtx context.Context) error {
			return wt.flush(flushCtx, wt.buffer)
		})

		if err := wt.group.Block(); err != nil {
			return fmt.Errorf("failed to flush data while closing: %w", err)
		}

		return nil
	}
}

func DropStreams(ctx context.Context, config *types.WriterConfig, dropStreams []types.StreamInterface) error {
	if len(dropStreams) == 0 {
		return nil
	}

	// Always drop the stream index: dropStreams carry the new update type, not the one the
	// index was built under, so a dv/pos -> eq clear would otherwise leave a stale index
	// that outlives the recreated table. Dropping a missing index is a no-op.
	for _, stream := range dropStreams {
		if err := indexdb.Drop(stream); err != nil {
			return err
		}
	}

	initWriter, found := RegisteredWriters[config.Type]
	if !found {
		return errs.Precondition(errs.ConfigInvalid, codeDestinationTypeInvalid,
			fmt.Errorf("invalid destination type has been passed [%s]", config.Type))
	}

	adapter, shutdown, err := initWriter(config.WriterConfig)
	if err != nil {
		return fmt.Errorf("failed to initialize destination: %w", err)
	}

	defer func() {
		if shutdown != nil {
			shutdown(context.Background())
		}
	}()

	if err := adapter.DropStreams(ctx, dropStreams); err != nil {
		return fmt.Errorf("failed to drop streams: %w", err)
	}

	return nil
}
