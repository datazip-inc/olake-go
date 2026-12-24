package pipeline

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

// codePanicRecovered names a panic recovered on a goroutine of the pipeline: a bug, not the data.
const codePanicRecovered = "destination.panic_recovered"

// Options configures one Thread. The row index is not here: it is private to the Iceberg table.
type Options struct {
	Backfill                 bool
	ThreadID                 string
	ApplyFilter              bool // CDC, incremental, and backfill of sources that can't push the filter
	KeepDeletesThroughFilter bool // Kafka: (<filter>) OR _op_type = 'd'
}

// Option sets one of a Thread's Options.
type Option func(*Options)

// WithBackfill marks an insert-only unit: a backfill chunk.
func WithBackfill(backfill bool) Option {
	return func(options *Options) { options.Backfill = backfill }
}

// WithThreadID sets the unit's ID, today's thread ID.
func WithThreadID(threadID string) Option {
	return func(options *Options) { options.ThreadID = threadID }
}

// WithApplyFilter makes the Thread apply its stream's filter.
func WithApplyFilter(enabled bool) Option {
	return func(options *Options) { options.ApplyFilter = enabled }
}

// WithKeepDeletesThroughFilter lets every delete pass the stream's filter (Kafka).
func WithKeepDeletesThroughFilter(enabled bool) Option {
	return func(options *Options) { options.KeepDeletesThroughFilter = enabled }
}

// Thread is one unit of work: a backfill chunk, a CDC run of one stream, an incremental run. The
// driver's goroutine calls Push and Close, never at the same time. Full batches are converted,
// filtered and written in the background, one at a time; a batch changes owner on send, so nothing
// holds a lock. Every Thread must be closed: Close waits for its batches and ends the Writer with a
// commit or an abort.
type Thread struct {
	pool   *Pool
	stream *streamOutput
	writer destination.Writer
	opts   Options

	pendingRows  []types.RawRecord // filled by Push on the driver's goroutine
	pendingBytes int64             // source bytes in pendingRows

	ctx   context.Context // NewThread's: batches are written under it
	group *utils.CxGroup  // writes the batches, one at a time, and keeps the first error

	rowsPushed, rowsFiltered, bytesPushed atomic.Int64 // this unit's share of the stats, for the rollback
	metrics                               *threadMetrics
}

// NewThread starts one unit of work on the stream's table and returns the committed state, read
// fresh. NewWriter holds the Table's lock while it reads olake_2pc (dedup_inserts included),
// reconciles the row index and (Parquet) recovers staging, as today's Setup does.
func (p *Pool) NewThread(ctx context.Context, stream types.StreamInterface, options ...Option,
) (*Thread, *types.MetadataState, error) {
	output, ok := p.outputs[stream.ID()]
	if !ok {
		return nil, nil, fmt.Errorf("stream [%s] is not part of this sync", stream.ID())
	}
	var opts Options
	for _, apply := range options {
		apply(&opts)
	}
	writer, state, err := output.table.NewWriter(ctx,
		destination.WriterOptions{ID: opts.ThreadID, Backfill: opts.Backfill})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create writer for stream[%s]: %w", stream.ID(), err)
	}
	thread := &Thread{
		pool: p, stream: output, writer: writer, opts: opts, ctx: ctx,
		pendingRows: make([]types.RawRecord, 0, p.limits.BatchRecords),
		group:       utils.NewCGroupWithLimit(ctx, 1), // one batch at a time: see sendBatch
		metrics:     newThreadMetrics(stream.ID()),
	}
	p.stats.ThreadCount.Add(1)
	return thread, state, nil
}

// Push runs on the driver's goroutine. Same trigger as today: a batch closes at BatchRecords rows
// or BatchBytes source bytes. Counters are live and roll back if the unit fails.
func (t *Thread) Push(ctx context.Context, record types.RawRecord, sourceBytes int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := context.Cause(t.group.Ctx()); err != nil {
		return err // a batch failed: the driver cancels, Close aborts
	}
	t.pool.stats.ReadCount.Add(1)
	t.rowsPushed.Add(1)
	t.pool.stats.BytesRead.Add(sourceBytes)
	t.bytesPushed.Add(sourceBytes)

	t.pendingRows = append(t.pendingRows, record)
	t.pendingBytes += sourceBytes
	if len(t.pendingRows) >= t.pool.limits.BatchRecords || t.pendingBytes >= t.pool.limits.BatchBytes {
		t.sendBatch()
	}
	return nil
}

// sendBatch hands the pending rows to the group and waits until the batch before them is done. The
// group runs one batch at a time, so rows reach Writer.Write in source order and a Thread holds at
// most two batches: the one being written and the one that waits here. That wait is the only
// backpressure on the reader.
func (t *Thread) sendBatch() {
	start := time.Now()
	defer t.metrics.since(&t.metrics.pushWait, start)
	rows := t.pendingRows
	t.group.Add(func(groupCtx context.Context) error {
		if err := groupCtx.Err(); err != nil {
			return err // canceled, or an earlier batch failed and the group keeps its error
		}
		// t.ctx, not groupCtx: that one ends when Close has waited for the group, and Commit still
		// works on what the Writer opened here.
		return t.writeBatch(t.ctx, rows)
	})
	t.pendingRows = make([]types.RawRecord, 0, t.pool.limits.BatchRecords) // never touch the sent slice again
	t.pendingBytes = 0
}

// recoverPanic turns a panic into *err, naming who panicked, with the stack: it fails the unit and
// not the process. Every goroutine of the unit defers it itself: recover works only there.
func recoverPanic(who string, err *error) {
	if recovered := recover(); recovered != nil {
		*err = errs.Precondition(errs.InternalError, codePanicRecovered,
			fmt.Errorf("panic in %s: %v\n%s", who, recovered, debug.Stack()))
	}
}

// writeBatch: TOAST fill → convert → filter → Writer.Write, for one batch.
func (t *Thread) writeBatch(ctx context.Context, rows []types.RawRecord) (err error) {
	defer recoverPanic("thread["+t.opts.ThreadID+"]", &err)
	t.metrics.batches.Add(1)
	// The resolver is called for every batch of a Writer that has one. It returns at once when the
	// batch has nothing to fill and it holds no cached values; once it holds cached values it must
	// see every row, or a later fill gets a stale value.
	resolver, _ := t.writer.(destination.ValueResolver)
	written := 0
	for len(rows) > 0 {
		readyCount := len(rows)
		if resolver != nil {
			start := time.Now()
			readyCount, err = resolver.RecoverUnavailableValues(ctx, rows, t.pool.limits.BatchBytes)
			t.metrics.since(&t.metrics.toast, start)
			if err != nil {
				return fmt.Errorf("failed to recover unavailable values: %w", err)
			}
			if readyCount < 1 || readyCount > len(rows) { // the contract is "at least 1": never loop on 0
				return fmt.Errorf("value resolver filled %d of %d records", readyCount, len(rows))
			}
		}
		records, err := t.toArrow(ctx, rows[:readyCount]) // one record per chunk, in chunk order
		if err != nil {
			return err
		}
		t.metrics.rows.Add(int64(readyCount))
		if records, err = t.filterRecords(ctx, records); err != nil {
			return err
		}
		for recordIndex, record := range records {
			written += int(record.NumRows())
			if err := t.write(ctx, record); err != nil { // the Writer owns record from here
				releaseRecords(records[recordIndex+1:])
				return err
			}
		}
		rows = rows[readyCount:]
	}
	logger.Infof("Thread[%s]: successfully wrote %d records", t.opts.ThreadID, written)
	return nil
}

// write hands one record to the Writer.
func (t *Thread) write(ctx context.Context, record arrow.RecordBatch) error {
	start := time.Now()
	defer t.metrics.since(&t.metrics.write, start)
	t.metrics.records.Add(1)
	if err := t.writer.Write(ctx, record); err != nil {
		return fmt.Errorf("failed to write records: %w", err)
	}
	return nil
}

// Close ends the unit: commit when every pushed row is in the Writer's files and the driver's
// context is alive; abort otherwise. Call it once.
func (t *Thread) Close(ctx context.Context, state *types.MetadataState) (err error) {
	defer t.pool.stats.ThreadCount.Add(-1)
	defer func() {
		if err != nil {
			t.rollbackStats() // counters count committed units only
		}
		t.stream.metrics.merge(t.metrics)
	}()
	if len(t.pendingRows) > 0 && ctx.Err() == nil {
		t.sendBatch() // the last, partial batch
	}
	writeErr := t.group.Block()           // nil: every batch sent was written
	cleanup := context.WithoutCancel(ctx) // Abort only frees what the unit holds: a cancel can't skip it
	if err := errors.Join(writeErr, ctx.Err()); err != nil {
		return errors.Join(err, t.abort(cleanup)) // canceled or failed: never commit
	}
	// Footers, uploads, then the commit under the Table's lock. Under ctx, as today: a stop
	// cancels all of it.
	start := time.Now()
	err = t.writer.Commit(ctx, state)
	t.metrics.since(&t.metrics.commit, start)
	if err != nil {
		// The commit may have applied and only its answer got lost, or a cancel cut it. Abort is
		// still safe: it deletes no uploaded file, and the retry's NewWriter reads the committed
		// state.
		return errors.Join(fmt.Errorf("failed to commit: %w", err), t.abort(cleanup))
	}
	return nil
}

// abort ends the Writer without a commit.
func (t *Thread) abort(ctx context.Context) error {
	if err := t.writer.Abort(ctx); err != nil {
		return fmt.Errorf("failed to abort: %w", err)
	}
	return nil
}

// rollbackStats takes this unit's rows, filtered rows and bytes back out of the pool's counters.
func (t *Thread) rollbackStats() {
	t.pool.stats.ReadCount.Add(-t.rowsPushed.Swap(0))
	t.pool.stats.RecordsFiltered.Add(-t.rowsFiltered.Swap(0))
	t.pool.stats.BytesRead.Add(-t.bytesPushed.Swap(0))
}
