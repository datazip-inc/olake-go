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
func WithBackfill(v bool) Option { return func(o *Options) { o.Backfill = v } }

// WithThreadID sets the unit's ID, today's thread ID.
func WithThreadID(id string) Option { return func(o *Options) { o.ThreadID = id } }

// WithApplyFilter makes the Thread apply its stream's filter.
func WithApplyFilter(v bool) Option { return func(o *Options) { o.ApplyFilter = v } }

// WithKeepDeletesThroughFilter lets every delete pass the stream's filter (Kafka).
func WithKeepDeletesThroughFilter(v bool) Option {
	return func(o *Options) { o.KeepDeletesThroughFilter = v }
}

// Thread is one unit of work: a backfill chunk, a CDC run of one stream, an incremental run. Two
// goroutines use it: the driver's, which calls Push and Close (never at the same time), and the
// Thread's writer goroutine, which converts, filters and writes batch after batch. A batch
// changes owner on send, so neither holds a lock. Every Thread must be closed: Close stops the
// writer goroutine and ends the Writer with a commit or an abort.
type Thread struct {
	pool   *Pool
	stream *streamOutput
	writer destination.Writer
	opts   Options

	pendingRows  []types.RawRecord // filled by Push on the driver's goroutine
	pendingBytes int64             // source bytes in pendingRows

	toWriter   chan []types.RawRecord // Push → writer goroutine; no buffer, so Push waits
	writerDone chan struct{}          // closed when the writer goroutine exits
	writerErr  atomic.Pointer[error]  // writer goroutine's first error; Push returns it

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
		pool: p, stream: output, writer: writer, opts: opts,
		pendingRows: make([]types.RawRecord, 0, p.limits.BatchRecords),
		toWriter:    make(chan []types.RawRecord), // no buffer: see sendBatch
		writerDone:  make(chan struct{}),
		metrics:     newThreadMetrics(stream.ID()),
	}
	p.stats.ThreadCount.Add(1)
	go thread.writerLoop(ctx) // the Thread's writer goroutine
	return thread, state, nil
}

// Push runs on the driver's goroutine. Same trigger as today: a batch closes at BatchRecords rows
// or BatchBytes source bytes. Counters are live and roll back if the unit fails.
func (t *Thread) Push(ctx context.Context, rec types.RawRecord, sourceBytes int64) error {
	if err := t.writerError(); err != nil {
		return err // the writer goroutine failed: the driver cancels, Close aborts
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t.pool.stats.ReadCount.Add(1)
	t.rowsPushed.Add(1)
	t.pool.stats.BytesRead.Add(sourceBytes)
	t.bytesPushed.Add(sourceBytes)

	t.pendingRows = append(t.pendingRows, rec)
	t.pendingBytes += sourceBytes
	if len(t.pendingRows) >= t.pool.limits.BatchRecords || t.pendingBytes >= t.pool.limits.BatchBytes {
		return t.sendBatch(ctx)
	}
	return nil
}

// sendBatch gives the full batch to the writer goroutine and waits until it takes it. toWriter
// has no buffer, so a Thread holds at most two batches: the one being written and the one
// that waits here. That wait is the only backpressure on the reader.
func (t *Thread) sendBatch(ctx context.Context) error {
	start := time.Now()
	defer t.metrics.since(&t.metrics.pushWait, start)
	select {
	case t.toWriter <- t.pendingRows:
	case <-ctx.Done():
		return ctx.Err()
	}
	t.pendingRows = make([]types.RawRecord, 0, t.pool.limits.BatchRecords) // never touch the sent slice again
	t.pendingBytes = 0
	return nil
}

// writerLoop is the writer goroutine: one batch at a time, in send order, so rows reach
// Writer.Write in source order. After the first error it keeps receiving without work, so Push
// and Close never block.
func (t *Thread) writerLoop(ctx context.Context) {
	defer close(t.writerDone)
	for rows := range t.toWriter {
		if t.writerError() == nil {
			if err := t.recoverPanic(func() error { return t.writeBatch(ctx, rows) }); err != nil {
				t.writerErr.CompareAndSwap(nil, &err)
			}
		}
		clear(rows) // drop the row maps
	}
}

// recoverPanic turns a panic into an error. Convert helpers use the same wrapper, so a panic in
// any goroutine of the unit fails the unit and not the process.
func (t *Thread) recoverPanic(fn func() error) error {
	return recoverPanic("thread["+t.opts.ThreadID+"]", fn)
}

// recoverPanic runs fn and turns a panic into an error naming who panicked, with the stack.
func recoverPanic(who string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errs.Precondition(errs.InternalError, codePanicRecovered,
				fmt.Errorf("panic in %s: %v\n%s", who, r, debug.Stack()))
		}
	}()
	return fn()
}

// writeBatch: TOAST fill → convert → filter → Writer.Write, for one batch.
func (t *Thread) writeBatch(ctx context.Context, rows []types.RawRecord) error {
	t.metrics.batches.Add(1)
	// The resolver is called for every batch of a Writer that has one. It returns at once when the
	// batch has nothing to fill and it holds no cached values; once it holds cached values it must
	// see every row, or a later fill gets a stale value.
	resolver, _ := t.writer.(destination.ValueResolver)
	written := 0
	for len(rows) > 0 {
		n := len(rows)
		if resolver != nil {
			start := time.Now()
			var err error
			n, err = resolver.RecoverUnavailableValues(ctx, rows, t.pool.limits.BatchBytes)
			t.metrics.since(&t.metrics.toast, start)
			if err != nil {
				return fmt.Errorf("failed to recover unavailable values: %w", err)
			}
			if n < 1 || n > len(rows) { // the contract is "at least 1": never loop on 0
				return fmt.Errorf("value resolver filled %d of %d records", n, len(rows))
			}
		}
		recs, err := t.toArrow(ctx, rows[:n]) // one record per chunk, in chunk order
		if err != nil {
			return err
		}
		t.metrics.rows.Add(int64(n))
		if recs, err = t.filterRecords(ctx, recs); err != nil {
			return err
		}
		for i, rec := range recs {
			written += int(rec.NumRows())
			if err := t.write(ctx, rec); err != nil { // the Writer owns rec from here
				releaseRecords(recs[i+1:])
				return err
			}
		}
		rows = rows[n:]
	}
	logger.Infof("Thread[%s]: successfully wrote %d records", t.opts.ThreadID, written)
	return nil
}

// write hands one record to the Writer.
func (t *Thread) write(ctx context.Context, rec arrow.RecordBatch) error {
	start := time.Now()
	defer t.metrics.since(&t.metrics.write, start)
	t.metrics.records.Add(1)
	if err := t.writer.Write(ctx, rec); err != nil {
		return fmt.Errorf("failed to write records: %w", err)
	}
	return nil
}

// Close ends the unit: commit when every pushed row is in the Writer's files, the writer goroutine
// didn't fail and the driver's context is alive; abort otherwise. Call it once.
func (t *Thread) Close(ctx context.Context, state *types.MetadataState) (err error) {
	defer t.pool.stats.ThreadCount.Add(-1)
	defer func() {
		if err != nil {
			t.rollbackStats() // counters count committed units only
		}
		t.stream.metrics.merge(t.metrics)
	}()
	t.stopWriter(ctx)
	cleanup := context.WithoutCancel(ctx) // Abort only frees what the unit holds: a cancel can't skip it
	if err := errors.Join(t.writerError(), ctx.Err()); err != nil {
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

// stopWriter sends the last partial batch, closes toWriter and waits for the writer goroutine.
func (t *Thread) stopWriter(ctx context.Context) {
	if len(t.pendingRows) > 0 && t.writerError() == nil && ctx.Err() == nil {
		_ = t.sendBatch(ctx) // an error here is ctx's, and Close reads ctx.Err() next
	}
	close(t.toWriter)
	<-t.writerDone
}

// rollbackStats takes this unit's rows, filtered rows and bytes back out of the pool's counters.
func (t *Thread) rollbackStats() {
	t.pool.stats.ReadCount.Add(-t.rowsPushed.Swap(0))
	t.pool.stats.RecordsFiltered.Add(-t.rowsFiltered.Swap(0))
	t.pool.stats.BytesRead.Add(-t.bytesPushed.Swap(0))
}

// writerError is the writer goroutine's first error, or nil.
func (t *Thread) writerError() error {
	if p := t.writerErr.Load(); p != nil {
		return *p
	}
	return nil
}
