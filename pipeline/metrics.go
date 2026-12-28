package pipeline

import (
	"fmt"
	"sync/atomic"
	"time"
)

// streamMetrics holds the per-stage timers and counters of one stream. They show which stage is a
// sync's bottleneck (source read, TOAST, convert, filter, write or commit), so we know what to
// speed up next. Every Thread of the stream adds to them directly, and Pool.Close logs them, one
// line per table. Atomic adds only; no locks.
//
// Only what the pipeline sees is measured here. Flatten runs inside build and detect, row by row,
// so it has no timer of its own: two clock reads per row would cost more than the flatten.
// File, row-group and byte counts, footer and upload time and the commit's lock wait happen inside
// the engine's Writer, which the contract gives no way to report; commit is the whole
// Writer.Commit call as the pipeline sees it.
type streamMetrics struct {
	stream string // stream ID: names the table in the log line

	pushWait                     atomic.Int64 // ns the reader waited in sendBatch for the batch before
	toast, build, detect, evolve atomic.Int64 // ns per batch: TOAST, convert, EvolveSchema
	filter, write, commit        atomic.Int64 // ns: stream filter, Writer.Write, Writer.Commit

	batches, rows, records atomic.Int64 // batches and rows converted; records handed to Writer.Write
	evolutions             atomic.Int64 // Writer.EvolveSchema calls
}

// since adds the time from start to now to one of the timers.
func (m *streamMetrics) since(timer *atomic.Int64, start time.Time) {
	timer.Add(int64(time.Since(start)))
}

// String is one log line: the counters, then each stage's time.
func (m *streamMetrics) String() string {
	rounded := func(timer *atomic.Int64) time.Duration { return time.Duration(timer.Load()).Round(time.Millisecond) }
	return fmt.Sprintf("stream[%s]: batches=%d rows=%d records=%d evolutions=%d | push_wait=%s toast=%s "+
		"build=%s detect=%s evolve=%s filter=%s write=%s commit=%s",
		m.stream, m.batches.Load(), m.rows.Load(), m.records.Load(), m.evolutions.Load(),
		rounded(&m.pushWait), rounded(&m.toast), rounded(&m.build), rounded(&m.detect), rounded(&m.evolve), rounded(&m.filter),
		rounded(&m.write), rounded(&m.commit))
}
