package pipeline

import (
	"fmt"
	"sync/atomic"
	"time"
)

// threadMetrics holds the per-stage timers and counters of one Thread. They show which stage is a
// sync's bottleneck (source read, TOAST, convert, filter, write or commit), so we know what to
// speed up next. A Thread merges its own into its stream's total when it closes; Pool.Close logs
// the totals, one line per table, and the convert benchmark reads them. Atomic adds only; no locks.
//
// Only what the pipeline sees is measured here. Flatten runs inside build and detect, row by row,
// so it has no timer of its own: two clock reads per row would cost more than the flatten.
// File, row-group and byte counts, footer and upload time and the commit's lock wait happen inside
// the engine's Writer, which the contract gives no way to report; commit is the whole
// Writer.Commit call as the pipeline sees it.
type threadMetrics struct {
	stream string // stream ID: names the table in the log line

	pushWait                     atomic.Int64 // ns the reader waited in sendBatch for the writer goroutine
	toast, build, detect, evolve atomic.Int64 // ns in the writer goroutine: TOAST, convert, EvolveSchema
	filter, write, commit        atomic.Int64 // ns: stream filter, Writer.Write, Writer.Commit

	batches, rows, records atomic.Int64 // batches and rows converted; records handed to Writer.Write
	evolutions             atomic.Int64 // Writer.EvolveSchema calls
}

func newThreadMetrics(stream string) *threadMetrics {
	return &threadMetrics{stream: stream}
}

// since adds the time from start to now to one of m's timers.
func (m *threadMetrics) since(timer *atomic.Int64, start time.Time) {
	timer.Add(int64(time.Since(start)))
}

// merge adds other's timers and counters to m's.
func (m *threadMetrics) merge(other *threadMetrics) {
	dst := m.all()
	for i, src := range other.all() {
		dst[i].Add(src.Load())
	}
}

// all lists every timer and counter, in the order String prints them.
func (m *threadMetrics) all() []*atomic.Int64 {
	return []*atomic.Int64{
		&m.pushWait, &m.toast, &m.build, &m.detect, &m.evolve, &m.filter, &m.write, &m.commit,
		&m.batches, &m.rows, &m.records, &m.evolutions,
	}
}

// String is one log line: the counters, then each stage's time.
func (m *threadMetrics) String() string {
	d := func(ns *atomic.Int64) time.Duration { return time.Duration(ns.Load()).Round(time.Millisecond) }
	return fmt.Sprintf("stream[%s]: batches=%d rows=%d records=%d evolutions=%d | push_wait=%s toast=%s "+
		"build=%s detect=%s evolve=%s filter=%s write=%s commit=%s",
		m.stream, m.batches.Load(), m.rows.Load(), m.records.Load(), m.evolutions.Load(),
		d(&m.pushWait), d(&m.toast), d(&m.build), d(&m.detect), d(&m.evolve), d(&m.filter),
		d(&m.write), d(&m.commit))
}
