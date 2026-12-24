package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

var errBoom = errors.New("boom")

// recordSizes is the row count of every record a Writer got, in order.
func recordSizes(w *fakeWriter) []int64 {
	out := make([]int64, len(w.records))
	for i, r := range w.records {
		out[i] = r.NumRows()
	}
	return out
}

// pushRows pushes n rows with IDs from..from+n-1, each of sourceBytes bytes.
func pushRows(t *testing.T, th *Thread, from, n int, sourceBytes int64) {
	t.Helper()
	for i := from; i < from+n; i++ {
		require.NoError(t, th.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), sourceBytes))
	}
}

// assertNoStats checks that the pool's counters hold nothing: every unit rolled back.
func assertNoStats(t *testing.T, p *Pool) {
	t.Helper()
	st := p.GetStats()
	assert.Zero(t, st.ReadCount.Load())
	assert.Zero(t, st.BytesRead.Load())
	assert.Zero(t, st.RecordsFiltered.Load())
	assert.Zero(t, st.ThreadCount.Load())
}

func TestThreadFlushByRows(t *testing.T) {
	s := testStream("rows", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 3, s)
	th := newTestThread(t, p, s, WithThreadID("t1"))
	pushRows(t, th, 0, 7, 10)

	st := p.GetStats() // live while the unit runs
	assert.Equal(t, int64(7), st.ReadCount.Load())
	assert.Equal(t, int64(70), st.BytesRead.Load())
	assert.Equal(t, int64(1), st.ThreadCount.Load())

	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	table := e.table(s.ID())
	w := table.writerList()[0]
	assert.Equal(t, []int64{3, 3, 1}, recordSizes(w), "two full batches, then the partial one at Close")
	assert.Equal(t, seqIDs(0, 7), ids(committedRows(table)))
	assert.Equal(t, int64(7), st.ReadCount.Load())
	assert.Equal(t, int64(70), st.BytesRead.Load())
	assert.Zero(t, st.ThreadCount.Load())
	assert.False(t, w.overlap.Load())

	m := p.outputs[s.ID()].metrics
	assert.Equal(t, int64(3), m.batches.Load())
	assert.Equal(t, int64(7), m.rows.Load())
	assert.Equal(t, int64(3), m.records.Load())
}

func TestThreadFlushByBytes(t *testing.T) {
	s := testStream("bytes", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 1000, s)
	require.Equal(t, constants.MaxDestinationBatchBytes, p.limits.BatchBytes)
	th := newTestThread(t, p, s)
	half := constants.MaxDestinationBatchBytes / 2
	pushRows(t, th, 0, 5, half) // two rows reach the byte limit
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	table := e.table(s.ID())
	assert.Equal(t, []int64{2, 2, 1}, recordSizes(table.writerList()[0]))
	assert.Equal(t, seqIDs(0, 5), ids(committedRows(table)))
	assert.Equal(t, 5*half, p.GetStats().BytesRead.Load())
}

func TestThreadBatchSizeBelowOneFlushesEveryRow(t *testing.T) {
	s := testStream("one", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 0, s)
	assert.Equal(t, 1, p.limits.BatchRecords)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 3, 1)
	require.NoError(t, th.Close(context.Background(), nil))
	assert.Equal(t, []int64{1, 1, 1}, recordSizes(e.table(s.ID()).writerList()[0]))
}

func TestThreadCloseCommitsStateAndNextThreadReadsIt(t *testing.T) {
	s := testStream("state", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 10, s)
	th, prev, err := p.NewThread(context.Background(), s, WithThreadID("t1"), WithBackfill(true))
	require.NoError(t, err)
	assert.Nil(t, prev)
	pushRows(t, th, 0, 4, 1)
	state := &types.MetadataState{}
	require.NoError(t, th.Close(context.Background(), state))

	table := e.table(s.ID())
	w := table.writerList()[0]
	assert.Equal(t, destination.WriterOptions{ID: "t1", Backfill: true}, w.opts)
	assert.Equal(t, 1, w.commits)
	assert.Zero(t, w.aborts)
	require.Len(t, table.commits(), 1)
	assert.Equal(t, "t1", table.commits()[0].id)
	assert.Same(t, state, table.commits()[0].state)

	th2, prev, err := p.NewThread(context.Background(), s, WithThreadID("t2"))
	require.NoError(t, err)
	assert.Same(t, state, prev, "the next unit reads the committed state")
	require.NoError(t, th2.Close(context.Background(), nil))
}

func TestThreadEmptyUnitCommits(t *testing.T) {
	s := testStream("empty", nil)
	e := &fakeEngine{}
	p := newTestPool(t, e, 10, s)
	th := newTestThread(t, p, s)
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.writes)
	assert.Equal(t, 1, w.commits)
}

func TestThreadWriterErrorSurfacesOnPush(t *testing.T) {
	s := testStream("pusherr", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.failWriteAt, w.writeErr = 1, errBoom }}
	p := newTestPool(t, e, 1, s)
	th := newTestThread(t, p, s)
	require.NoError(t, th.Push(context.Background(), row(0, "c", map[string]any{"v": int64(0)}), 1))
	// The next batch starts only after the first one failed, so by the third
	// push Push returns the error.
	var err error
	for i := 1; i <= 2 && err == nil; i++ {
		err = th.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), 1)
	}
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to write records: boom")

	err = th.Close(context.Background(), &types.MetadataState{})
	require.ErrorIs(t, err, errBoom)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assert.Equal(t, 1, w.writes, "no write after the first error")
	assertNoStats(t, p)
}

func TestThreadWriterErrorSurfacesOnClose(t *testing.T) {
	s := testStream("closeerr", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.failWriteAt, w.writeErr = 1, errBoom }}
	p := newTestPool(t, e, 100, s)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 3, 5) // stays pending: Close sends it
	err := th.Close(context.Background(), &types.MetadataState{})
	require.ErrorIs(t, err, errBoom)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assert.Empty(t, e.table(s.ID()).commits())
	assertNoStats(t, p)
}

func TestThreadWriteFailureInLaterChunkReleasesTheRest(t *testing.T) {
	withGOMAXPROCS(t, 4)
	s := testStream("chunkerr", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.failWriteAt, w.writeErr = 2, errBoom }}
	p := newTestPool(t, e, 1024, s)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 1024, 1) // one batch of four chunks; the second Write fails
	err := th.Close(context.Background(), nil)
	require.ErrorIs(t, err, errBoom)
	w := e.table(s.ID()).writerList()[0]
	assert.Equal(t, 2, w.writes)
	assert.Equal(t, 1, w.aborts)
	// The checked allocator, at cleanup, proves chunks 3 and 4 were released.
}

func TestThreadCanceledContextAbortsNotCommits(t *testing.T) {
	s := testStream("cancel", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 100, s)
	ctx, cancel := context.WithCancel(context.Background())
	th, _, err := p.NewThread(ctx, s)
	require.NoError(t, err)
	pushRows(t, th, 0, 3, 1)
	cancel()
	require.ErrorIs(t, th.Push(ctx, row(3, "c", nil), 1), context.Canceled)

	err = th.Close(ctx, &types.MetadataState{})
	require.ErrorIs(t, err, context.Canceled)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assert.Zero(t, w.writes, "the pending batch is never sent once ctx is canceled")
	assertNoStats(t, p)
}

func TestThreadCommitFailureAborts(t *testing.T) {
	commitErr := errors.New("lost the race")
	cases := []struct {
		name     string
		abortErr error
		want     []string
	}{
		{"abort succeeds", nil, []string{"failed to commit: lost the race"}},
		{"abort fails too", errors.New("abort broke"), []string{"failed to commit: lost the race", "failed to abort: abort broke"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := testStream("commit", map[string]types.DataType{"v": types.Int64})
			e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.commitErr, w.abortErr = commitErr, c.abortErr }}
			p := newTestPool(t, e, 10, s)
			th := newTestThread(t, p, s)
			pushRows(t, th, 0, 3, 1)
			err := th.Close(context.Background(), &types.MetadataState{})
			require.ErrorIs(t, err, commitErr)
			for _, want := range c.want {
				assert.ErrorContains(t, err, want)
			}
			w := e.table(s.ID()).writerList()[0]
			assert.Equal(t, 1, w.commits)
			assert.Equal(t, 1, w.aborts)
			assertNoStats(t, p)
		})
	}
}

func TestThreadStatsRollBackOnlyTheFailedUnit(t *testing.T) {
	s := testStream("rollback", map[string]types.DataType{"v": types.Int64},
		withFilter("", types.FilterCondition{Column: "v", Operator: ">=", Value: 2.0}))
	var n int
	e := &fakeEngine{writerSetup: func(w *fakeWriter) {
		n++
		if n == 2 { // the second unit fails at commit
			w.commitErr = errBoom
		}
	}}
	p := newTestPool(t, e, 2, s)
	ok := newTestThread(t, p, s, WithApplyFilter(true))
	bad := newTestThread(t, p, s, WithApplyFilter(true))
	assert.Equal(t, int64(2), p.GetStats().ThreadCount.Load())
	pushRows(t, ok, 0, 5, 3)
	pushRows(t, bad, 0, 4, 7)
	st := p.GetStats()
	require.NoError(t, ok.Close(context.Background(), nil))
	require.ErrorIs(t, bad.Close(context.Background(), nil), errBoom)
	assert.Equal(t, int64(5), st.ReadCount.Load())
	assert.Equal(t, int64(15), st.BytesRead.Load())
	assert.Equal(t, int64(2), st.RecordsFiltered.Load(), "rows 0 and 1 of the committed unit")
	assert.Zero(t, st.ThreadCount.Load())
}

func TestThreadPanicInWriterIsRecovered(t *testing.T) {
	s := testStream("panic", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.panicWriteAt = 1 }}
	p := newTestPool(t, e, 2, s)
	th := newTestThread(t, p, s, WithThreadID("p1"))
	pushRows(t, th, 0, 2, 1) // the batch whose Write panics
	// The next push returns the recovered panic once the batch has failed; until then it is
	// accepted, and Close drops it.
	_ = th.Push(context.Background(), row(2, "c", map[string]any{"v": int64(2)}), 1)
	err := th.Close(context.Background(), &types.MetadataState{})
	require.ErrorContains(t, err, "panic in thread[p1]: writer exploded")
	f := errs.From(err)
	assert.Equal(t, errs.InternalError, f.Category)
	assert.Equal(t, codePanicRecovered, f.Code)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assertNoStats(t, p)
}

func TestRecoverPanicPassesErrorsThrough(t *testing.T) {
	run := func(fn func() error) (err error) {
		defer recoverPanic("helper", &err)
		return fn()
	}
	require.NoError(t, run(func() error { return nil }))
	require.ErrorIs(t, run(func() error { return errBoom }), errBoom)
	err := run(func() error { panic(fmt.Errorf("wrapped %w", errBoom)) })
	require.ErrorContains(t, err, "panic in helper: wrapped boom")
	assert.Contains(t, err.Error(), "goroutine", "the stack is kept")
}

// resolverEngine gives every Writer a TOAST resolver configured by setup.
func resolverEngine(setup func(r *resolvingWriter)) (*fakeEngine, *[]*resolvingWriter) {
	var made []*resolvingWriter
	e := &fakeEngine{resolver: func(w *fakeWriter) destination.Writer {
		r := &resolvingWriter{fakeWriter: w, values: map[string]any{"big": "filled"}}
		setup(r)
		made = append(made, r)
		return r
	}}
	return e, &made
}

// toastRow is a row whose "big" column is unavailable.
func toastRow(id int) types.RawRecord {
	r := row(id, "u", map[string]any{"v": int64(id)})
	r.UnavailableColumns = []string{"big"}
	return r
}

func TestThreadValueResolverPartialFills(t *testing.T) {
	s := testStream("toast", map[string]types.DataType{"v": types.Int64, "big": types.String})
	e, made := resolverEngine(func(r *resolvingWriter) { r.prefix = 2 })
	p := newTestPool(t, e, 5, s)
	th := newTestThread(t, p, s)
	for i := range 5 {
		require.NoError(t, th.Push(context.Background(), toastRow(i), 1))
	}
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))

	r := (*made)[0]
	assert.Equal(t, [][]string{{"0", "1", "2", "3", "4"}, {"2", "3", "4"}, {"4"}}, r.calls,
		"each call gets the rows the last one didn't fill")
	assert.Equal(t, []int64{2, 2, 1}, recordSizes(r.fakeWriter), "each filled prefix is converted and written")
	rows := committedRows(e.table(s.ID()))
	require.Len(t, rows, 5)
	for i, got := range rows {
		assert.Equal(t, "filled", got["big"], "row %d", i)
		assert.Equal(t, int64(i), got["v"])
	}
	assert.Positive(t, p.outputs[s.ID()].metrics.toast.Load())
}

func TestThreadValueResolverWholeBatch(t *testing.T) {
	s := testStream("toastall", map[string]types.DataType{"v": types.Int64, "big": types.String})
	e, made := resolverEngine(func(*resolvingWriter) {})
	p := newTestPool(t, e, 3, s)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 4, 1) // nothing to fill: the resolver is still called for every batch
	require.NoError(t, th.Close(context.Background(), nil))
	assert.Len(t, (*made)[0].calls, 2)
	assert.Equal(t, []int64{3, 1}, recordSizes((*made)[0].fakeWriter))
}

func TestThreadValueResolverFailures(t *testing.T) {
	zero, tooMany := 0, 9
	cases := []struct {
		name  string
		setup func(r *resolvingWriter)
		want  string
	}{
		{"error", func(r *resolvingWriter) { r.err = errBoom }, "failed to recover unavailable values: boom"},
		{"no progress", func(r *resolvingWriter) { r.n = &zero }, "value resolver filled 0 of 3 records"},
		{"more than asked", func(r *resolvingWriter) { r.n = &tooMany }, "value resolver filled 9 of 3 records"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := testStream("toastfail", map[string]types.DataType{"v": types.Int64, "big": types.String})
			e, made := resolverEngine(c.setup)
			p := newTestPool(t, e, 3, s)
			th := newTestThread(t, p, s)
			for i := range 3 {
				_ = th.Push(context.Background(), toastRow(i), 1)
			}
			err := th.Close(context.Background(), nil)
			require.ErrorContains(t, err, c.want)
			r := (*made)[0]
			assert.Len(t, r.calls, 1, "a failed batch is not retried")
			assert.Zero(t, r.writes)
			assert.Equal(t, 1, r.aborts)
			assertNoStats(t, p)
		})
	}
}

// Push waits while one batch is being written and another is waiting: at most two batches per
// Thread.
func TestThreadBackpressure(t *testing.T) {
	s := testStream("pressure", map[string]types.DataType{"v": types.Int64})
	block, writing := make(chan struct{}), make(chan struct{}, 8)
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.block, w.writing = block, writing }}
	p := newTestPool(t, e, 1, s)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 1, 1) // its Write blocks
	<-writing

	pushed := make(chan error, 1)
	go func() { pushed <- th.Push(context.Background(), row(1, "c", map[string]any{"v": int64(1)}), 1) }()
	select {
	case err := <-pushed:
		t.Fatalf("Push returned (%v) while a batch was being written", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(block)
	require.NoError(t, <-pushed)
	require.NoError(t, th.Close(context.Background(), nil))
	assert.Equal(t, seqIDs(0, 2), ids(committedRows(e.table(s.ID()))))
}

func TestThreadBlockedPushReturnsOnCancel(t *testing.T) {
	s := testStream("pressurecancel", map[string]types.DataType{"v": types.Int64})
	block, writing := make(chan struct{}), make(chan struct{}, 8)
	defer close(block)
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.block, w.writing = block, writing }}
	p := newTestPool(t, e, 1, s)
	ctx, cancel := context.WithCancel(context.Background())
	th, _, err := p.NewThread(ctx, s)
	require.NoError(t, err)
	require.NoError(t, th.Push(ctx, row(0, "c", nil), 1))
	<-writing

	pushed := make(chan error, 1)
	go func() { pushed <- th.Push(ctx, row(1, "c", nil), 1) }()
	time.Sleep(20 * time.Millisecond) // let Push wait for the batch before
	cancel()
	// The running Write sees the same ctx and gives up, so neither Push nor Close waits on block.
	<-pushed // its batch is never written: the next call returns the error
	require.ErrorIs(t, th.Push(ctx, row(2, "c", nil), 1), context.Canceled)
	err = th.Close(ctx, nil)
	require.ErrorIs(t, err, context.Canceled)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assertNoStats(t, p)
}

// A batch that waits while the one before it fails is never written.
func TestThreadWaitingBatchIsNotWrittenAfterAnError(t *testing.T) {
	s := testStream("waiting", map[string]types.DataType{"v": types.Int64})
	block, writing := make(chan struct{}), make(chan struct{}, 8)
	e := &fakeEngine{writerSetup: func(w *fakeWriter) {
		w.block, w.writing, w.failWriteAt, w.writeErr = block, writing, 1, errBoom
	}}
	p := newTestPool(t, e, 1, s)
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 1, 1)
	<-writing

	pushed := make(chan error, 1)
	go func() { pushed <- th.Push(context.Background(), row(1, "c", nil), 1) }()
	time.Sleep(20 * time.Millisecond) // let Push wait for the batch before
	close(block)
	<-pushed
	require.ErrorIs(t, th.Push(context.Background(), row(2, "c", nil), 1), errBoom)
	require.ErrorIs(t, th.Close(context.Background(), &types.MetadataState{}), errBoom)
	w := e.table(s.ID()).writerList()[0]
	assert.Equal(t, 1, w.writes, "no write after the first error")
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assertNoStats(t, p)
}

// NewThread's context ended but Close's didn't: the pending rows can't be written, so nothing
// commits.
func TestThreadUnwrittenRowsNeverCommit(t *testing.T) {
	s := testStream("unwritten", map[string]types.DataType{"v": types.Int64})
	e := &fakeEngine{}
	p := newTestPool(t, e, 2, s)
	ctx, cancel := context.WithCancel(context.Background())
	th, _, err := p.NewThread(ctx, s)
	require.NoError(t, err)
	pushRows(t, th, 0, 1, 1)
	cancel()
	require.ErrorIs(t, th.Close(context.Background(), &types.MetadataState{}), context.Canceled)
	w := e.table(s.ID()).writerList()[0]
	assert.Zero(t, w.commits)
	assert.Equal(t, 1, w.aborts)
	assertNoStats(t, p)
}

// A Thread canceled because another one failed reports the cancel, not the other's error.
func TestThreadCanceledByAnotherReportsCanceled(t *testing.T) {
	s := testStream("sibling", map[string]types.DataType{"v": types.Int64})
	writing := make(chan struct{}, 8)
	// The running Write finishes in spite of the cancel, so the batch that waits is the first to see it.
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.writing, w.writeDelay = writing, 60*time.Millisecond }}
	p := newTestPool(t, e, 1, s)
	ctx, cancel := context.WithCancelCause(context.Background())
	th, _, err := p.NewThread(ctx, s)
	require.NoError(t, err)
	require.NoError(t, th.Push(ctx, row(0, "c", nil), 1))
	<-writing

	pushed := make(chan error, 1)
	go func() { pushed <- th.Push(ctx, row(1, "c", nil), 1) }()
	time.Sleep(20 * time.Millisecond) // let Push wait for the batch before
	cancel(errBoom)
	assert.NotErrorIs(t, <-pushed, errBoom)
	err = th.Push(ctx, row(2, "c", nil), 1)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, errBoom)
	err = th.Close(ctx, nil)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, errBoom)
	w := e.table(s.ID()).writerList()[0]
	assert.Equal(t, 1, w.writes, "the batch that waited is not written")
	assert.Zero(t, w.commits)
}

func TestNewThreadErrors(t *testing.T) {
	s := testStream("known", nil)
	e := &fakeEngine{}
	p := newTestPool(t, e, 10, s)
	_, _, err := p.NewThread(context.Background(), testStream("unknown", nil))
	require.ErrorContains(t, err, "stream [db.unknown] is not part of this sync")

	e.newWriterFn = func(*fakeTable) error { return errBoom }
	_, _, err = p.NewThread(context.Background(), s)
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to create writer for stream[db.known]")
	assert.Zero(t, p.GetStats().ThreadCount.Load())
}

// Many Threads of several streams run at once on one Pool, as backfill chunks and CDC do. Run
// with -race: the race detector and the Writer overlap check prove no Writer is used by two
// goroutines and the shared counters stay exact.
func TestManyThreadsOnOnePool(t *testing.T) {
	const streams, threadsPerStream, rowsPerThread = 3, 6, 120
	var ss []types.StreamInterface
	for i := range streams {
		opts := []streamOpt{}
		if i == 0 {
			opts = append(opts, withFilter("", types.FilterCondition{Column: "v", Operator: "<", Value: 60.0}))
		}
		ss = append(ss, testStream(fmt.Sprintf("s%d", i), map[string]types.DataType{"v": types.Int64}, opts...))
	}
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.writeDelay = 100 * time.Microsecond }}
	p := newTestPool(t, e, 25, ss...)

	var wg sync.WaitGroup
	errc := make(chan error, streams*threadsPerStream)
	for _, s := range ss {
		for k := range threadsPerStream {
			wg.Go(func() {
				th, _, err := p.NewThread(context.Background(), s, WithThreadID(fmt.Sprintf("%s-%d", s.ID(), k)),
					WithApplyFilter(true))
				if err != nil {
					errc <- err
					return
				}
				for i := range rowsPerThread {
					if err := th.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), 2); err != nil {
						errc <- err
						break
					}
				}
				if err := th.Close(context.Background(), &types.MetadataState{}); err != nil {
					errc <- err
				}
			})
		}
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		require.NoError(t, err)
	}

	for i, s := range ss {
		table := e.table(s.ID())
		units := table.commits()
		require.Len(t, units, threadsPerStream)
		perUnit := rowsPerThread
		if i == 0 {
			perUnit = 60
		}
		for _, u := range units {
			assert.Equal(t, seqIDs(0, perUnit), ids(recordRows(u.records)), "unit %s keeps source order", u.id)
		}
		for _, w := range table.writerList() {
			assert.False(t, w.overlap.Load(), "writer of %s used by two goroutines", s.ID())
		}
	}
	st := p.GetStats()
	assert.Equal(t, int64(streams*threadsPerStream*rowsPerThread), st.ReadCount.Load())
	assert.Equal(t, int64(2*streams*threadsPerStream*rowsPerThread), st.BytesRead.Load())
	assert.Equal(t, int64(threadsPerStream*60), st.RecordsFiltered.Load())
	assert.Zero(t, st.ThreadCount.Load())
}

// A failed unit is retried as the driver does it: a new Thread on the same table, which reads
// the last committed state and writes the rows again. Only the retry's rows are committed.
func TestThreadRetryAfterFailedUnit(t *testing.T) {
	s := testStream("retry", map[string]types.DataType{"v": types.Int64})
	var writers int
	e := &fakeEngine{writerSetup: func(w *fakeWriter) {
		writers++
		switch writers {
		case 2:
			w.failWriteAt, w.writeErr = 1, errBoom
		case 3:
			w.commitErr = errBoom
		}
	}}
	p := newTestPool(t, e, 2, s)
	first := &types.MetadataState{}
	th := newTestThread(t, p, s)
	pushRows(t, th, 0, 2, 1)
	require.NoError(t, th.Close(context.Background(), first))

	for attempt := 2; attempt <= 4; attempt++ {
		th, prev, err := p.NewThread(context.Background(), s, WithThreadID(fmt.Sprintf("attempt-%d", attempt)))
		require.NoError(t, err)
		assert.Same(t, first, prev, "attempt %d reads the last committed state", attempt)
		for i := 2; i < 5; i++ {
			if err := th.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), 1); err != nil {
				break
			}
		}
		err = th.Close(context.Background(), &types.MetadataState{})
		if attempt < 4 {
			require.ErrorIs(t, err, errBoom)
			continue
		}
		require.NoError(t, err)
	}
	table := e.table(s.ID())
	units := table.commits()
	require.Len(t, units, 2)
	assert.Equal(t, "attempt-4", units[1].id)
	assert.Equal(t, seqIDs(0, 5), ids(committedRows(table)))
	assert.Equal(t, int64(5), p.GetStats().ReadCount.Load(), "failed attempts are rolled back")
	assert.Zero(t, p.GetStats().ThreadCount.Load())
}
