package pipeline

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// newPool opens a Pool on e without the test cleanups: for the tests that expect NewPool to fail.
func newPool(e *fakeEngine, streams ...types.StreamInterface) (*Pool, error) {
	return NewPool(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: e}, streams, 10)
}

// setRetryWait sets the wait before the first retry for one test.
func setRetryWait(t *testing.T, wait time.Duration) {
	t.Helper()
	old := constants.RetryWait
	constants.RetryWait = wait
	t.Cleanup(func() { constants.RetryWait = old })
}

// assertClosedInOrder checks that every opened table closed before the destination, and the
// destination last.
func assertClosedInOrder(t *testing.T, events []string) {
	t.Helper()
	require.NotEmpty(t, events)
	assert.Equal(t, "destination close", events[len(events)-1])
	for _, ev := range events {
		if key, ok := strings.CutPrefix(ev, "open "); ok {
			assert.Contains(t, events, "table close "+key)
		}
	}
}

func TestNewPoolUnknownType(t *testing.T) {
	_, err := NewPool(context.Background(), &types.WriterConfig{Type: "NOPE"}, nil, 10)
	require.ErrorContains(t, err, "invalid destination type [NOPE]")
	f := errs.From(err)
	assert.Equal(t, errs.ConfigInvalid, f.Category)
	assert.Equal(t, codeDestinationTypeInvalid, f.Code)

	require.ErrorContains(t, DropStreams(context.Background(), &types.WriterConfig{Type: "NOPE"},
		[]types.StreamInterface{testStream("x", nil)}), "invalid destination type [NOPE]")
}

func TestNewPoolEngineConfigError(t *testing.T) {
	e := &fakeEngine{newErr: errBoom}
	_, err := newPool(e, testStream("x", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to initialize destination")
	assert.Zero(t, e.started.Load())
}

// A bad filter is a config error: it fails before Check, before any table opens or row is read.
func TestNewPoolBadFilterFailsBeforeCheck(t *testing.T) {
	bad := testStream("bad", nil)
	bad.StreamMetadata.Filter = "this is not a filter"
	e := &fakeEngine{}
	_, err := newPool(e, testStream("good", nil), bad)
	require.ErrorContains(t, err, "stream[db.bad]: failed to parse filter")
	assert.Equal(t, errs.ConfigInvalid, errs.From(err).Category)
	assert.Empty(t, e.checked)
	assert.Equal(t, []string{"destination close"}, e.eventList(), "nothing opened; the engine is shut down")
}

func TestNewPoolCheckError(t *testing.T) {
	e := &fakeEngine{checkErr: errBoom}
	_, err := newPool(e, testStream("a", nil), testStream("b", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to test destination")
	assert.Equal(t, []string{"check 2", "destination close"}, e.eventList())
}

func TestNewPoolChecksEverySettingOnceAndOpensEveryTable(t *testing.T) {
	a, b := testStream("a", map[string]types.DataType{"x": types.Int64}), testStream("b", nil, withRaw())
	e := &fakeEngine{}
	p, err := newPool(e, a, b, a) // a stream listed twice gets one output
	require.NoError(t, err)
	require.Len(t, e.checked, 1)
	checked := e.checked[0]
	require.Len(t, checked, 2)
	assert.Len(t, p.outputs, 2)
	for _, s := range []*types.ConfiguredStream{a, b} {
		out := p.outputs[s.ID()]
		require.NotNil(t, out.table)
		want, err := tableSettings(s)
		require.NoError(t, err)
		assert.Equal(t, want.Ref, out.settings.Ref)
		assert.True(t, want.Schema.Equal(out.settings.Schema))
		assert.Same(t, e.table(s.ID()), out.table)
		assert.True(t, slices.ContainsFunc(checked, func(c destination.TableSettings) bool { return c.Ref == want.Ref }))
	}
	assert.Equal(t, 10, p.limits.BatchRecords)
	require.NoError(t, p.Close(context.Background()))
	assertClosedInOrder(t, e.eventList())
}

func TestNewPoolOpenTableErrorClosesWhatOpened(t *testing.T) {
	setRetryWait(t, time.Millisecond)
	streams := []types.StreamInterface{testStream("a", nil), testStream("b", nil), testStream("c", nil)}
	e := &fakeEngine{openErr: map[string]error{"db.b": errBoom}}
	_, err := newPool(e, streams...)
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to open table for stream[db.b]")
	assert.Equal(t, constants.DefaultRetryCount+1, e.opens["db.b"])
	assertClosedInOrder(t, e.eventList())
}

// A short outage while the tables open costs a retry, not the sync. Only the table that failed is
// opened again, and never by a Thread.
func TestNewPoolRetriesOpenTable(t *testing.T) {
	setRetryWait(t, time.Millisecond)
	a, b := testStream("a", nil), testStream("b", nil)
	e := &fakeEngine{openErr: map[string]error{b.ID(): errBoom}, openErrs: constants.DefaultRetryCount}
	p, err := newPool(e, a, b)
	require.NoError(t, err)
	for range 2 {
		th, _, err := p.NewThread(context.Background(), b)
		require.NoError(t, err)
		require.NoError(t, th.Close(context.Background(), nil))
	}
	assert.Equal(t, map[string]int{a.ID(): 1, b.ID(): constants.DefaultRetryCount + 1}, e.opens)
	require.NoError(t, p.Close(context.Background()))
	assertClosedInOrder(t, e.eventList())
}

func TestNewPoolUnsupportedSchemaIsNotRetried(t *testing.T) {
	setRetryWait(t, time.Millisecond)
	e := &fakeEngine{openErr: map[string]error{"db.b": errs.Precondition(errs.SchemaUnsupported, "test.nested", errBoom)}}
	_, err := newPool(e, testStream("b", nil))
	require.ErrorIs(t, err, errBoom)
	assert.Equal(t, errs.SchemaUnsupported, errs.From(err).Category)
	assert.Equal(t, 1, e.opens["db.b"])
}

func TestNewPoolStopEndsTheRetryWait(t *testing.T) {
	setRetryWait(t, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	e := &fakeEngine{openErr: map[string]error{"db.b": errBoom}}
	_, err := NewPool(ctx, &types.WriterConfig{Type: fakeType, WriterConfig: e}, []types.StreamInterface{testStream("b", nil)}, 10)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assertClosedInOrder(t, e.eventList())
}

func TestNewPoolOpenTablePanicIsRecovered(t *testing.T) {
	setRetryWait(t, time.Millisecond)
	e := &fakeEngine{openPanic: "db.p"}
	_, err := newPool(e, testStream("ok", nil), testStream("p", nil))
	require.ErrorContains(t, err, "panic in open table[db.p]: open table exploded")
	assert.Equal(t, errs.InternalError, errs.From(err).Category)
	assertClosedInOrder(t, e.eventList())
}

func TestPoolCloseClosesTablesThenDestination(t *testing.T) {
	e := &fakeEngine{closeErr: errBoom}
	s1, s2 := testStream("one", map[string]types.DataType{"v": types.Int64}), testStream("two", nil)
	p := newTestPool(t, e, 10, s1, s2)
	th := newTestThread(t, p, s1)
	pushRows(t, th, 0, 3, 1)
	require.NoError(t, th.Close(context.Background(), nil))

	err := p.Close(context.Background())
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to close destination")
	events := e.eventList()
	assertClosedInOrder(t, events)
	closes := 0
	for _, ev := range events {
		if strings.HasPrefix(ev, "table close ") {
			closes++
		}
	}
	assert.Equal(t, 2, closes)
	assert.Equal(t, int64(1), p.outputs[s1.ID()].metrics.batches.Load(), "Close logs the merged stage metrics")
}

func TestPoolStats(t *testing.T) {
	s := testStream("stats", nil)
	p := newTestPool(t, &fakeEngine{}, 10, s)
	p.AddRecordsToSyncStats(40)
	p.AddRecordsToSyncStats(2)
	assert.Equal(t, int64(42), p.GetStats().TotalRecordsToSync.Load())
	assert.Same(t, p.GetStats(), p.GetStats())
}

func TestDropStreams(t *testing.T) {
	ctx := context.Background()
	e := &fakeEngine{}
	cfg := &types.WriterConfig{Type: fakeType, WriterConfig: e}

	require.NoError(t, DropStreams(ctx, cfg, nil))
	assert.Zero(t, e.started.Load(), "nothing to drop: the engine is never started")

	a, b := testStream("a", nil), testStream("b", nil)
	b.StreamMetadata.DestinationTable = "renamed"
	b.StreamMetadata.DestinationDatabase = "Other DB"
	require.NoError(t, DropStreams(ctx, cfg, []types.StreamInterface{a, b}))
	assert.Equal(t, []destination.TableRef{tableRef(a), tableRef(b)}, e.dropped)
	assert.Equal(t, "renamed", e.dropped[1].DestinationTableName)
	assert.Equal(t, "other_db", e.dropped[1].DestinationDatabase)
	assert.Equal(t, []string{"drop 2", "destination close"}, e.eventList())
	assert.Empty(t, e.tables, "DropStreams opens no table")
}

type dropFailEngine struct{ *fakeEngine }

func (dropFailEngine) DropTables(context.Context, []destination.TableRef) error { return errBoom }

func TestDropStreamsErrors(t *testing.T) {
	const failType types.DestinationType = "PIPELINE_TEST_DROP_FAIL"
	e := &fakeEngine{closeErr: errors.New("close broke")}
	destination.Registered[failType] = func(any) (destination.Destination, error) { return dropFailEngine{e}, nil }
	t.Cleanup(func() { delete(destination.Registered, failType) })

	err := DropStreams(context.Background(), &types.WriterConfig{Type: failType}, []types.StreamInterface{testStream("a", nil)})
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to drop streams")
	assert.Equal(t, []string{"destination close"}, e.eventList(), "the engine is closed after a failed drop too")

	// A close error after a good drop is logged, not returned, as today.
	require.NoError(t, DropStreams(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: e},
		[]types.StreamInterface{testStream("a", nil)}))

	e2 := &fakeEngine{newErr: errBoom}
	err = DropStreams(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: e2},
		[]types.StreamInterface{testStream("a", nil)})
	require.ErrorIs(t, err, errBoom)
}
