package pipeline

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// newPool opens a Pool on engine without the test cleanups: for the tests that expect NewPool to fail.
func newPool(engine *fakeEngine, streams ...types.StreamInterface) (*Pool, error) {
	return NewPool(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: engine}, streams, 10)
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
	failure := errs.From(err)
	assert.Equal(t, errs.ConfigInvalid, failure.Category)
	assert.Equal(t, codeDestinationTypeInvalid, failure.Code)

	require.ErrorContains(t, DropStreams(context.Background(), &types.WriterConfig{Type: "NOPE"},
		[]types.StreamInterface{testStream("x", nil)}), "invalid destination type [NOPE]")
}

func TestNewPoolEngineConfigError(t *testing.T) {
	engine := &fakeEngine{newErr: errBoom}
	_, err := newPool(engine, testStream("x", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to initialize destination")
	assert.Zero(t, engine.started.Load())
}

// A bad filter is a config error: it fails before Check, before any table opens or row is read.
func TestNewPoolBadFilterFailsBeforeCheck(t *testing.T) {
	bad := testStream("bad", nil)
	bad.StreamMetadata.Filter = "this is not a filter"
	engine := &fakeEngine{}
	_, err := newPool(engine, testStream("good", nil), bad)
	require.ErrorContains(t, err, "stream[db.bad]: failed to parse filter")
	assert.Equal(t, errs.ConfigInvalid, errs.From(err).Category)
	assert.Empty(t, engine.checked)
	assert.Equal(t, []string{"destination close"}, engine.eventList(), "nothing opened; the engine is shut down")
}

func TestNewPoolCheckError(t *testing.T) {
	engine := &fakeEngine{checkErr: errBoom}
	_, err := newPool(engine, testStream("a", nil), testStream("b", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to test destination")
	assert.Equal(t, []string{"check 2", "destination close"}, engine.eventList())
}

func TestNewPoolChecksEverySettingOnceAndOpensEveryTable(t *testing.T) {
	parsedStream, rawStream := testStream("a", map[string]types.DataType{"x": types.Int64}), testStream("b", nil, withRaw())
	engine := &fakeEngine{}
	pool, err := newPool(engine, parsedStream, rawStream, parsedStream) // a stream listed twice gets one output
	require.NoError(t, err)
	require.Len(t, engine.checked, 1)
	checked := engine.checked[0]
	require.Len(t, checked, 2)
	assert.Len(t, pool.outputs, 2)
	for _, stream := range []*types.ConfiguredStream{parsedStream, rawStream} {
		result := pool.outputs[stream.ID()]
		require.NotNil(t, result.table)
		want, err := tableSettings(stream)
		require.NoError(t, err)
		assert.Equal(t, want.Ref, result.settings.Ref)
		assert.True(t, want.Schema.Equal(result.settings.Schema))
		assert.Same(t, engine.table(stream.ID()), result.table)
		assert.True(t, slices.ContainsFunc(checked, func(settings destination.TableSettings) bool { return settings.Ref == want.Ref }))
	}
	assert.Equal(t, 10, pool.limits.BatchRecords)
	require.NoError(t, pool.Close(context.Background()))
	assertClosedInOrder(t, engine.eventList())
}

func TestNewPoolOpenTableErrorClosesWhatOpened(t *testing.T) {
	streams := []types.StreamInterface{testStream("a", nil), testStream("b", nil), testStream("c", nil)}
	engine := &fakeEngine{openErr: map[string]error{"db.b": errBoom}}
	_, err := newPool(engine, streams...)
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to open table for stream[db.b]")
	assertClosedInOrder(t, engine.eventList())
}

func TestNewPoolOpenTablePanicIsRecovered(t *testing.T) {
	engine := &fakeEngine{openPanic: "db.p"}
	_, err := newPool(engine, testStream("ok", nil), testStream("p", nil))
	require.ErrorContains(t, err, "panic in open table[db.p]: open table exploded")
	assert.Equal(t, errs.InternalError, errs.From(err).Category)
	assertClosedInOrder(t, engine.eventList())
}

func TestPoolCloseClosesTablesThenDestination(t *testing.T) {
	engine := &fakeEngine{closeErr: errBoom}
	firstStream, secondStream := testStream("one", map[string]types.DataType{"v": types.Int64}), testStream("two", nil)
	pool := newTestPool(t, engine, 10, firstStream, secondStream)
	thread := newTestThread(t, pool, firstStream)
	pushRows(t, thread, 0, 3, 1)
	require.NoError(t, thread.Close(context.Background(), nil))

	err := pool.Close(context.Background())
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to close destination")
	events := engine.eventList()
	assertClosedInOrder(t, events)
	closes := 0
	for _, ev := range events {
		if strings.HasPrefix(ev, "table close ") {
			closes++
		}
	}
	assert.Equal(t, 2, closes)
	assert.Equal(t, int64(1), pool.outputs[firstStream.ID()].metrics.batches.Load(), "Close logs the merged stage metrics")
}

func TestPoolStats(t *testing.T) {
	stream := testStream("stats", nil)
	pool := newTestPool(t, &fakeEngine{}, 10, stream)
	pool.AddRecordsToSyncStats(40)
	pool.AddRecordsToSyncStats(2)
	assert.Equal(t, int64(42), pool.GetStats().TotalRecordsToSync.Load())
	assert.Same(t, pool.GetStats(), pool.GetStats())
}

func TestDropStreams(t *testing.T) {
	ctx := context.Background()
	engine := &fakeEngine{}
	config := &types.WriterConfig{Type: fakeType, WriterConfig: engine}

	require.NoError(t, DropStreams(ctx, config, nil))
	assert.Zero(t, engine.started.Load(), "nothing to drop: the engine is never started")

	firstStream, secondStream := testStream("a", nil), testStream("b", nil)
	secondStream.StreamMetadata.DestinationTable = "renamed"
	secondStream.StreamMetadata.DestinationDatabase = "Other DB"
	require.NoError(t, DropStreams(ctx, config, []types.StreamInterface{firstStream, secondStream}))
	assert.Equal(t, []destination.TableRef{tableRef(firstStream), tableRef(secondStream)}, engine.dropped)
	assert.Equal(t, "renamed", engine.dropped[1].DestinationTableName)
	assert.Equal(t, "other_db", engine.dropped[1].DestinationDatabase)
	assert.Equal(t, []string{"drop 2", "destination close"}, engine.eventList())
	assert.Empty(t, engine.tables, "DropStreams opens no table")
}

type dropFailEngine struct{ *fakeEngine }

func (dropFailEngine) DropTables(context.Context, []destination.TableRef) error { return errBoom }

func TestDropStreamsErrors(t *testing.T) {
	const failType types.DestinationType = "PIPELINE_TEST_DROP_FAIL"
	engine := &fakeEngine{closeErr: errors.New("close broke")}
	destination.Registered[failType] = func(any) (destination.Destination, error) { return dropFailEngine{engine}, nil }
	t.Cleanup(func() { delete(destination.Registered, failType) })

	err := DropStreams(context.Background(), &types.WriterConfig{Type: failType}, []types.StreamInterface{testStream("a", nil)})
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to drop streams")
	assert.Equal(t, []string{"destination close"}, engine.eventList(), "the engine is closed after a failed drop too")

	// A close error after a good drop is logged, not returned, as today.
	require.NoError(t, DropStreams(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: engine},
		[]types.StreamInterface{testStream("a", nil)}))

	secondEngine := &fakeEngine{newErr: errBoom}
	err = DropStreams(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: secondEngine},
		[]types.StreamInterface{testStream("a", nil)})
	require.ErrorIs(t, err, errBoom)
}
