package pipeline

import (
	"context"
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
	return NewPool(context.Background(), engine, streams, 10)
}

// assertTablesClosed checks that every opened table closed, and that the destination, which is the
// caller's, did not.
func assertTablesClosed(t *testing.T, events []string) {
	t.Helper()
	assert.NotContains(t, events, "destination close")
	for _, ev := range events {
		if key, ok := strings.CutPrefix(ev, "open "); ok {
			assert.Contains(t, events, "table close "+key)
		}
	}
}

// A bad filter is a config error: it fails before Check, before any table opens or row is read.
func TestNewPoolBadFilterFailsBeforeCheck(t *testing.T) {
	bad := testStream("bad", nil)
	bad.StreamMetadata.Filter = "this is not a filter"
	engine := &fakeEngine{}
	_, err := newPool(engine, testStream("good", nil), bad)
	require.ErrorContains(t, err, "stream[db.bad]: failed to parse filter")
	assert.Equal(t, errs.ConfigInvalid, errs.From(err).Category)
	assert.Empty(t, engine.eventList(), "no check, nothing opened")
}

func TestNewPoolBadTableSettingsFailBeforeCheck(t *testing.T) {
	engine := &fakeEngine{validateErr: map[string]error{"db.bad": errBoom}}
	_, err := newPool(engine, testStream("good", nil), testStream("bad", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "invalid table settings for stream[db.bad]")
	assert.Empty(t, engine.eventList(), "no check, nothing opened")
}

func TestNewPoolCheckError(t *testing.T) {
	engine := &fakeEngine{checkErr: errBoom}
	_, err := newPool(engine, testStream("a", nil), testStream("b", nil))
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to test destination")
	assert.Equal(t, []string{"check"}, engine.eventList())
}

func TestNewPoolValidatesEverySettingOnceAndOpensEveryTable(t *testing.T) {
	parsedStream, rawStream := testStream("a", map[string]types.DataType{"x": types.Int64}), testStream("b", nil, withRaw())
	engine := &fakeEngine{}
	pool, err := newPool(engine, parsedStream, rawStream, parsedStream) // a stream listed twice gets one output
	require.NoError(t, err)
	require.Len(t, engine.validated, 2)
	assert.Len(t, pool.outputs, 2)
	for _, stream := range []*types.ConfiguredStream{parsedStream, rawStream} {
		result := pool.outputs[stream.ID()]
		require.NotNil(t, result.table)
		want, err := tableSettings(stream)
		require.NoError(t, err)
		assert.Equal(t, want.Ref, result.settings.Ref)
		assert.True(t, want.Schema.Equal(result.settings.Schema))
		assert.Same(t, engine.table(stream.ID()), result.table)
		assert.True(t, slices.ContainsFunc(engine.validated, func(settings destination.TableSettings) bool { return settings.Ref == want.Ref }))
	}
	assert.Equal(t, 10, pool.limits.BatchRecords)
	require.NoError(t, pool.Close(context.Background()))
	assertTablesClosed(t, engine.eventList())
}

func TestNewPoolOpenTableErrorClosesWhatOpened(t *testing.T) {
	streams := []types.StreamInterface{testStream("a", nil), testStream("b", nil), testStream("c", nil)}
	engine := &fakeEngine{openErr: map[string]error{"db.b": errBoom}}
	_, err := newPool(engine, streams...)
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to open table for stream[db.b]")
	assertTablesClosed(t, engine.eventList())
}

func TestNewPoolOpenTablePanicIsRecovered(t *testing.T) {
	engine := &fakeEngine{openPanic: "db.p"}
	_, err := newPool(engine, testStream("ok", nil), testStream("p", nil))
	require.ErrorContains(t, err, "panic in open table[db.p]: open table exploded")
	assert.Equal(t, errs.InternalError, errs.From(err).Category)
	assertTablesClosed(t, engine.eventList())
}

func TestPoolCloseClosesEveryTable(t *testing.T) {
	engine := &fakeEngine{closeErr: errBoom}
	firstStream, secondStream := testStream("one", map[string]types.DataType{"v": types.Int64}), testStream("two", nil)
	pool := newTestPool(t, engine, 10, firstStream, secondStream)
	thread := newTestThread(t, pool, firstStream, ThreadOptions{})
	pushRows(t, thread, 0, 3, 1)
	require.NoError(t, thread.Close(context.Background(), nil))

	err := pool.Close(context.Background())
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to close table for stream[db.one]")
	assert.ErrorContains(t, err, "failed to close table for stream[db.two]")
	events := engine.eventList()
	assertTablesClosed(t, events)
	closes := 0
	for _, ev := range events {
		if strings.HasPrefix(ev, "table close ") {
			closes++
		}
	}
	assert.Equal(t, 2, closes)
	assert.Equal(t, int64(1), pool.outputs[firstStream.ID()].metrics.batches.Load(), "the stream's stage metrics")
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
	engine := &fakeEngine{}
	firstStream, secondStream := testStream("a", nil), testStream("b", nil)
	secondStream.StreamMetadata.DestinationTable = "renamed"
	secondStream.StreamMetadata.DestinationDatabase = "Other DB"
	streams := []types.StreamInterface{firstStream, secondStream}
	require.NoError(t, DropStreams(context.Background(), engine, streams))
	assert.Equal(t, []destination.TableRef{tableRef(firstStream), tableRef(secondStream)}, engine.dropped)
	assert.Equal(t, "renamed", engine.dropped[1].DestinationTableName)
	assert.Equal(t, "other_db", engine.dropped[1].DestinationDatabase)
	assert.Equal(t, []string{"drop 2"}, engine.eventList(), "no table opens, and the destination stays up for the caller")

	engine.dropErr = errBoom
	err := DropStreams(context.Background(), engine, streams)
	require.ErrorIs(t, err, errBoom)
	assert.ErrorContains(t, err, "failed to drop streams")
}
