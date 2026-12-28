package pipeline

import (
	"context"
	encjson "encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

func TestRawDataIsTodaysJSON(t *testing.T) {
	stream := testStream("raw", map[string]types.DataType{"Region": types.String, "day": types.TimestampMicro},
		withRaw(), withPartition("/{Region, identity}/{day, day}/{now(), hour}"))
	when := time.Date(2024, 2, 3, 4, 5, 6, 789123456, time.FixedZone("x", 3600))
	rows := []types.RawRecord{
		row(0, "c", map[string]any{
			"Region": "eu", "day": when, "html": "<a href=\"x\">&</a>", "unicode": "héllo 世界  ",
			"nested": map[string]any{"z": 1, "a": []any{1, "two", nil, 3.5}}, "nil": nil,
			"bytes": []byte{0, 1, 2, 255}, "big": int64(math.MaxInt64), "num": encjson.Number("12.50"),
			"float": 1e21, "small": 1e-7, "bool": true,
		}),
		row(1, "u", map[string]any{}),
		row(2, "d", map[string]any{"region": "lower-case key", "day": "2024-01-01"}),
	}
	engine := &fakeEngine{}
	table := runV2(t, engine, stream, 10, rows)
	got := committedRows(table)
	require.Len(t, got, len(rows))
	for i, record := range rows {
		want, err := encjson.Marshal(record.Data) // today: iceberg.go and parquet.go raw paths
		require.NoError(t, err)
		assert.Equal(t, string(want), got[i][constants.StringifiedData], "row %d", i)
		assert.Equal(t, record.OlakeColumns[constants.OlakeID], got[i][constants.OlakeID])
		assert.Equal(t, record.OlakeColumns[constants.OpType], got[i][constants.OpType])
		assert.Equal(t, testTime.UnixMicro(), got[i][constants.OlakeTimestamp])
	}
	// Partition columns, read from the source row by the regex's name (Source), else by the
	// destination name.
	assert.Equal(t, "eu", got[0]["region"])
	assert.Equal(t, when.UnixMicro(), got[0]["day"])
	assert.NotContains(t, got[1], "region")
	assert.NotContains(t, got[1], "day")
	assert.Equal(t, "lower-case key", got[2]["region"])
	assert.Equal(t, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro(), got[2]["day"])

	// A raw table never evolves: new keys stay inside data.
	assert.Empty(t, table.proposalList())
	assert.Zero(t, table.writerList()[0].evolves)
}

func TestRawPartitionSourceWinsOverDestinationName(t *testing.T) {
	stream := testStream("rawboth", map[string]types.DataType{"Region": types.String},
		withRaw(), withPartition("/{Region, identity}"))
	table := runV2(t, &fakeEngine{}, stream, 10, []types.RawRecord{
		row(0, "c", map[string]any{"Region": "from source key", "region": "from destination key"}),
	})
	assert.Equal(t, "from source key", committedRows(table)[0]["region"])
}

func TestRawUnmarshalableDataFailsTheBatch(t *testing.T) {
	stream := testStream("rawnan", nil, withRaw())
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, 10, stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{})
	require.NoError(t, thread.Push(context.Background(), row(0, "c", map[string]any{"f": math.NaN()}), 1))
	err := thread.Close(context.Background(), nil)
	require.ErrorContains(t, err, "failed to marshal raw data")
	assert.True(t, destination.IsWriteFailure(err))
	writer := engine.table(stream.ID()).writerList()[0]
	assert.Zero(t, writer.commits)
	assert.Equal(t, 1, writer.aborts)
}

func TestRawPartitionValueThatDoesntFit(t *testing.T) {
	stream := testStream("rawbad", map[string]types.DataType{"day": types.TimestampMicro},
		withRaw(), withPartition("/{day, day}"))
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, 10, stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{})
	require.NoError(t, thread.Push(context.Background(), row(0, "c", map[string]any{"day": "not a date"}), 1))
	err := thread.Close(context.Background(), nil)
	require.ErrorContains(t, err, "column day")
	assert.True(t, destination.IsWriteFailure(err))
}

func TestRawFilterIsNeverApplied(t *testing.T) {
	stream := testStream("rawfilter", map[string]types.DataType{"v": types.Int64}, withRaw(),
		withFilter("", types.FilterCondition{Column: "v", Operator: ">", Value: 100.0}))
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, 10, stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{ApplyFilter: true})
	require.NoError(t, thread.Push(context.Background(), row(0, "c", map[string]any{"v": int64(1)}), 1))
	require.NoError(t, thread.Close(context.Background(), nil))
	assert.Equal(t, []string{"0"}, ids(committedRows(engine.table(stream.ID()))))
	assert.Zero(t, pool.GetStats().RecordsFiltered.Load())
}

func TestRawAcrossChunksKeepsOrder(t *testing.T) {
	withGOMAXPROCS(t, 3)
	stream := testStream("rawchunks", nil, withRaw())
	rows := make([]types.RawRecord, 1000)
	for i := range rows {
		rows[i] = row(i, "c", map[string]any{"i": i})
	}
	table := runV2(t, &fakeEngine{}, stream, 1000, rows)
	assert.Equal(t, seqIDs(0, 1000), ids(committedRows(table)))
	assert.Len(t, table.writerList()[0].records, 3)
}
