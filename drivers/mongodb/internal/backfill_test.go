package driver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// chunkTestDestination is the fake destination TestMongoGetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "mongodb-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking writes nothing.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

// setupTestMongo connects to this test's own database and inserts docs into collection.
func setupTestMongo(t *testing.T, collection string, docs []any) *Mongo {
	t.Helper()
	m := &Mongo{config: testConfig(testhandler.New(t))}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	db := m.client.Database(m.config.Database)
	require.NoError(t, db.CreateCollection(t.Context(), collection))
	if len(docs) > 0 {
		_, err := db.Collection(collection).InsertMany(t.Context(), docs)
		require.NoError(t, err)
	}
	return m
}

func TestMongoGetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
	require.NoError(t, err)
	// objectIDDocs are 50 documents whose ObjectIDs are a minute apart.
	var objectIDDocs []any
	for i := range 50 {
		id := primitive.NewObjectIDFromTimestamp(time.Date(2024, 1, 1, 0, i, 0, 0, time.UTC))
		objectIDDocs = append(objectIDDocs, bson.D{{Key: "_id", Value: id}, {Key: "n", Value: i}})
	}
	// mixedIDDocs hold ids of three BSON types, which sort by type before value.
	var mixedIDDocs []any
	for i := range 5 {
		mixedIDDocs = append(mixedIDDocs,
			bson.D{{Key: "_id", Value: int32(i)}},
			bson.D{{Key: "_id", Value: fmt.Sprintf("key-%d", i)}},
			bson.D{{Key: "_id", Value: primitive.NewObjectID()}},
		)
	}

	testCases := []struct {
		name     string
		docs     []any
		strategy string
		// chunkBytes, when set, replaces the bytes a chunk targets.
		chunkBytes int64
		canceled   bool
		// wantChunks, when set, are the exact chunks; every case checks each document is read by one chunk.
		wantChunks []types.Chunk
		wantErr    string
	}{
		{
			name:       "an empty collection has no chunks",
			wantChunks: []types.Chunk{},
		},
		{
			name: "ObjectIDs under one split are one chunk open from the smallest id",
			docs: objectIDDocs,
			wantChunks: []types.Chunk{
				{
					Min: objectIDDocs[0].(bson.D)[0].Value.(primitive.ObjectID).Hex(),
					Max: nil,
				},
			},
		},
		{
			name:     "the timestamp strategy splits ObjectIDs by their time",
			docs:     objectIDDocs,
			strategy: "timestamp",
		},
		{
			name:       "ids of mixed types split into buckets that cross type brackets",
			docs:       mixedIDDocs,
			chunkBytes: 1,
		},
		{
			name:     "a canceled split fails",
			docs:     objectIDDocs,
			canceled: true,
			wantErr:  "failed to fetch collection stats",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
			m := setupTestMongo(t, "orders", tc.docs)
			m.config.ChunkingStrategy = tc.strategy
			stream := types.NewStream("orders", m.config.Database, nil).Wrap(0)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			chunks, err := m.GetOrSplitChunks(ctx, pool, stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantChunks != nil {
				require.ElementsMatch(t, tc.wantChunks, chunks.Array())
			}
			// Every document comes back from exactly one chunk.
			seen := map[string]int{}
			for _, chunk := range chunks.Array() {
				err := m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					seen[fmt.Sprintf("%T:%v", record["_id"], record["_id"])]++
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
			}
			for id, reads := range seen {
				require.Equal(t, 1, reads, "document %s read by more than one chunk", id)
			}
			require.Equal(t, len(tc.docs), len(seen), "distinct documents read")
		})
	}
}

func TestMongoChunkIterator(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2024, 1, d, 0, 0, 0, 0, time.UTC) }
	// Item 4 has no date.
	items := []any{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "qty", Value: int32(1)}, {Key: "name", Value: "a"}, {Key: "active", Value: true}, {Key: "at", Value: day(1)}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "qty", Value: int32(2)}, {Key: "name", Value: "b"}, {Key: "active", Value: false}, {Key: "at", Value: day(2)}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "qty", Value: int32(3)}, {Key: "name", Value: "c"}, {Key: "active", Value: true}, {Key: "at", Value: day(3)}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "qty", Value: int32(4)}, {Key: "name", Value: "d"}, {Key: "active", Value: false}},
	}
	// wholeCollection is a chunk read back from state, where JSON turned its bounds into floats.
	wholeCollection := types.Chunk{Min: float64(1), Max: nil}
	normalized := true
	errUnwritable := errors.New("destination is unwritable")

	testCases := []struct {
		name         string
		chunk        types.Chunk
		filter       string
		filterConfig *types.FilterConfig
		canceled     bool
		callbackErr  error
		wantIDs      []int32
		wantErr      string
	}{
		{
			name: "reads the documents from the chunk min up to its max",
			chunk: types.Chunk{
				Min: float64(2),
				Max: float64(4),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name: "a chunk without a max reads to the end",
			chunk: types.Chunk{
				Min: float64(3),
				Max: nil,
			},
			wantIDs: []int32{3, 4},
		},
		{
			name:    "a legacy number filter keeps the matching documents",
			chunk:   wholeCollection,
			filter:  "qty > 2",
			wantIDs: []int32{3, 4},
		},
		{
			name:    "a legacy filter joins a quoted text and a number condition",
			chunk:   wholeCollection,
			filter:  `name = "a" or qty >= 4`,
			wantIDs: []int32{1, 4},
		},
		{
			name:    "a legacy boolean filter matches booleans",
			chunk:   wholeCollection,
			filter:  "active = true",
			wantIDs: []int32{1, 3},
		},
		{
			name:    "a legacy date filter compares dates",
			chunk:   wholeCollection,
			filter:  `at < "2024-01-02"`,
			wantIDs: []int32{1},
		},
		{
			name:    "a legacy null filter matches documents without the field",
			chunk:   wholeCollection,
			filter:  "at = null",
			wantIDs: []int32{4},
		},
		{
			name:  "a filter config joins typed conditions",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				LogicalOperator: "AND",
				Conditions: []types.FilterCondition{
					{
						Column:   "qty",
						Operator: ">=",
						Value:    float64(2),
					},
					{
						Column:   "at",
						Operator: "<=",
						Value:    "2024-01-02T00:00:00Z",
					},
				},
			},
			wantIDs: []int32{2},
		},
		{
			name:    "a filter that does not parse fails",
			chunk:   wholeCollection,
			filter:  "qty >> 2",
			wantErr: "failed to parse filter during chunk iteration",
		},
		{
			name: "a chunk from null to a timestamp reads every number id",
			chunk: types.Chunk{
				Min: nil,
				Max: primitive.Timestamp{T: 1},
			},
			wantIDs: []int32{1, 2, 3, 4},
		},
		{
			name: "a chunk from an object to binary data reads no number id",
			chunk: types.Chunk{
				Min: map[string]any{"a": int32(1)},
				Max: primitive.Binary{Data: []byte{1}},
			},
		},
		{
			name: "a chunk from a boolean to a date reads no number id",
			chunk: types.Chunk{
				Min: true,
				Max: day(1),
			},
		},
		{
			name: "a chunk bound of a type an _id cannot hold fails",
			chunk: types.Chunk{
				Min: float64(1),
				Max: []string{"a"},
			},
			wantErr: "failed to build filter for chunk",
		},
		{
			name:    "a legacy filter with a fraction compares as a number",
			chunk:   wholeCollection,
			filter:  "qty > 2.5",
			wantIDs: []int32{3, 4},
		},
		{
			name:  "a filter config text that is not a date compares as text",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "name",
						Operator: "=",
						Value:    "b",
					},
				},
			},
			wantIDs: []int32{2},
		},
		{
			name:  "a filter config column the server takes for an operator fails",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "$qty",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			wantErr: "failed to create cursor",
		},
		{
			name:        "a document the destination cannot take fails the read",
			chunk:       wholeCollection,
			callbackErr: errUnwritable,
			wantErr:     "failed to send message to writer",
		},
		{
			name:     "a canceled read fails",
			chunk:    wholeCollection,
			canceled: true,
			wantErr:  "failed to check if _id is ObjectID",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := setupTestMongo(t, "items", items)
			stream := types.NewStream("items", m.config.Database, nil).Wrap(0)
			stream.StreamMetadata.Filter = tc.filter
			if tc.filterConfig != nil {
				stream.StreamMetadata.Normalization = &normalized
				stream.StreamMetadata.FilterConfig = tc.filterConfig
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var gotIDs []int32
			err := m.ChunkIterator(ctx, stream, tc.chunk, func(_ context.Context, record map[string]any, _ int64) error {
				gotIDs = append(gotIDs, record["_id"].(int32))
				return tc.callbackErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}

func idClause(op string, v any) bson.D {
	return bson.D{{Key: "_id", Value: bson.D{{Key: op, Value: v}}}}
}

func TestBuildChunkFilter(t *testing.T) {
	oid, err := primitive.ObjectIDFromHex("62a1c5577146a407536dbd74")
	require.NoError(t, err)
	stringBracket := bson.A{"string", "symbol"}

	testCases := []struct {
		name     string
		min, max any
		expected bson.D
	}{
		{
			name:     "same bracket uses a plain range",
			min:      float64(48),
			max:      int64(1200525751),
			expected: bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: float64(48)}, {Key: "$lt", Value: int64(1200525751)}}}},
		},
		{
			name: "number to ObjectID covers every bracket in between",
			min:  int32(1357415547),
			max:  oid,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", int32(1357415547)),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$lt", oid),
			}}},
		},
		{
			name: "open number chunk covers every later bracket",
			min:  float64(1357415547),
			max:  nil,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", float64(1357415547)),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$type", "objectId"),
				idClause("$type", "bool"),
				idClause("$type", "date"),
				idClause("$type", "timestamp"),
			}}},
		},
		{
			name: "open ObjectID chunk covers the brackets after ObjectID",
			min:  oid,
			max:  nil,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", oid),
				idClause("$type", "bool"),
				idClause("$type", "date"),
				idClause("$type", "timestamp"),
			}}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := buildChunkFilter(tc.min, tc.max)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}

	t.Run("max before min fails", func(t *testing.T) {
		_, err := buildChunkFilter(oid, float64(5))
		assert.ErrorContains(t, err, "sorts before min")
	})

	t.Run("unsupported type fails", func(t *testing.T) {
		_, err := buildChunkFilter(primitive.Regex{Pattern: "a"}, nil)
		assert.ErrorContains(t, err, "unsupported _id type")
	})
}

func TestDecodeChunkBound(t *testing.T) {
	hex := "62a1c5577146a407536dbd74"
	oid, err := primitive.ObjectIDFromHex(hex)
	require.NoError(t, err)

	assert.Equal(t, oid, decodeChunkBound(hex, true), "hex string becomes ObjectID when the collection holds ObjectIDs")
	assert.Equal(t, hex, decodeChunkBound(hex, false), "hex string stays a string when the collection holds no ObjectIDs")
	assert.Equal(t, "order-1", decodeChunkBound("order-1", true), "non hex string stays a string")
	assert.Equal(t, float64(48), decodeChunkBound(float64(48), true), "number from state stays a number")
	assert.Nil(t, decodeChunkBound(nil, true))
}
