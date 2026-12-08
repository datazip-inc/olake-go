package driver

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMongoGetStreamNames(t *testing.T) {
	testCases := []struct {
		name        string
		collections []string
		want        []string
	}{
		{
			name:        "lists the collections of the configured database",
			collections: []string{"users", "orders"},
			want:        []string{"users", "orders"},
		},
		{
			name: "a database without collections has no streams",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			m := &Mongo{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close(context.Background()) })
			for _, collection := range tc.collections {
				require.NoError(t, m.client.Database(config.Database).CreateCollection(t.Context(), collection))
			}

			got, err := m.GetStreamNames(t.Context())
			require.NoError(t, err)
			want := make([]types.StreamID, 0, len(tc.want))
			for _, name := range tc.want {
				want = append(want, types.StreamID{Namespace: config.Database, Name: name})
			}
			require.ElementsMatch(t, want, got)
		})
	}
}

func TestMongoProduceSampledSchema(t *testing.T) {
	createdAt := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	testCases := []struct {
		name     string
		docs     []any
		limit    int
		cdc      bool
		canceled bool
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns   map[string][]types.DataType
		wantSyncModes []types.SyncMode
		wantErr       string
	}{
		{
			name: "infers each field's type from its BSON value",
			docs: []any{
				bson.D{
					{Key: "_id", Value: primitive.NewObjectID()},
					{Key: "count", Value: int32(7)},
					{Key: "total", Value: int64(1) << 40},
					{Key: "price", Value: 9.5},
					{Key: "name", Value: "widget"},
					{Key: "active", Value: true},
					{Key: "created", Value: createdAt},
					{Key: "created_ms", Value: createdAt.Add(123 * time.Millisecond)},
					{Key: "amount", Value: primitive.NewDecimal128(0, 1250)},
					{Key: "blob", Value: primitive.Binary{Data: []byte{0xde, 0xad}}},
					{Key: "tags", Value: bson.A{"a", "b"}},
					{Key: "address", Value: bson.D{{Key: "city", Value: "x"}}},
					{Key: "nothing", Value: nil},
				},
			},
			limit: 10,
			wantColumns: map[string][]types.DataType{
				"_id":        {types.String},
				"count":      {types.Int32},
				"total":      {types.Int64},
				"price":      {types.Float64},
				"name":       {types.String},
				"active":     {types.Bool},
				"created":    {types.Timestamp},
				"created_ms": {types.TimestampMilli},
				"amount":     {types.String},
				"blob":       {types.String},
				"tags":       {types.Array},
				"address":    {types.Object},
				"nothing":    {types.Null},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "samples only the first and the last documents up to the limit",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "first", Value: int32(1)}},
				bson.D{{Key: "_id", Value: int32(2)}, {Key: "middle", Value: int32(2)}},
				bson.D{{Key: "_id", Value: int32(3)}, {Key: "last", Value: int32(3)}},
			},
			limit: 1,
			wantColumns: map[string][]types.DataType{
				"_id":   {types.Int32},
				"first": {types.Int32},
				"last":  {types.Int32},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the resume token column and the cdc sync modes",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}},
			},
			limit: 10,
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"_id":          {types.Int32},
				CDCResumeToken: {types.String, types.Null},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name: "a canceled discover fails",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}},
			},
			limit:    10,
			canceled: true,
			wantErr:  "failed to produce schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := setupTestMongo(t, "things", tc.docs)
			m.CDCSupport = tc.cdc
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := m.ProduceSampledSchema(ctx, types.StreamID{Namespace: m.config.Database, Name: "things"}, tc.limit)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, []string{constants.MongoPrimaryID}, stream.SourceDefinedPrimaryKey.Array())
			// Every sampled field can be a cursor; the resume token column is not sampled.
			wantCursorFields := slices.DeleteFunc(slices.Collect(maps.Keys(tc.wantColumns)), func(column string) bool {
				return column == CDCResumeToken
			})
			require.ElementsMatch(t, wantCursorFields, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, tc.wantSyncModes, stream.SupportedSyncModes.Array())
		})
	}
}
