package mongodb

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// v is a seeded field value: the value written to the document and the value the destination returns.
func v(source, expected any) integration.PartitionValue {
	return integration.PartitionValue{Source: source, Expected: expected}
}

// mongodbPartitionTables lists the partition tables of the MongoDB suite, with the rows each holds (see
// integration.PartitionCase). A row sets one field to a value other than the base document's, so the row lands in
// another partition; the values are after 1970 and before year 2200, which keeps clear of the known writer limits on far
// and pre-epoch dates, and dates keep to the millisecond BSON stores.
// A table names each source field once, so the largest number of transforms one field needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ.
var mongodbPartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{id_int32_edge,identity}/{id_bigint,identity}" +
			"/{id_double,identity}/{id_bool,identity}/{name_varchar,identity}" +
			"/{id_timestamp,identity}/{id_int64_edge,identity}" +
			"/{id_double_max,identity}/{id_double_tiny,identity}" +
			"/{id_double_negzero,identity}/{id_string_empty,identity}" +
			"/{id_string_special,identity}" +
			"/{id_date_preepoch,identity}",
		Rows: []integration.PartitionRow{
			{"id_int32_edge": v(int32(2147483647), int32(2147483647))},
			{"id_bigint": v(int64(-123456789), int64(-123456789))},
			{"id_double": v(0.5, 0.5)},
			{"id_bool": v(false, false)},
			{"name_varchar": v("a", "a")},
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
			{"id_int64_edge": v(int64(math.MaxInt64), int64(math.MaxInt64))},
			{"id_double_max": v(-math.MaxFloat64, -math.MaxFloat64)},
			{"id_double_tiny": v(-5e-324, -5e-324)},
			{"id_double_negzero": v(1.5, 1.5)},
			{"id_string_empty": v("x", "x")},
			{"id_string_special": v("plain", "plain")},
			{"id_date_preepoch": v(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC), arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key: "t2",
		Regex: "/{id_int32_edge,bucket[4]}/{id_bigint,bucket[4]}" +
			"/{name_varchar,bucket[8]}/{id_timestamp,bucket[4]}" +
			"/{id_int64_edge,bucket[8]}/{id_string_empty,bucket[8]}" +
			"/{id_string_special,bucket[8]}" +
			"/{id_date_preepoch,bucket[4]}",
		Rows: []integration.PartitionRow{
			{"id_int32_edge": v(int32(2147483647), int32(2147483647))},
			{"id_bigint": v(int64(-123456789), int64(-123456789))},
			{"name_varchar": v("a", "a")},
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
			{"id_int64_edge": v(int64(math.MaxInt64), int64(math.MaxInt64))},
			{"id_string_empty": v("x", "x")},
			{"id_string_special": v("plain", "plain")},
			{"id_date_preepoch": v(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC), arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key: "t3",
		Regex: "/{id_int32_edge,truncate[10]}/{id_bigint,bucket[8]}" +
			"/{name_varchar,truncate[3]}/{id_timestamp,year}" +
			"/{id_int64_edge,truncate[100]}/{id_string_empty,truncate[3]}" +
			"/{id_string_special,truncate[3]}/{id_date_preepoch,year}",
		Rows: []integration.PartitionRow{
			{"id_int32_edge": v(int32(2147483647), int32(2147483647))},
			{"id_bigint": v(int64(-123456789), int64(-123456789))},
			{"name_varchar": v("a", "a")},
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
			{"id_int64_edge": v(int64(math.MaxInt64), int64(math.MaxInt64))},
			{"id_string_empty": v("x", "x")},
			{"id_string_special": v("plain", "plain")},
			{"id_date_preepoch": v(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC), arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key: "t4",
		Regex: "/{id_bigint,truncate[100]}/{id_timestamp,month}" +
			"/{id_date_preepoch,month}",
		Rows: []integration.PartitionRow{
			{"id_bigint": v(int64(-123456789), int64(-123456789))},
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
			{"id_date_preepoch": v(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC), arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:   "t5",
		Regex: "/{id_timestamp,day}",
		Rows: []integration.PartitionRow{
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:   "t6",
		Regex: "/{id_timestamp,hour}",
		Rows: []integration.PartitionRow{
			{"id_timestamp": v(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC), arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC).UnixMicro()))},
		},
	},
}

// mongodbTableOf finds the partition case of a table by its key.
func mongodbTableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range mongodbPartitionTables {
		if table.Key == key {
			return table
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// The partition tables' rows are copies of document 1 (id 1), under the ids integration.SeedID and CopyID count from.
// The inserted and moved documents get an id_cursor above every earlier one, so the incremental sync, which reads the
// documents above its saved cursor, reads them too.
const (
	mongodbRowKey      = "id"
	mongodbCopyCursor  = 1000
	mongodbMovedCursor = 3000
)

// executeMongoSeed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// collection.
func executeMongoSeed(ctx context.Context, t *testing.T, collection *mongo.Collection, tableKey, operation string) {
	t.Helper()
	table := mongodbTableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	// document reads the document with the key id
	document := func(id int64) bson.M {
		var doc bson.M
		require.NoErrorf(t, collection.FindOne(ctx, bson.M{mongodbRowKey: id}).Decode(&doc), "failed to read document %d", id)
		return doc
	}
	// copyDocument inserts a copy of document from under the key to, with the fields of set replaced
	copyDocument := func(from, to int64, set bson.M) {
		doc := document(from)
		delete(doc, "_id")
		//nolint:gosec // G115: the seeded ids are 100 and 200 plus a handful
		doc[mongodbRowKey] = int32(to)
		for field, value := range set {
			doc[field] = value
		}
		_, err := collection.InsertOne(ctx, doc)
		require.NoErrorf(t, err, "%s failed to copy document %d as %d", operation, from, to)
	}

	switch operation {
	case integration.SeedAddOp:
		for i, row := range rows {
			set := bson.M{}
			for field, value := range row {
				set[field] = value.Source
			}
			copyDocument(1, integration.SeedID+int64(i), set)
		}
	case integration.SeedInsertOp:
		for i := range n {
			//nolint:gosec // G115: a cursor of 1000 plus a handful
			copyDocument(integration.SeedID+int64(i), integration.CopyID+int64(i), bson.M{"id_cursor": int32(mongodbCopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches
			next := document(integration.CopyID + int64((i+1)%n))
			//nolint:gosec // G115: a cursor of 3000 plus a handful
			set := bson.M{"id_cursor": int32(mongodbMovedCursor + i)}
			for _, field := range table.Columns() {
				set[field] = next[field]
			}
			_, err := collection.UpdateOne(ctx, bson.M{mongodbRowKey: integration.SeedID + int64(i)}, bson.M{"$set": set})
			require.NoErrorf(t, err, "failed to move document %d", integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		_, err := collection.DeleteMany(ctx, bson.M{mongodbRowKey: bson.M{"$in": bson.A{integration.SeedID, integration.SeedID + int64(n)}}})
		require.NoError(t, err, "failed to delete the first seeded document and its twin")
	}
}

// mongodbPartitionSettings is the filter and excluded column every partition table is selected with (the partition regex is
// each case's own). They are the settings the removed second default table carried.
var mongodbPartitionSettings = testutils.StreamSettings{
	ExcludedColumns: []string{"excludedColumn"},
	FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "id_double",
					"operator": "<",
					"value": 239834.89
				},
				{
					"column": "id_timestamp",
					"operator": ">=",
					"value": "2022-07-01T15:30:00.000+00:00"
				}
			]
		}`,
}
