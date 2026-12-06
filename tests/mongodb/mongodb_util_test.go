package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var (
	nestedDoc = bson.M{
		"nested_string":    "nested_value",
		"nested_int":       42,
		"nested_timestamp": time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
	}
)

// performanceCDCStreams is the CDC stream set the performance suite drives, shared between the
// performance.TestHandler config and the perf operations below.
var performanceCDCStreams = []string{"tweets_cdc"}

func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	// directConnection because the replica set advertises its member as host.docker.internal,
	// which only the driver's container resolves; the harness dials the published port directly.
	config := conf.SourceBaseConfig
	connStr := fmt.Sprintf(
		"mongodb://%s:%s@%s/?authSource=%s&readPreference=%s&directConnection=true",
		config.String("username"),
		config.String("password"),
		strings.Join(config.Hosts("hosts"), ","),
		config.String("authdb"),
		config.String("read_preference"),
	)
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(connStr))
	require.NoError(t, err, "failed to connect to mongodb at %s", strings.Join(config.Hosts("hosts"), ","))
	defer func() {
		if err := client.Disconnect(ctx); err != nil {
			t.Logf("warning: failed to disconnect from MongoDB: %v", err)
		}
	}()

	integrationTestCollection := conf.TableName(tableKey)
	db := client.Database(config.String("database"))
	collection := db.Collection(integrationTestCollection)

	switch operation {
	case "create":
		// Create collection by inserting a dummy document and then deleting it
		dummyDoc := bson.M{"_dummy": "create_collection"}
		_, err := collection.InsertOne(ctx, dummyDoc)
		require.NoError(t, err, "Failed to create collection")
		_, err = collection.DeleteOne(ctx, bson.M{"_dummy": "create_collection"})
		require.NoError(t, err, "Failed to clean up dummy document")

	case "drop":
		err := collection.Drop(ctx)
		require.NoError(t, err, "Failed to drop collection")

	case "drop-all":
		require.NoError(t, db.Drop(ctx), "Failed to drop database")

	case "clean":
		_, err := collection.DeleteMany(ctx, bson.M{})
		require.NoError(t, err, "Failed to clean collection")

	case "add":
		insertTestData(ctx, t, collection, "varchar_val")
		return

	case integration.SeedAddOp:
		// the partition tables' add: the base documents, then their own
		insertTestData(ctx, t, collection, "varchar_val")
		executeMongoSeed(ctx, t, collection, tableKey, operation)
		return

	case integration.SeedInsertOp, integration.SeedUpdateOp, integration.SeedDeleteOp:
		executeMongoSeed(ctx, t, collection, tableKey, operation)

	case "seed_concurrent_backfill":
		insertConcurrentBackfillData(ctx, t, collection)
		return

	case "add_two":
		// the second table's add: the same documents with its own name_varchar
		insertTestData(ctx, t, collection, "varchar_val_two")
		return

	case "add_mixed_id_mostly_objectid", "add_mixed_id_mostly_integer":
		mixedCase, _ := mixedIDCaseBySeedOp(operation)
		insertMixedIDData(ctx, t, collection, mixedCase.docs())
		return

	case "insert":
		insertCDCDocuments(ctx, t, collection, "varchar_val")

	case "insert_two":
		// the second table's insert: the same document with its own name_varchar
		insertCDCDocuments(ctx, t, collection, "varchar_val_two")

	case "insert_2pc":
		doc2 := bson.M{
			"id_bigint":             int64(123456789012345),
			"id_int":                int32(100),
			"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
			"id_double":             float64(123.456),
			"id_bool":               true,
			"id_cursor":             int32(7),
			"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
			"id_nil":                nil,
			"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
			"id_nested":             nestedDoc,
			"id_minkey":             primitive.MinKey{},
			"id_maxkey":             primitive.MaxKey{},
			"name_varchar":          "varchar_val",
			"id_int32_edge":         int32(-2147483648),
			"id_int64_edge":         int64(-9223372036854775808),
			"id_double_max":         float64(1.7976931348623157e308),
			"id_double_tiny":        float64(5e-324),
			"id_double_negzero":     math.Copysign(0, -1),
			"id_string_empty":       "",
			"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
			"id_string_long":        strings.Repeat("x", 100000),
			"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_val_to_null":        int32(5),
			"id_val_to_null_string": "x",
			"id_val_to_null_double": float64(2.5),
			"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_null_stay":          nil,
			"id_empty_doc":          bson.M{},
			"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
			"id_decimal128":         mustDecimal128("123.456"),
			"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
			"id_array":              bson.A{int32(1), int32(2), int32(3)},
			"id_double_nan":         math.NaN(),
			"id_double_inf":         math.Inf(1),
		}
		_, err2 := collection.InsertOne(ctx, doc2)
		require.NoError(t, err2, "Failed to insert document (insert_2pc)")

	case "update":
		updateCDCDocument(ctx, t, collection, "updated varchar")

	case "update_table2":
		// the second table's update: the same change with its own name_varchar
		updateCDCDocument(ctx, t, collection, "updated varchar two")

	case "delete":
		filter := bson.M{"id": 1}
		_, err := collection.DeleteOne(ctx, filter)
		require.NoError(t, err, "Failed to delete document")

	case "setup_cdc":
		// truncate the cdc tables
		for _, cdcStream := range performanceCDCStreams {
			_, err := client.Database(config.String("database")).Collection(cdcStream).DeleteMany(ctx, bson.D{})
			require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		}
		return

	case "bulk_cdc_data_insert":
		backfillStreams := performance.GetBackfillStreamsFromCDC(performanceCDCStreams)
		totalRows := 15000000

		// TODO: insert data in batch
		// insert the data into the cdc tables concurrently
		err := testutils.Concurrent(ctx, performanceCDCStreams, len(performanceCDCStreams), func(ctx context.Context, cdcStream string, executionNumber int) error {
			srcColl := client.Database(config.String("database")).Collection(backfillStreams[executionNumber])
			destColl := client.Database(config.String("database")).Collection(cdcStream)

			cursor, err := srcColl.Find(ctx, bson.D{}, options.Find().SetLimit(int64(totalRows)))
			if err != nil {
				return fmt.Errorf("stream: %s, error: %s", cdcStream, err)
			}
			defer cursor.Close(ctx)

			var docs []interface{}
			for cursor.Next(ctx) {
				var doc bson.M
				if err := cursor.Decode(&doc); err != nil {
					return err
				}
				docs = append(docs, doc)
			}
			if err := cursor.Err(); err != nil {
				return err
			}
			if len(docs) == 0 {
				return nil
			}
			_, err = destColl.InsertMany(ctx, docs)
			if err != nil {
				return fmt.Errorf("stream: %s, error: %s", cdcStream, err)
			}
			return nil
		})
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		return
	}
}

// seedDocument is the document every seeded row starts from; callers set the per-row fields, and
// seedColumnTypes reads the types off it.
func seedDocument() bson.M {
	return bson.M{
		"id_bigint":             int64(123456789012345),
		"id_int":                int32(100),
		"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
		"id_double":             float64(123.456),
		"id_bool":               true,
		"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
		"id_nil":                nil,
		"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
		"id_nested":             nestedDoc,
		"id_minkey":             primitive.MinKey{},
		"id_maxkey":             primitive.MaxKey{},
		"name_varchar":          "varchar_val",
		"id_int32_edge":         int32(-2147483648),
		"id_int64_edge":         int64(-9223372036854775808),
		"id_double_max":         float64(1.7976931348623157e308),
		"id_double_tiny":        float64(5e-324),
		"id_double_negzero":     math.Copysign(0, -1),
		"id_string_empty":       "",
		"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"id_string_long":        strings.Repeat("x", 100000),
		"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_val_to_null":        int32(5),
		"id_val_to_null_string": "x",
		"id_val_to_null_double": float64(2.5),
		"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_null_stay":          nil,
		"id_empty_doc":          bson.M{},
		"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
		"id_decimal128":         mustDecimal128("123.456"),
		"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
		"id_array":              bson.A{int32(1), int32(2), int32(3)},
		"id_double_nan":         math.NaN(),
		"id_double_inf":         math.Inf(1),
		"excludedColumn":        100,
	}
}

// seedColumnTypes tags every seed field with its BSON type name (regex, date, ...), read off the
// seed document itself, so a data_types rule in compatibility_rules.json follows a seed edit with
// nothing to declare.
func seedColumnTypes() map[string][]string {
	types := map[string][]string{}
	for field, value := range seedDocument() {
		bsonType, _, err := bson.MarshalValue(value)
		if err != nil {
			continue
		}
		types[field] = []string{strings.ToLower(bsonType.String())}
	}
	return types
}

// insertCDCDocuments inserts the document the CDC insert case syncs, with varcharName in name_varchar, and a document
// the filter drops.
func insertCDCDocuments(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	// Insert the same data as the add operation
	doc := bson.M{
		"id_bigint":             int64(123456789012345),
		"id_int":                int32(100),
		"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
		"id_double":             float64(123.456),
		"id_bool":               true,
		"id_cursor":             int32(6),
		"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
		"id_nil":                nil,
		"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
		"id_nested":             nestedDoc,
		"id_minkey":             primitive.MinKey{},
		"id_maxkey":             primitive.MaxKey{},
		"name_varchar":          varcharName,
		"id_int32_edge":         int32(-2147483648),
		"id_int64_edge":         int64(-9223372036854775808),
		"id_double_max":         float64(1.7976931348623157e308),
		"id_double_tiny":        float64(5e-324),
		"id_double_negzero":     math.Copysign(0, -1),
		"id_string_empty":       "",
		"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"id_string_long":        strings.Repeat("x", 100000),
		"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_val_to_null":        int32(5),
		"id_val_to_null_string": "x",
		"id_val_to_null_double": float64(2.5),
		"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_null_stay":          nil,
		"id_empty_doc":          bson.M{},
		"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
		"id_decimal128":         mustDecimal128("123.456"),
		"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
		"id_array":              bson.A{int32(1), int32(2), int32(3)},
		"id_double_nan":         math.NaN(),
		"id_double_inf":         math.Inf(1),
		"excludedColumn":        101,
	}
	_, err := collection.InsertOne(ctx, doc)
	require.NoError(t, err, "Failed to insert document")
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredDoc := bson.M{
		"id":             999,
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2022, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(50.123),
		"excludedColumn": 200,
	}
	_, err = collection.InsertOne(ctx, filteredDoc)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// updateCDCDocument updates the document the CDC update case syncs, with updatedName in name_varchar.
func updateCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection, updatedName string) {
	t.Helper()
	filter := bson.M{"id": int32(1)}
	update := bson.M{
		"$set": bson.M{
			"id_bigint":             int64(987654321098765),
			"id_int":                int64(200),
			"id_timestamp":          time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC),
			"id_double":             float64(202.456),
			"id_bool":               false,
			"id_cursor":             nil,
			"created_timestamp":     primitive.Timestamp{T: uint32(1754905699), I: 1},
			"id_nil":                nil,
			"id_regex":              primitive.Regex{Pattern: "updated.*", Options: "i"},
			"id_nested":             nestedDoc,
			"id_minkey":             primitive.MinKey{},
			"id_maxkey":             primitive.MaxKey{},
			"name_varchar":          updatedName,
			"id_int32_edge":         int32(2147483647),
			"id_int64_edge":         int64(9223372036854775807),
			"id_double_max":         float64(-1.7976931348623157e308),
			"id_double_tiny":        float64(-5e-324),
			"id_double_negzero":     float64(0),
			"id_string_empty":       nil,
			"id_string_special":     "",
			"id_string_long":        "short",
			"id_date_edge":          time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC),
			"id_date_preepoch":      time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC),
			"id_val_to_null":        nil,
			"id_val_to_null_string": nil,
			"id_val_to_null_double": nil,
			"id_val_to_null_date":   nil,
			"id_null_stay":          nil,
			"id_empty_doc":          bson.M{"k": nil, "arr": bson.A{int32(1), int32(2)}},
			"id_nested_deep":        bson.M{},
			"id_decimal128":         mustDecimal128("-987.654"),
			"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_upd")},
			"id_array":              bson.A{int32(4), "five"},
			"id_double_nan":         math.Inf(-1),
			"id_double_inf":         math.NaN(),
			"excludedColumn":        102,
			"includedColumn":        int32(202),
		},
	}
	_, err := collection.UpdateOne(ctx, filter, update)
	require.NoError(t, err, "Failed to update document")
}

func insertTestData(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	for i := 1; i <= 5; i++ {
		doc := seedDocument()
		doc["id"] = i
		doc["id_cursor"] = i
		doc["name_varchar"] = varcharName

		_, err := collection.InsertOne(ctx, doc)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredDoc := bson.M{
		"id":             999,
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(500234.123),
		"excludedColumn": 200,
	}
	_, err := collection.InsertOne(ctx, filteredDoc)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

var ExpectedMongoData = map[string]interface{}{
	"id_bigint":             int64(123456789012345),
	"id_int":                int32(100),
	"id_timestamp":          arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"id_double":             float64(123.456),
	"id_bool":               true,
	"created_timestamp":     int32(1754905992),
	"id_regex":              `{"Pattern":"test.*","Options":"i"}`,
	"id_nested":             `{"nested_int":42,"nested_string":"nested_value","nested_timestamp":"2023-01-01T12:00:00Z"}`,
	"id_minkey":             `{}`,
	"id_maxkey":             `{}`,
	"name_varchar":          "varchar_val",
	"id_int32_edge":         int32(-2147483648),
	"id_int64_edge":         int64(-9223372036854775808),
	"id_double_max":         float64(1.7976931348623157e308),
	"id_double_tiny":        float64(5e-324),
	"id_double_negzero":     float64(0),
	"id_string_empty":       "",
	"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"id_string_long":        strings.Repeat("x", 100000),
	"id_date_edge":          arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_date_preepoch":      arrow.Timestamp(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_val_to_null":        int32(5),
	"id_val_to_null_string": "x",
	"id_val_to_null_double": float64(2.5),
	"id_val_to_null_date":   arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_null_stay":          nil,
	"id_empty_doc":          `{}`,
	"id_nested_deep":        `{"a":{"b":{"c":{"d":"deep"}}}}`,
	"id_decimal128":         "123.456",
	"id_binary":             "62696e6172795f76616c",
	"id_array":              "[1,2,3]",
	"id_double_nan":         nil,
	"id_double_inf":         nil,
}

// The second table's rows: the first table's with a different name_varchar.
var ExpectedMongoDataTable2 = testutils.Override(ExpectedMongoData,
	map[string]interface{}{"name_varchar": "varchar_val_two"})

var ExpectedUpdatedDataTable2 = testutils.Override(ExpectedUpdatedData,
	map[string]interface{}{"name_varchar": "updated varchar two"})

// MongoOperationsTable2 is the source operations the second table runs in place of the scenario's.
var MongoOperationsTable2 = map[string][]string{"add": {"add_two"}, "insert": {"insert_two"}, "update": {"update_table2"}}

var ExpectedUpdatedData = map[string]interface{}{
	"id_bigint":             int64(987654321098765),
	"id_int":                int64(200),
	"id_timestamp":          arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"id_double":             float64(202.456),
	"id_bool":               false,
	"created_timestamp":     int32(1754905699),
	"id_regex":              `{"Pattern":"updated.*","Options":"i"}`,
	"id_nested":             `{"nested_int":42,"nested_string":"nested_value","nested_timestamp":"2023-01-01T12:00:00Z"}`,
	"id_minkey":             `{}`,
	"id_maxkey":             `{}`,
	"name_varchar":          "updated varchar",
	"includedcolumn":        int32(202),
	"id_int32_edge":         int32(2147483647),
	"id_int64_edge":         int64(9223372036854775807),
	"id_double_max":         float64(-1.7976931348623157e308),
	"id_double_tiny":        float64(-5e-324),
	"id_double_negzero":     float64(0),
	"id_string_empty":       nil,
	"id_string_special":     "",
	"id_string_long":        "short",
	"id_date_edge":          arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro()),
	"id_date_preepoch":      arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro()),
	"id_val_to_null":        nil,
	"id_val_to_null_string": nil,
	"id_val_to_null_double": nil,
	"id_val_to_null_date":   nil,
	"id_null_stay":          nil,
	"id_empty_doc":          `{"arr":[1,2],"k":null}`,
	"id_nested_deep":        `{}`,
	"id_decimal128":         "-987.654",
	"id_binary":             "62696e6172795f757064",
	"id_array":              `[4,"five"]`,
	"id_double_nan":         nil,
	"id_double_inf":         nil,
}

var MongoToDestinationSchema = map[string]string{
	"id_bigint":             "bigint",
	"id_int":                "int",
	"id_timestamp":          "timestamp",
	"id_double":             "double",
	"id_bool":               "boolean",
	"created_timestamp":     "int",
	"id_nil":                "null",
	"id_regex":              "string",
	"id_nested":             "string",
	"id_minkey":             "string",
	"id_maxkey":             "string",
	"name_varchar":          "string",
	"id_int32_edge":         "int",
	"id_int64_edge":         "bigint",
	"id_double_max":         "double",
	"id_double_tiny":        "double",
	"id_double_negzero":     "double",
	"id_string_empty":       "string",
	"id_string_special":     "string",
	"id_string_long":        "string",
	"id_date_edge":          "timestamp",
	"id_date_preepoch":      "timestamp",
	"id_val_to_null":        "int",
	"id_val_to_null_string": "string",
	"id_val_to_null_double": "double",
	"id_val_to_null_date":   "timestamp",
	"id_null_stay":          "null",
	"id_empty_doc":          "string",
	"id_nested_deep":        "string",
	"id_decimal128":         "string",
	"id_binary":             "string",
	"id_array":              "string",
	"id_double_nan":         "null",
	"id_double_inf":         "null",
}

var UpdatedMongoToDestinationSchema = map[string]string{
	"id_bigint":             "bigint",
	"id_int":                "bigint",
	"id_timestamp":          "timestamp",
	"id_double":             "double",
	"id_bool":               "boolean",
	"created_timestamp":     "int",
	"id_nil":                "null",
	"id_regex":              "string",
	"id_nested":             "string",
	"id_minkey":             "string",
	"id_maxkey":             "string",
	"name_varchar":          "string",
	"includedcolumn":        "int",
	"id_int32_edge":         "int",
	"id_int64_edge":         "bigint",
	"id_double_max":         "double",
	"id_double_tiny":        "double",
	"id_double_negzero":     "double",
	"id_string_empty":       "string",
	"id_string_special":     "string",
	"id_string_long":        "string",
	"id_date_edge":          "timestamp",
	"id_date_preepoch":      "timestamp",
	"id_val_to_null":        "int",
	"id_val_to_null_string": "string",
	"id_val_to_null_double": "double",
	"id_val_to_null_date":   "timestamp",
	"id_null_stay":          "null",
	"id_empty_doc":          "string",
	"id_nested_deep":        "string",
	"id_decimal128":         "string",
	"id_binary":             "string",
	"id_array":              "string",
	"id_double_nan":         "null",
	"id_double_inf":         "null",
}

var ExpectedMongoDBDefaultCDCColumnsSchema = map[string]string{
	"_cdc_resume_token": "string",
	"_cdc_timestamp":    "timestamp",
}

// MongoTypeMapping returns a new map from the source types MongoToDestinationSchema declare to the
// type they land as in the destination. A declared type missing here fails the suite with "No
// mapping defined".
func MongoTypeMapping() map[string]string {
	return map[string]string{
		"bigint":    "bigint",
		"boolean":   "boolean",
		"double":    "double",
		"int":       "int",
		"null":      "string",
		"string":    "string",
		"timestamp": "timestamp",
	}
}

// MongoParquetTypeMapping is MongoTypeMapping for Parquet, which writes an always-null field as untyped bytes that Spark reads as binary.
// NOTE: this behavior was even before the binary column support was added in olake
func MongoParquetTypeMapping() map[string]string {
	mapping := MongoTypeMapping()
	mapping["null"] = "binary"
	return mapping
}

// MongoSettingsTable2 is the second table's own partition regex, filter and excluded column. It partitions on a string
// column; the first table partitions on an integer one. The filter and excluded column are the first table's, so
// the shared expected rows still hold.
var MongoSettingsTable2 = integration.TableSettings{
	IcebergPartitionRegex: "/{name_varchar,identity}",
	ParquetPartitionRegex: "/{name_varchar,null_name_varchar,}",
	ColumnToExclude:       "excludedColumn",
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

// mustDecimal128 parses a Decimal128 seed value.
func mustDecimal128(value string) primitive.Decimal128 {
	d, err := primitive.ParseDecimal128(value)
	if err != nil {
		panic(err)
	}
	return d
}

// TestMongodbClearAndResync runs a full refresh and a CDC sync, clears the destination and the state, runs a full
// refresh again, and a CDC sync again, counting the rows at every step. Each step adds one row: the standard insert,
// then the insert of the 2PC suite (a different row, so the source accepts both).
func TestMongodbClearAndResync(t *testing.T) {
	t.Parallel()
	mongodbSyncConfig(t).TestClearAndResync(t, "insert", "insert_2pc", 5, 1)
}

// Concurrent backfill seed: concurrentBackfillDocs documents with an integer _id (so OLake chunks the collection with
// $bucketAuto, which follows --backfill-chunk-size-mb), each padded with ~2*concurrentBackfillPadBytes of random text so the
// collection spans several chunks at a 1 MB chunk size. The documents come in three groups, one per range of _id, so the
// chunk readers meet these changes at the same time (BSON has no float32, so there is no float32 to float64 change):
//   - group one (the first chunk) sets the schema: int_value and int_other are int32.
//   - group two widens int_value to int64 and adds col_new.
//   - group three widens int_other to int64 and adds the same col_new.
const (
	concurrentBackfillDocs     = 24
	concurrentBackfillGroup    = concurrentBackfillDocs / 3
	concurrentBackfillPadBytes = 256 * 1024
	concurrentBackfillBigInt   = int64(5000000000)
)

// concurrentBackfillValues is what the document with the given _id holds: int_value, int_other (an int32 or an int64), and
// col_new, which is empty when the document has none.
func concurrentBackfillValues(id int) (intValue, intOther any, colNew string) {
	switch (id - 1) / concurrentBackfillGroup {
	case 0:
		return int32(id), int32(id * 10), "" //nolint:gosec // G115: id is at most concurrentBackfillDocs
	case 1:
		return concurrentBackfillBigInt + int64(id), int32(id * 10), fmt.Sprint("new ", id) //nolint:gosec // G115: see above
	default:
		return int32(id), concurrentBackfillBigInt + int64(id*10), fmt.Sprint("new ", id) //nolint:gosec // G115: see above
	}
}

func insertConcurrentBackfillData(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	docs := make([]any, 0, concurrentBackfillDocs)
	for id := 1; id <= concurrentBackfillDocs; id++ {
		raw := make([]byte, concurrentBackfillPadBytes)
		_, err := rand.Read(raw)
		require.NoError(t, err, "failed to generate the pad of document %d", id)
		intValue, intOther, colNew := concurrentBackfillValues(id)
		doc := bson.D{
			{Key: "_id", Value: int32(id)}, //nolint:gosec // G115: id is at most concurrentBackfillDocs
			{Key: "pad", Value: hex.EncodeToString(raw)},
			{Key: "int_value", Value: intValue},
			{Key: "int_other", Value: intOther},
		}
		if colNew != "" {
			doc = append(doc, bson.E{Key: "col_new", Value: colNew})
		}
		docs = append(docs, doc)
	}
	_, err := collection.InsertMany(ctx, docs)
	require.NoError(t, err, "failed to insert the concurrent backfill documents")
	// collStats.storageSize, which sizes the backfill chunks, lags the inserts until a checkpoint: flush so the
	// collection splits into more than one chunk
	require.NoError(t, collection.Database().Client().Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err(), "failed to flush the concurrent backfill documents")
}

// concurrentBackfillColumns is every non-null value each changing column must hold after the backfill.
func concurrentBackfillColumns() map[string][]any {
	columns := map[string][]any{"int_value": nil, "int_other": nil, "col_new": nil}
	for id := 1; id <= concurrentBackfillDocs; id++ {
		intValue, intOther, colNew := concurrentBackfillValues(id)
		columns["int_value"] = append(columns["int_value"], intValue)
		columns["int_other"] = append(columns["int_other"], intOther)
		if colNew != "" {
			columns["col_new"] = append(columns["col_new"], colNew)
		}
	}
	return columns
}
