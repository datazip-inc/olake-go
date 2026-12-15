package mongodb

import (
	"context"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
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

// ExecuteQuery runs operation on the source. A source-wide operation (the cases below) runs
// once; any other operation is a table operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQuery.
func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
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
	db := client.Database(config.String("database"))

	switch operation {
	case "drop-all":
		require.NoError(t, db.Drop(ctx), "Failed to drop database")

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

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQuery(ctx, t, conf, tableKey, operation)
		}
		return
	}
}

// ExecuteTableQuery runs a table operation on the one table keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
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

	case "clean":
		_, err := collection.DeleteMany(ctx, bson.M{})
		require.NoError(t, err, "Failed to clean collection")

	case "add":
		insertTestData(ctx, t, collection, "varchar_val")
		insertFilteredSeedDocument(ctx, t, collection)
		return

	case "add_unfiltered":
		// "add" without the document the filter drops, for a suite that syncs without a filter
		insertTestData(ctx, t, collection, "varchar_val")
		return

	case "add_mixed_id_mostly_objectid", "add_mixed_id_mostly_integer":
		mixedCase, _ := mixedIDCaseBySeedOp(operation)
		insertMixedIDData(ctx, t, collection, mixedCase.docs())
		return

	case "insert":
		insertCDCDocument(ctx, t, collection, "varchar_val")
		insertFilteredCDCDocument(ctx, t, collection)

	case "insert_unfiltered":
		// "insert" without the document the filter drops, for a suite that syncs without a filter
		insertCDCDocument(ctx, t, collection, "varchar_val")

	case "insert_2pc":
		// the documents are built from one base: this document has no excludedColumn field
		document := mongodbDocument(7, nil)
		delete(document, "excludedColumn")
		_, err2 := collection.InsertOne(ctx, document)
		require.NoError(t, err2, "Failed to insert document (insert_2pc)")

	case "post_recovery":
		// the 2PC suite's sync after recovery reads what is already in the source
		return

	case "update", "cdc_update":
		updateCDCDocument(ctx, t, collection, "updated varchar")

	case "delete":
		filter := bson.M{"id": 1}
		_, err := collection.DeleteOne(ctx, filter)
		require.NoError(t, err, "Failed to delete document")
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

// insertCDCDocument inserts the document the CDC insert case syncs, with varcharName in name_varchar.
func insertCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	_, err := collection.InsertOne(ctx, mongodbDocument(6, bson.M{"name_varchar": varcharName, "excludedColumn": 101}))
	require.NoError(t, err, "Failed to insert document")
}

// insertFilteredCDCDocument inserts the document of the CDC insert case that the filter drops, so it is not synced
// into the destination: the standard document with a timestamp before the filter's bound.
func insertFilteredCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	_, err := collection.InsertOne(ctx, mongodbDocument(999, bson.M{
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2022, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(50.123),
		"excludedColumn": 200,
	}))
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
		_, err := collection.InsertOne(ctx, mongodbDocument(i, bson.M{"name_varchar": varcharName}))
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
}

// insertFilteredSeedDocument inserts the seeded document the filter drops, so it is not synced into the destination:
// the standard document with a timestamp before the filter's bound and a double above it.
func insertFilteredSeedDocument(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	_, err := collection.InsertOne(ctx, mongodbDocument(999, bson.M{
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(500234.123),
		"excludedColumn": 200,
	}))
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// mongodbDocument is the standard document id: seedDocument with id and id_cursor set to id, and overrides on top.
// A document that differs from the standard one names only the fields it changes. id is the row key the expected
// rows name the document by (mongodbRowKey).
func mongodbDocument(id int, overrides bson.M) bson.M {
	document := seedDocument()
	document["id"] = id
	document["id_cursor"] = id
	maps.Copy(document, overrides)
	return document
}

// mongodbRowKey is the field the expected rows are keyed by: the id every seeded and inserted document is
// written with. It is not _id, which MongoDB generates at insert.
const mongodbRowKey = "id"

// setMongoExpectedRows sets the rows each step of the sync suites writes: the backfill writes the seed documents
// 1..5, "insert" adds document 6, and "update" rewrites document 1.
func setMongoExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mongodbRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedMongoData, testutils.Keys(1, 5)),
		"insert":     testutils.RowsOf(ExpectedMongoData, []any{6}),
		"update":     testutils.RowsOf(ExpectedUpdatedData, []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedData, []any{1}),
	}
}

// setMongo2PCExpectedRows sets the rows each step of the 2PC suite writes (tests/testutils/integration/2pc.go): the
// backfill writes the seed documents 1..5, "insert" adds document 6, and "insert_2pc" adds document 7, which the sync after
// recovery writes. The recovery sync itself writes no new document. The 2PC suite runs no update.
func setMongo2PCExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mongodbRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":           testutils.RowsOf(ExpectedMongoData, testutils.Keys(1, 5)),
		"insert":        testutils.RowsOf(ExpectedMongoData, []any{6}),
		"post_recovery": testutils.RowsOf(ExpectedMongoData, []any{7}),
	}
}

// ExpectedMongoData is the base row: what every seed document and inserted document holds.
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

// mustDecimal128 parses a Decimal128 seed value.
func mustDecimal128(value string) primitive.Decimal128 {
	d, err := primitive.ParseDecimal128(value)
	if err != nil {
		panic(err)
	}
	return d
}
