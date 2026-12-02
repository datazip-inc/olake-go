package kafka

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

type kafkaFormat struct {
	name string
	// newTestHandler runs inside the subtest, not beside it: every name a suite owns is derived from
	// t.Name(), so both formats built against the parent would answer to the same one.
	newTestHandler func(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler
	// destinationSchema is the format's destination column types, which the compatibility suite
	// resolves its type-keyed rules against.
	destinationSchema map[string]string
}

var kafkaFormats = []kafkaFormat{
	{name: "JSON-Format", newTestHandler: kafkaJSONBaseConfig, destinationSchema: KafkaToDestinationJSONSchema},
	{name: "AVRO-Format", newTestHandler: kafkaAvroBaseConfig, destinationSchema: KafkaToDestinationAvroSchema},
}

// kafkaJSONTestConfig builds the config every kafka JSON suite shares: the source, the namespace and the stream settings.
func kafkaJSONTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Kafka, "topics", ExecuteQueryJSON,
		append([]testutils.TestConfigOption{testutils.WithDataFormat("json")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	cfg.PartitionRegex = "/{int_value,identity}"
	cfg.ColumnToExclude = "col_excluded"
	cfg.SkipSchemaEvolution = true
	cfg.FilterConfig = `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "string_value",
					"operator": "!=",
					"value": ""
				},
				{
					"column": "float_value",
					"operator": "<",
					"value": 100.00
				}
			]
		}`

	return cfg
}

// kafkaJSONTables lists the tables of the Kafka JSON catalog templates. The driver-named key is the first table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func kafkaJSONTables() map[string]*integration.TableSpec {
	return map[string]*integration.TableSpec{
		"kafka": {
			ExpectedData:                     integration.Row(ExpectedKafkaJSONData),
			ExpectedUpdatedData:              integration.Row(ExpectedKafkaUpdatedJSONData),
			DestinationDataTypeSchema:        KafkaToDestinationJSONSchema,
			UpdatedDestinationDataTypeSchema: UpdatedKafkaToDestinationJSONSchema,
		},
		// The second topic has the first one's schema (its stream is cloned from the first table's at run
		// time) and differs in three ways: its rows carry another string_value, its add and update run their own
		// source operations, and it is partitioned and filtered on its own settings.
		"kafka_two": {
			ExpectedData:                     integration.Row(ExpectedKafkaJSONDataTable2),
			ExpectedUpdatedData:              integration.Row(ExpectedKafkaUpdatedJSONDataTable2),
			DestinationDataTypeSchema:        KafkaToDestinationJSONSchema,
			UpdatedDestinationDataTypeSchema: UpdatedKafkaToDestinationJSONSchema,
			Operations:                       KafkaJSONOperationsTable2,
			Settings:                         &KafkaJSONSettingsTable2,
		},
	}
}

// kafkaJSONBaseConfig is kafkaJSONTestConfig with the integration suites' expected data.
func kafkaJSONBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, kafkaJSONTestConfig(t, opts...), kafkaJSONTables())
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

// kafkaAvroTestConfig builds the config every kafka Avro suite shares: the source, the namespace and the stream settings.
func kafkaAvroTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Kafka, "topics", ExecuteQueryAvro,
		append([]testutils.TestConfigOption{testutils.WithDataFormat("avro")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	cfg.PartitionRegex = "/{int64_value,identity}"
	cfg.ColumnToExclude = "col_excluded"
	cfg.SkipSchemaEvolution = true
	cfg.FilterConfig = `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "string_value",
					"operator": "!=",
					"value": ""
				},
				{
					"column": "float64_value",
					"operator": "<",
					"value": 100.00
				}
			]
		}`

	return cfg
}

// kafkaAvroTables lists the tables of the Kafka Avro catalog templates. The driver-named key is the first table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func kafkaAvroTables() map[string]*integration.TableSpec {
	return map[string]*integration.TableSpec{
		"kafka": {
			ExpectedData:                     integration.Row(ExpectedKafkaAvroData),
			ExpectedUpdatedData:              integration.Row(ExpectedKafkaUpdatedAvroData),
			DestinationDataTypeSchema:        KafkaToDestinationAvroSchema,
			UpdatedDestinationDataTypeSchema: UpdatedKafkaToDestinationAvroSchema,
		},
		// The second topic has the first one's schema (its stream is cloned from the first table's at run
		// time) and differs in three ways: its rows carry another string_value, its add and update run their own
		// source operations, and it is partitioned and filtered on its own settings.
		"kafka_two": {
			ExpectedData:                     integration.Row(ExpectedKafkaAvroDataTable2),
			ExpectedUpdatedData:              integration.Row(ExpectedKafkaUpdatedAvroDataTable2),
			DestinationDataTypeSchema:        KafkaToDestinationAvroSchema,
			UpdatedDestinationDataTypeSchema: UpdatedKafkaToDestinationAvroSchema,
			Operations:                       KafkaAvroOperationsTable2,
			Settings:                         &KafkaAvroSettingsTable2,
		},
	}
}

// kafkaAvroBaseConfig is kafkaAvroTestConfig with the integration suites' expected data.
func kafkaAvroBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, kafkaAvroTestConfig(t, opts...), kafkaAvroTables())
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

func TestKafkaDiscover(t *testing.T) {
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			format.newTestHandler(t).TestDiscover(t)
		})
	}
}

func TestKafkaSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			format.newTestHandler(t).TestSync(t)
		})
	}
}

func TestKafka2PC(t *testing.T) {
	t.Parallel()
	kafkaJSONBaseConfig(t).Test2PCIntegration(t)
}

func TestKafkaRebalance(t *testing.T) {
	t.Parallel()
	testRebalance(t, kafkaJSONBaseConfig(t))
}

// TestKafkaCompatibility runs every source format. Each format owns its broker, its testdata
// directory and its topic name, so the two formats' runs share one destination namespace without colliding.
func TestKafkaCompatibility(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			testHandler := &compatibility.TestHandler{
				NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
					return format.newTestHandler(t, testutils.WithDriverVersion(version)).TestConfig
				},
				DestinationSchema: format.destinationSchema,
				CDCColumnsSchema:  ExpectedKafkaDefaultCDCColumnsSchema,
			}
			testHandler.RunBackwardCompatibility(t)
		})
	}
}

func TestKafkaUpsert(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name          string
		json          bool
		dedup         []string
		add           string
		update        string
		skipTombstone bool
	}{
		{"kafka_key_json", true, []string{"_kafka_key"}, "", "", false},
		{"kafka_key_avro", false, []string{"_kafka_key"}, "", "", false},
		{"record_key_field", true, []string{"key"}, "", "", true},
		{"single_body_column", true, []string{"customer_id"}, "upsert_column_add", "upsert_column_update", true},
		{"composite_body_columns", true, []string{"customer_id", "order_id"}, "upsert_column_add", "upsert_column_update", true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			newTestHandler := kafkaAvroBaseConfig
			if tc.json {
				newTestHandler = kafkaJSONBaseConfig
			}
			cfg := newTestHandler(t)
			// The upsert operations write the same messages to every topic and carry no per-table
			// values, so upsert runs on the first table only; the Sync tests cover several tables.
			cfg.Tables = map[string]*integration.TableSpec{cfg.Driver: cfg.Tables[cfg.Driver]}
			cfg.DedupKeys = tc.dedup
			cfg.UpsertAddOp = tc.add
			cfg.UpsertUpdateOp = tc.update
			cfg.SkipTombstone = tc.skipTombstone
			cfg.TestSync(t)
		})
	}

	icebergTestCases := []struct {
		name       string
		seed       string
		dedup      []string
		expectFail bool
		wantErr    string
		syncs      []integration.Upsert
	}{
		{
			name:  "update_dropped_by_filter",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: integration.Row(ExpectedKafkaJSONData),
				},
				{
					Name:      "update-out-of-filter",
					Operation: "upsert_update_out_of_filter",
					UseState:  true,
					OpSymbol:  "c",
					Expected:  integration.Row(ExpectedKafkaJSONData),
				},
			},
		},
		{
			name:  "update_changes_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: integration.Row(ExpectedKafkaJSONData),
				},
				{
					Name:      "update-repartition",
					Operation: "upsert_update_repartition",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  integration.Row(ExpectedKafkaRepartitionJSONData),
				},
			},
		},
		{
			name:  "same_key_same_partition",
			seed:  "upsert_same_key_batch",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "u",
					Expected: integration.Row(ExpectedKafkaUpdatedJSONData),
				},
			},
		},
		{
			name:  "same_key_cross_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: integration.Row(ExpectedKafkaJSONData),
				},
				{
					Name:      "update-other-partition",
					Operation: "upsert_update_partition_1",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  integration.Row(ExpectedKafkaUpdatedJSONData),
				},
			},
		},
		{
			name:       "dedup_field_absent",
			seed:       "upsert_add",
			dedup:      []string{"customer_id"},
			expectFail: true,
			wantErr:    "encountered null values for the dedup keys",
		},
		{
			name:  "dedup_value_empty",
			seed:  "upsert_empty",
			dedup: []string{"customer_id"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: integration.Row(ExpectedKafkaJSONData),
				},
			},
		},
		{
			name:       "dedup_value_null",
			seed:       "upsert_null",
			dedup:      []string{"customer_id"},
			expectFail: true,
			wantErr:    "encountered null values for the dedup keys",
		},
	}
	for _, tc := range icebergTestCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaJSONBaseConfig(t)
			cfg.DedupKeys = tc.dedup
			if tc.expectFail {
				cfg.RunUpsertIcebergExpectFail(t, tc.seed, tc.wantErr)
				return
			}
			cfg.RunUpsertIceberg(t, tc.seed, tc.syncs)
		})
	}
}

// TestKafkaPartitionSync runs the common sync over the first topic and every partition topic, once per message
// format. The filter and excluded column are the first topic's.
func TestKafkaPartitionSync(t *testing.T) {
	t.Parallel()
	t.Run("JSON-Format", func(t *testing.T) {
		t.Parallel()
		cfg := kafkaJSONBaseConfig(t)
		cfg.Tables[cfg.Driver].RowKey = kafkaRowKeyColumn
		cfg.TestPartitionTablesSync(t, integration.PartitionTables(KafkaJSONSettingsTable2, kafkaJSONPartitionCases, integration.PartitionIDKey(kafkaRowKey), integration.PartitionSeedOnly()))
	})
	t.Run("AVRO-Format", func(t *testing.T) {
		t.Parallel()
		cfg := kafkaAvroBaseConfig(t)
		cfg.Tables[cfg.Driver].RowKey = kafkaRowKeyColumn
		cfg.TestPartitionTablesSync(t, integration.PartitionTables(KafkaAvroSettingsTable2, kafkaAvroPartitionCases, integration.PartitionIDKey(kafkaRowKey), integration.PartitionSeedOnly()))
	})
}
