package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// mongodbTestConfig builds the config every mongodb suite shares: the source, the namespace and the stream settings.
func mongodbTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "olake_mongodb_test", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	cfg.CursorField = "id_cursor:id_int"
	cfg.IcebergPartitionRegex = "/{_id,identity}"
	cfg.ParquetPartitionRegex = "/{_id,null__id,}"
	cfg.ColumnToExclude = "excludedColumn"
	cfg.SkipSchemaEvolution = true
	cfg.FilterConfig = `{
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
		}`

	return cfg
}

// mongodbTables lists the tables of the mongodb catalog templates. The driver-named key is the first table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func mongodbTables() map[string]*integration.TableSpec {
	return map[string]*integration.TableSpec{
		"mongodb": {
			ExpectedData:              integration.Row(ExpectedMongoData),
			DestinationDataTypeSchema: MongoToDestinationSchema,
		},
		// A second table with the same schema; its stream is cloned from the first table's at run time. It inherits
		// the first table's expected rows and schemas, so only its settings are set here.
		"mongodb_two": {
			ExpectedData:        integration.Row(ExpectedMongoDataTable2),
			ExpectedUpdatedData: integration.Row(ExpectedUpdatedDataTable2),
			Operations:          MongoOperationsTable2,
			Settings:            &MongoSettingsTable2,
		},
	}
}

// mongodbBaseConfig is mongodbTestConfig with the integration suites' expected data.
func mongodbBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, mongodbTestConfig(t, opts...), mongodbTables())
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}

func TestMongodbDiscover(t *testing.T) {
	mongodbBaseConfig(t).TestDiscover(t)
}

// mongodbSyncConfig adds to mongodbBaseConfig what the sync suites verify after the update sync.
func mongodbSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mongodbBaseConfig(t, opts...)
	cfg.Tables[cfg.Driver].ExpectedUpdatedData = integration.Row(ExpectedUpdatedData)
	cfg.Tables[cfg.Driver].UpdatedDestinationDataTypeSchema = UpdatedMongoToDestinationSchema
	return cfg
}

func TestMongodbSync(t *testing.T) {
	t.Parallel()
	mongodbSyncConfig(t).TestSync(t)
}

func TestMongodb2PC(t *testing.T) {
	t.Parallel()
	mongodbBaseConfig(t).Test2PCIntegration(t)
}

func TestMongodbPerformance(t *testing.T) {
	cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "twitter_data", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")

	perf := &performance.TestHandler{
		TestConfig:      cfg,
		BackfillStreams: performance.GetBackfillStreamsFromCDC(performanceCDCStreams),
		CDCStreams:      performanceCDCStreams,
	}

	perf.TestPerformance(t)
}

// TestMongodbCompatibility pins the backward-compatibility contract for the driver owning the v5 gate
// (BSON DateTime decoded as UTC time.Time at any depth, constants/state_version.go). v0.6.1 is
// the newest release still on state version 4, so it is the one that exercises it.
func TestMongodbCompatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			return mongodbTestConfig(t, testutils.WithDriverVersion(version))
		},
		DestinationSchema: MongoToDestinationSchema,
		ColumnTypes:       seedColumnTypes(),
		CDCColumnsSchema:  ExpectedMongoDBDefaultCDCColumnsSchema,
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestMongodbPartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestMongodbPartitionSync(t *testing.T) {
	t.Parallel()
	cfg := mongodbSyncConfig(t)
	cfg.Tables[cfg.Driver].RowKey = mongodbRowKey
	cfg.TestPartitionTablesSync(t, integration.PartitionTables(MongoSettingsTable2, mongodbPartitionTables))
}

// TestMongodbConcurrentBackfill backfills a collection of integer-_id documents with --backfill-chunk-size-mb 1, so the
// collection splits into several chunks read by concurrent threads that all write the one destination table. The documents
// of the chunks differ in shape (see insertConcurrentBackfillData). See TestHandler.TestConcurrentBackfill.
func TestMongodbConcurrentBackfill(t *testing.T) {
	t.Parallel()
	cfg := mongodbBaseConfig(t, testutils.WithBackfillChunkSizeMB(1))
	// one collection; the filter and the excluded column of the shared config do not fit these documents
	for key := range cfg.Tables {
		if key != cfg.Driver {
			delete(cfg.Tables, key)
		}
	}
	spec := cfg.Tables[cfg.Driver]
	spec.Operations = map[string][]string{"add": {"seed_concurrent_backfill"}}
	spec.Settings = &integration.TableSettings{}
	cfg.TestConcurrentBackfill(t, concurrentBackfillDocs, concurrentBackfillColumns())
}
