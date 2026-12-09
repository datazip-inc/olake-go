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
	cfg.SkipSchemaEvolution = true

	return cfg
}

// mongodbStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func mongodbStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:     "id_cursor:id_int",
		PartitionRegex:  "/{_id,identity}",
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
}

// mongodbTables lists the tables of the mongodb catalog templates. The driver-named key is the first table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func mongodbTables() map[string]*integration.TableSpec {
	return map[string]*integration.TableSpec{
		"mongodb": {
			Settings:                  mongodbStreamSettings(),
			ExpectedData:              integration.Row(ExpectedMongoData),
			DestinationDataTypeSchema: MongoToDestinationSchema,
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
		Settings: mongodbStreamSettings(),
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
	cfg.Tables["mongodb"].RowKey = mongodbRowKey
	cfg.TestTablesSync(t, integration.PartitionTables(cfg.Tables["mongodb"], mongodbStreamSettings(), mongodbPartitionTables))
}
