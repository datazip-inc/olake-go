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

// mongodbDefaultTableKey is the key of the mongodb suite's default (first) table: its entry in
// cfg.Tables and the tableKey every ExecuteQuery call names. It is a table key, not the driver
// name; the harness requires the first table to be keyed by the driver's name, which is why the
// value matches it.
const mongodbDefaultTableKey = "mongodb"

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
func mongodbTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		mongodbDefaultTableKey: {StreamSettings: mongodbStreamSettings()},
	}
}

// mongodbBaseConfig is mongodbTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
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

// mongodbSyncConfig adds to mongodbBaseConfig what the sync suites verify: the rows before and after the
// update sync, and their destination types.
func mongodbSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mongodbBaseConfig(t, opts...)
	cfg.Tables[mongodbDefaultTableKey].ExpectedData = ExpectedMongoData
	cfg.Tables[mongodbDefaultTableKey].DestinationDataTypeSchema = MongoToDestinationSchema
	cfg.Tables[mongodbDefaultTableKey].ExpectedUpdatedData = ExpectedUpdatedData
	cfg.Tables[mongodbDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedMongoToDestinationSchema
	return cfg
}

func TestMongodbSync(t *testing.T) {
	t.Parallel()
	mongodbSyncConfig(t).TestSync(t)
}

func TestMongodb2PC(t *testing.T) {
	t.Parallel()
	cfg := mongodbBaseConfig(t)
	cfg.Tables[mongodbDefaultTableKey].ExpectedData = ExpectedMongoData
	cfg.Tables[mongodbDefaultTableKey].DestinationDataTypeSchema = MongoToDestinationSchema
	cfg.Test2PCIntegration(t)
}

func TestMongodbPerformance(t *testing.T) {
	cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "twitter_data", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	// the default table, so the config lists its tables like every other suite
	cfg.Tables = map[string]*testutils.TableSpec{mongodbDefaultTableKey: {}}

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
			cfg := mongodbTestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{mongodbDefaultTableKey: {StreamSettings: mongodbStreamSettings()}}
			return cfg
		},
		DestinationSchema: MongoToDestinationSchema,
		ColumnTypes:       seedColumnTypes(),
		CDCColumnsSchema:  ExpectedMongoDBDefaultCDCColumnsSchema,
	}
	testHandler.RunBackwardCompatibility(t)
}
