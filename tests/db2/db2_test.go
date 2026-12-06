package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// db2TestConfig builds the config every db2 suite shares: the source, the namespace and the stream settings.
func db2TestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.DB2, "DB2INST1", ExecuteQuery,
		append([]testutils.TestConfigOption{testutils.WithImagePlatform("linux/amd64")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	cfg.CursorField = "COL_CURSOR:COL_TIMESTAMP"
	cfg.IcebergPartitionRegex = "/{id, identity}"
	cfg.ParquetPartitionRegex = "/{id,null_id,}"
	cfg.ColumnToExclude = "EXCLUDEDCOLUMN"
	cfg.FilterConfig = `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "COL_DOUBLE",
                            "operator": "<",
                            "value": 239834.89
                        },
                        {
                            "column": "COL_TIMESTAMP",
                            "operator": ">=",
                            "value": "2022-07-01T15:30:00.000+00:00"
                        }
                    ]
                }`

	return cfg
}

// db2Tables lists the tables of the db2 catalog templates. The driver-named key is the first table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func db2Tables() map[string]*integration.TableSpec {
	return map[string]*integration.TableSpec{
		"db2": {
			ExpectedData:              integration.Row(ExpectedDB2Data),
			DestinationDataTypeSchema: DB2ToDestinationSchema,
		},
		// A second table with the same schema; its stream is cloned from the first table's at run time. It inherits
		// the first table's expected rows and schemas, so only its settings are set here.
		"db2_two": {
			ExpectedData:        integration.Row(ExpectedDB2DataTable2),
			ExpectedUpdatedData: integration.Row(ExpectedUpdatedDB2DataTable2),
			Operations:          DB2OperationsTable2,
			Settings:            &DB2SettingsTable2,
		},
	}
}

// db2BaseConfig is db2TestConfig with the integration suites' expected data.
func db2BaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, db2TestConfig(t, opts...), db2Tables())
	cfg.TypeMapping = DB2TypeMapping
	return cfg
}

func TestDB2Discover(t *testing.T) {
	db2BaseConfig(t).TestDiscover(t)
}

// db2SyncConfig adds to db2BaseConfig what the sync suites verify after the update sync.
func db2SyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := db2BaseConfig(t, opts...)
	cfg.Tables[cfg.Driver].ExpectedUpdatedData = integration.Row(ExpectedUpdatedDB2Data)
	cfg.Tables[cfg.Driver].UpdatedDestinationDataTypeSchema = UpdatedDB2ToDestinationSchema
	return cfg
}

func TestDB2Sync(t *testing.T) {
	t.Parallel()
	db2SyncConfig(t).TestSync(t)
}

// TestDB2DecimalSync partitions and filters on a DECIMAL(18,4) column. The filter cases use the decimal
// cursor so incremental reads the filtered insert row too; the 18 digit filter value is a string.
func TestDB2DecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
	}{
		{
			name: "partition",
			configure: func(cfg *integration.TestHandler) {
				cfg.IcebergPartitionRegex = "/{col_decimal, identity}"
				cfg.ParquetPartitionRegex = "/{col_decimal,null_col_decimal,}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; each bound sits a
			// ten-thousandth from a kept value
			name: "filter_inclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.CursorField = "COL_CURSOR_DECIMAL:COL_TIMESTAMP"
				cfg.FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "COL_DECIMAL",
                            "operator": "<",
                            "value": 50.1231
                        },
                        {
                            "column": "COL_DECIMAL",
                            "operator": ">",
                            "value": 543.2099
                        }
                    ]
                }`
				cfg.Tables[cfg.Driver].ExpectedData = integration.Row(ExpectedFilteredDB2Data)
			},
		},
		{
			// drops the filtered rows; the 18 digit updated row drops out too if its filter value rounds
			// through a double
			name: "filter_exclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.CursorField = "COL_CURSOR_DECIMAL:COL_TIMESTAMP"
				cfg.FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "COL_DECIMAL",
                            "operator": "=",
                            "value": "123.4500"
                        },
                        {
                            "column": "COL_DECIMAL",
                            "operator": "=",
                            "value": "12345678901234.5678"
                        }
                    ]
                }`
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := db2SyncConfig(t)
			tc.configure(cfg)
			cfg.TestCommonSync(t)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, cfg.Driver, "drop")
			}
		})
	}
}

func TestDB22PC(t *testing.T) {
	t.Parallel()
	db2BaseConfig(t).Test2PCIntegration(t)
}

// TestDB2Compatibility pins the backward-compatibility contract: the same scenarios run on a released
// baseline image and on this build after the initial load, and the destinations must match.
// See tests/testutils/compatibility.go.
func TestDB2Compatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			return db2TestConfig(t, testutils.WithDriverVersion(version))
		},
		DestinationSchema: DB2ToDestinationSchema,
		ColumnTypes:       seedColumnTypes(),
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestDB2PartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestDB2PartitionSync(t *testing.T) {
	t.Parallel()
	cfg := db2SyncConfig(t)
	cfg.Tables[cfg.Driver].RowKey = db2RowKey
	cfg.TestPartitionTablesSync(t, integration.PartitionTables(DB2SettingsTable2, db2PartitionTables))
}
