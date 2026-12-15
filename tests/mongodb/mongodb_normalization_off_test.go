package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MongoDB normalization off suite syncs one collection per case, all in one catalog, with normalization off
// through the common sync (TestCommonSync: full load, CDC and incremental, on both Iceberg writers and on Parquet).
// Off is what a MongoDB stream gets when its catalog sets nothing (drivers/abstract/abstract.go: on for the
// relational drivers only), and every other suite turns it on. Off, the writer keeps each document as JSON in one
// "data" column beside the olake columns, and Iceberg keeps the partition columns as columns too. Verify matches the
// rows by the id read from that JSON, requires that no other source field is a column, and checks the partitions as
// it does for any table.
//
// The suite has no filter, and with normalization off a filter_config is not applied anyway
// (types.ConfiguredStream.GetFilter). So it seeds with "add_unfiltered" and inserts with "insert_unfiltered": the
// standard documents without the one the other suites' filter drops, so the steps expect the standard rows.

// mongodbNormalizationOffCase is one table of the suite: its table key and its partition regexes.
type mongodbNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// mongodbNormalizationOffCases are the tables of the suite: one with a partition regex and one without.
var mongodbNormalizationOffCases = []mongodbNormalizationOffCase{
	{
		// Iceberg keeps _id as a column beside "data", because the partition spec names a column
		// (destination/iceberg/iceberg.go, Setup and FlattenAndCleanData). Parquet names the folder from the
		// document itself (destination/parquet/parquet.go, getPartitionedFilePath).
		key:                   "partitioned",
		icebergPartitionRegex: "/{_id,identity}",
		parquetPartitionRegex: "/{_id,null__id,}",
	},
	{
		// no partition column: the table holds the olake columns and "data" alone
		key: "unpartitioned",
	},
}

// mongodbNormalizationOffTables builds one complete table per case: the default table's settings with normalization
// off, no filter and the case's regexes, the destination types before and after the update, and the standard rows.
func mongodbNormalizationOffTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(mongodbNormalizationOffCases))
	for _, offCase := range mongodbNormalizationOffCases {
		off := false
		settings := mongodbStreamSettings()
		settings.Normalization = &off
		settings.FilterConfig = ""
		settings.IcebergPartitionRegex = offCase.icebergPartitionRegex
		settings.ParquetPartitionRegex = offCase.parquetPartitionRegex
		spec := &testutils.TableSpec{
			DestinationDataTypeSchema:        MongoToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedMongoToDestinationSchema,
			StreamSettings:                   settings,
		}
		setMongoExpectedRows(spec)
		tables[offCase.key] = spec
	}
	return tables
}

// mongodbNormalizationOffConfig is the MongoDB normalization off suite: one table per case, all in one catalog.
func mongodbNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, mongodbTestConfig(t), mongodbNormalizationOffTables())
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}

// TestMongodbNormalizationOffSync syncs the suite's tables, one with a partition regex and one without, in one run.
func TestMongodbNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := mongodbNormalizationOffConfig(t)
	cfg.TestCommonSync(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add_unfiltered", Iceberg: mongodbNormalizationOffCDCSteps(cfg), Parquet: mongodbNormalizationOffCDCSteps(cfg)},
		{Mode: "incremental", SeedOp: "add_unfiltered", Iceberg: mongodbNormalizationOffIncrementalSteps(cfg), Parquet: mongodbNormalizationOffIncrementalSteps(cfg)},
	})
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}

// mongodbNormalizationOffCDCSteps are the standard full load and CDC steps, with the source written by the
// unfiltered operations; they expect the standard rows.
func mongodbNormalizationOffCDCSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "CDC - update",
			Operation: "cdc_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("cdc_update"),
		},
		{
			Name:      "CDC - delete",
			Operation: "delete",
			UseState:  true,
			OpSymbol:  "d",
			Expected:  nil,
		},
	}
}

// mongodbNormalizationOffIncrementalSteps are the standard full load and incremental steps, with the source written
// by the unfiltered operations; they expect the standard rows.
func mongodbNormalizationOffIncrementalSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "Incremental - update",
			Operation: "update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("update"),
		},
	}
}
