package clickhouse

import (
	"testing"

	"context"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

func clickhouseTestConfig(
	t *testing.T,
	opts ...testutils.TestConfigOption,
) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(
		t,
		constants.ClickHouse,
		"olake_integration",
		ExecuteQuery,
		opts...,
	)

	require.NoError(t, err, "failed to build test config")

	cfg.CursorField = "updated_at"
	cfg.PartitionRegex = "/{id, identity}"
	cfg.ColumnToExclude = "excludedcolumn"

	return cfg
}

func TestClickHouseDiscover(t *testing.T) {
	handler := &integration.TestHandler{
		TestConfig: clickhouseTestConfig(t),
	}

	handler.TestDiscover(t)
}

func TestClickHouseSync(t *testing.T) {
	cfg := clickhouseTestConfig(t)
	cfg.SkipSchemaEvolution = true

	handler := &integration.TestHandler{
		TestConfig:                       cfg,
		ExpectedData:                     ExpectedClickHouseData,
		ExpectedUpdatedData:              ExpectedUpdatedClickHouseData,
		DestinationDataTypeSchema:        ClickHouseToDestinationSchema,
		UpdatedDestinationDataTypeSchema: ClickHouseToDestinationSchema,
		TypeMapping:                      ClickHouseTypeMapping,
	}

	err := handler.IcebergFullLoadAndIncremental(
		context.Background(),
		t,
		cfg.GetTableName(),
	)

	require.NoError(t, err, "ClickHouse Iceberg sync failed")
}
