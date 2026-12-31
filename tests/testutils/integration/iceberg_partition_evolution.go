package integration

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// PartitionEvolutionTable is the source table the append-only partition evolution suite drives. It
// has dv_part's columns but a name of its own, since the deletion-vector suite drops and recreates
// its tables in parallel on the same source database.
const PartitionEvolutionTable = "pe_append"

const (
	// partition_regex the table is created with, and the one a scenario changes it to
	peDayRegex    = "/{status,identity}"
	peBucketRegex = "/{status,identity}/{id,bucket[4]}"
	// table property holding the spec id OLake last applied (IcebergUtil.PARTITION_SPEC_ID_PROP)
	pePartitionSpecIDProp = "olake.partition-spec-id"
)

// one CDC-capable driver is enough: the suite exercises destination behavior, not the source
var icebergPartitionEvolutionTestDrivers = []constants.DriverType{constants.MySQL}

func hasIcebergPartitionEvolutionTest(driver string) bool {
	return slices.Contains(icebergPartitionEvolutionTestDrivers, constants.DriverType(driver))
}

// peCatalogDoc selects PartitionEvolutionTable as an append-only CDC stream partitioned by partitionRegex.
func peCatalogDoc(namespace, destinationDatabase, partitionRegex string) map[string]interface{} {
	entry := dvSelectedEntry(PartitionEvolutionTable, "", partitionRegex, destinationDatabase)
	entry["append_mode"] = true
	delete(entry, "update_type")
	return map[string]interface{}{
		"streams": []interface{}{dvStreamEntry(namespace, PartitionEvolutionTable, destinationDatabase)},
		"selected_streams": map[string]interface{}{
			namespace: []interface{}{entry},
		},
	}
}

// preparePartitionEvolutionSync creates and seeds the source table (ids 1-5) and writes a catalog
// partitioning it by partitionRegex. A scenario's first sync then runs without state.
func (th *TestHandler) preparePartitionEvolutionSync(ctx context.Context, t *testing.T, partitionRegex string) error {
	t.Helper()
	th.ExecuteQuery(ctx, t, th.TestConfig, "pe-create")
	th.ExecuteQuery(ctx, t, th.TestConfig, "pe-seed")
	if err := th.Catalog().Write(peCatalogDoc(th.Namespace, th.DestinationDB, partitionRegex)); err != nil {
		return fmt.Errorf("failed to write partition evolution catalog: %w", err)
	}
	return nil
}

func setPartitionRegex(config *testutils.TestConfig, namespace, partitionRegex string) error {
	return editSelectedStream(config, namespace, PartitionEvolutionTable, func(entry map[string]interface{}) {
		entry["partition_regex"] = partitionRegex
	})
}

func peFullTableName(th *TestHandler) string {
	return fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, th.DestinationDB, PartitionEvolutionTable)
}

// filesBySpecID counts the table's live data files per partition spec id.
func filesBySpecID(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string) map[string]int64 {
	t.Helper()
	refreshTable(ctx, t, spark, fullTableName)
	df, err := spark.Sql(ctx, fmt.Sprintf("SELECT spec_id, count(*) AS cnt FROM %s.files GROUP BY spec_id", fullTableName))
	require.NoError(t, err)
	rows, err := df.Collect(ctx)
	require.NoError(t, err)
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		cnt, ok := r.Value("cnt").(int64)
		require.True(t, ok, "cnt is not int64: %T", r.Value("cnt"))
		out[fmt.Sprintf("%v", r.Value("spec_id"))] = cnt
	}
	return out
}

func appliedSpecID(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string) string {
	t.Helper()
	refreshTable(ctx, t, spark, fullTableName)
	properties, err := testutils.IcebergTableProperties(ctx, spark, fullTableName)
	require.NoError(t, err, "failed to read table properties of %s", fullTableName)
	return properties[pePartitionSpecIDProp]
}

func rowCount(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string) int64 {
	t.Helper()
	refreshTable(ctx, t, spark, fullTableName)
	return countSpark(ctx, t, spark, fmt.Sprintf("SELECT count(*) AS cnt FROM %s", fullTableName))
}

// testExternalSpecChangeFailsSync repartitions the table through Spark, outside OLake: the next
// sync must fail without touching the spec, and pass once partition_regex matches the table.
func (th *TestHandler) testExternalSpecChangeFailsSync(ctx context.Context, t *testing.T, useArrow bool) error {
	defer testutils.DropIcebergTable(t, PartitionEvolutionTable, th.DestinationDB)
	if err := th.preparePartitionEvolutionSync(ctx, t, peDayRegex); err != nil {
		return err
	}
	th.dvSync(ctx, t, useArrow, false, "backfill")

	spark := getSparkSession(ctx, t)
	full := peFullTableName(th)
	_, err := spark.Sql(ctx, fmt.Sprintf("ALTER TABLE %s ADD PARTITION FIELD bucket(4, id)", full))
	require.NoError(t, err, "failed to repartition %s through Spark", full)

	th.ExecuteQuery(ctx, t, th.TestConfig, "pe-insert-id6-id7")
	destinationFile := testutils.Ternary(useArrow, icebergArrowDestinationFile, icebergDestinationFile).(string)
	err = testutils.RunSync(ctx, t, th.TestConfig, destinationFile, true)
	require.True(t, err != nil, "a sync after a spec change made outside OLake must fail")
	require.Contains(t, err.Error(), "changed outside OLake")
	require.Equal(t, "0", appliedSpecID(ctx, t, spark, full), "the failed sync must not record the external spec")
	require.Equal(t, int64(5), rowCount(ctx, t, spark, full), "the failed sync must not write rows")

	// the user takes over the external partitioning in the job config
	if err := setPartitionRegex(th.TestConfig, th.Namespace, peBucketRegex); err != nil {
		return err
	}
	th.dvSync(ctx, t, useArrow, true, "sync after aligning partition_regex")
	require.Equal(t, int64(7), rowCount(ctx, t, spark, full), "rows held back by the failed sync arrive")
	require.Equal(t, "1", appliedSpecID(ctx, t, spark, full), "the external spec is adopted")
	return nil
}

// testPartitionEvolutionAcrossSyncs runs from TestSync on every table of the driver's suite: it full-loads each
// table as an append-only stream, adds a partition field to its partition_regex, and full-loads it again. The
// second load must append to the same table, write its files under the evolved spec and leave the first load's
// files under the old one, which proves the partition values each driver's column types produce fit both specs.
func (th *TestHandler) testPartitionEvolutionAcrossSyncs(ctx context.Context, t *testing.T) error {
	th.resetTable(ctx, t, "iceberg")
	defer testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
	// not full_refresh: a sync drops a full_refresh stream's table before loading it, so its spec
	// never evolves. A cdc or incremental stream run without state full-loads into the same table.
	syncMode := testutils.Ternary(slices.Contains(constants.SkipCDCDrivers, constants.DriverType(th.Driver)), "incremental", "cdc").(string)
	if err := th.updateStreamsConfig(syncMode); err != nil {
		return fmt.Errorf("failed to set sync_mode %s: %w", syncMode, err)
	}
	specs := th.TableSpecs()
	for _, spec := range specs {
		if err := editSelectedStream(th.TestConfig, th.Namespace, th.TableName(spec.TableKey), func(entry map[string]interface{}) {
			entry["append_mode"] = true
		}); err != nil {
			return fmt.Errorf("failed to make stream %s append-only: %w", spec.TableKey, err)
		}
	}

	destinationFile := th.destinationFile("iceberg")
	if err := testutils.RunSync(ctx, t, th.TestConfig, destinationFile, false); err != nil {
		return fmt.Errorf("first full load failed: %w", err)
	}
	spark := getSparkSession(ctx, t)
	loaded := make(map[string]int64, len(specs))
	for _, spec := range specs {
		full := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, th.DestinationDB, th.TableName(spec.TableKey))
		loaded[spec.TableKey] = rowCount(ctx, t, spark, full)
		require.Greaterf(t, loaded[spec.TableKey], int64(0), "first full load wrote no rows to %s", full)
		require.Equalf(t, "0", appliedSpecID(ctx, t, spark, full), "a table OLake creates records its spec id: %s", full)

		// _olake_id exists on every driver's table, so the added field works whatever the table's regex is
		evolved := spec.IcebergPartitionRegex + "/{_olake_id,bucket[4]}"
		if err := editSelectedStream(th.TestConfig, th.Namespace, th.TableName(spec.TableKey), func(entry map[string]interface{}) {
			entry["partition_regex"] = evolved
		}); err != nil {
			return fmt.Errorf("failed to change partition_regex of %s: %w", spec.TableKey, err)
		}
	}
	// without state each stream full-loads again, appending every row a second time
	if err := testutils.RunSync(ctx, t, th.TestConfig, destinationFile, false); err != nil {
		return fmt.Errorf("full load after the partition_regex change failed: %w", err)
	}

	for _, spec := range specs {
		full := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, th.DestinationDB, th.TableName(spec.TableKey))
		require.Equalf(t, 2*loaded[spec.TableKey], rowCount(ctx, t, spark, full), "the second load must append to the same table: %s", full)
		files := filesBySpecID(ctx, t, spark, full)
		require.Greaterf(t, files["0"], int64(0), "files of the first load keep spec 0 in %s: %v", full, files)
		require.Greaterf(t, files["1"], int64(0), "files of the second load use spec 1 in %s: %v", full, files)
		require.Equalf(t, "1", appliedSpecID(ctx, t, spark, full), "the evolved spec id is recorded: %s", full)
	}
	return nil
}

// TestIcebergPartitionEvolution runs the external spec change scenario. Evolving through
// partition_regex is covered for every driver by testPartitionEvolutionAcrossSyncs in TestSync;
// this scenario needs a Spark ALTER between syncs and checks only the Java server, so one driver
// and the arrow writer are enough: the check sits in GET_OR_CREATE_TABLE, before either writer is chosen.
func (th *TestHandler) TestIcebergPartitionEvolution(t *testing.T) {
	ctx := t.Context()
	if !hasIcebergPartitionEvolutionTest(th.Driver) {
		t.Skip("partition evolution suite is gated to specific drivers")
	}
	require.NoError(t, th.IsolateDestinationDB(), "failed to give the partition evolution suite its own destination namespace")
	defer th.ExecuteQuery(ctx, t, th.TestConfig, "pe-drop")

	t.Run("Arrow/spec changed outside OLake fails the sync", func(t *testing.T) {
		require.NoError(t, th.testExternalSpecChangeFailsSync(ctx, t, true))
	})
}
