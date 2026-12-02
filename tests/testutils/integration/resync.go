package integration

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// resyncWriters are the two Iceberg writers these scenarios run against.
var resyncWriters = []struct {
	name     string
	useArrow bool
}{{"Legacy", false}, {"Arrow", true}}

// runResyncScenario runs scenario once per Iceberg writer, on a freshly seeded source, then drops the source table.
func (th *TestHandler) runResyncScenario(t *testing.T, scenario func(ctx context.Context, t *testing.T, fullTableName string)) {
	ctx := t.Context()
	for _, writer := range resyncWriters {
		t.Run(writer.name, func(t *testing.T) {
			require.NoError(t, th.IcebergWriter(ctx, t, th.TableName(th.Driver), writer.useArrow, func(ctx context.Context, t *testing.T, testTable string) error {
				th.resetTable(ctx, t)
				th.useSuiteCursor(t)
				defer th.dropIcebergTables(t)
				scenario(ctx, t, fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, th.TestConfig.DestinationDB, testTable))
				return nil
			}))
		})
	}
	if !testutils.KeepTestData() {
		th.ExecuteQuery(ctx, t, th.TestConfig, th.Driver, "drop")
	}
}

// useSuiteCursor sets the suite's cursor field on every incremental stream of the catalog, the way the incremental
// sync scenarios do. The catalog templates carry the cursor the driver discovers (the Discover tests compare against it),
// which may be a column that does not move between syncs: a sync after the clear would then read no new row.
func (th *TestHandler) useSuiteCursor(t *testing.T) {
	t.Helper()
	cursor := th.TestConfig.CursorField
	if cursor == "" {
		return
	}
	edit := func(entry map[string]interface{}) {
		if entry["sync_mode"] == "incremental" {
			entry["cursor_field"] = cursor
		}
	}
	for _, spec := range th.tables() {
		name := th.TestConfig.TableName(spec.Key)
		var err error
		if th.TestConfig.StreamsV1 {
			err = editStream(th.TestConfig, th.TestConfig.Namespace, name, edit)
		} else {
			err = editSelectedStream(th.TestConfig, th.TestConfig.Namespace, name, edit)
		}
		require.NoError(t, err, "failed to set the cursor field of %s", name)
	}
}

// sync runs one iceberg sync and fails the test when it fails.
func (th *TestHandler) sync(ctx context.Context, t *testing.T, step string, useState bool) {
	t.Helper()
	require.NoError(t, th.runIcebergSync(ctx, t, step, useState))
}

// ConcurrentEvolutionStep is one source change of TestConcurrentSchemaEvolution: the source operation to run, the rows it
// adds to the destination, and, per column, every non-null value the column must hold after the sync that follows it.
type ConcurrentEvolutionStep struct {
	Operation    string
	NewRows      int64
	ColumnValues map[string][]any
}

// TestConcurrentSchemaEvolution tests schema evolution under concurrent writers: the source is read by several threads
// (a Kafka partition each), and each thread writes to the one destination table. It runs a full refresh, which samples the
// schema, and then each step in turn: the step's source operation, which puts new data in some partitions, then a sync, in
// which the threads of those partitions evolve the destination schema. A step that changes only one partition evolves it from
// one writer; a step that changes several evolves it from several writers at once. Every sync must succeed, and afterwards the
// destination must hold the rows so far without duplicates, and each column of the step must hold exactly the values the step
// lists (numbers compare as numbers, so a column widened from an integer to a float still matches), so no row lost or changed a
// value in a schema change. The destination type of each such column is logged after every step.
func (th *TestHandler) TestConcurrentSchemaEvolution(t *testing.T, steps ...ConcurrentEvolutionStep) {
	th.runResyncScenario(t, func(ctx context.Context, t *testing.T, table string) {
		spark := getSparkSession(ctx, t)
		th.sync(ctx, t, "full refresh", false)
		total := rowCount(ctx, t, spark, table)
		t.Logf("rows after the full refresh: %d", total)
		require.Greaterf(t, total, int64(0), "the full refresh wrote no row")

		for _, step := range steps {
			th.runOnTables(ctx, t, step.Operation)
			th.sync(ctx, t, "sync after "+step.Operation, true)

			total += step.NewRows
			require.Equal(t, total, rowCount(ctx, t, spark, table), "rows after %s", step.Operation)
			for column, want := range step.ColumnValues {
				got := columnValues(ctx, t, spark, table, column)
				t.Logf("after %s: column %s holds %d values, type %s", step.Operation, column, len(got), columnType(ctx, t, spark, table, column))
				require.Equal(t, normalizedValues(want), got, "values in column %q after %s", column, step.Operation)
			}
			require.Equal(t, total, countSpark(ctx, t, spark, "SELECT count(DISTINCT _olake_id) as cnt FROM "+table), "duplicate rows by _olake_id after %s", step.Operation)
		}
	})
}

// columnValues is every non-null value of a column of the destination table, normalized and sorted (see normalizedValues).
// A column the destination lacks fails the query.
func columnValues(ctx context.Context, t *testing.T, spark sql.SparkSession, table, column string) []string {
	t.Helper()
	df, err := spark.Sql(ctx, fmt.Sprintf("SELECT `%s` FROM %s WHERE `%s` IS NOT NULL", column, table, column))
	require.NoError(t, err, "failed to read column %q", column)
	rows, err := df.Collect(ctx)
	require.NoError(t, err, "failed to collect column %q", column)
	values := make([]any, len(rows))
	for i, row := range rows {
		values[i] = row.Value(column)
	}
	return normalizedValues(values)
}

// normalizedValues turns values into sorted strings, with every number as a float64, so a column widened from an integer to a
// float compares equal to the integers it held.
func normalizedValues(values []any) []string {
	out := make([]string, len(values))
	for i, value := range values {
		switch reflect.ValueOf(value).Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			out[i] = strconv.FormatFloat(float64(reflect.ValueOf(value).Int()), 'g', -1, 64)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			out[i] = strconv.FormatFloat(float64(reflect.ValueOf(value).Uint()), 'g', -1, 64)
		case reflect.Float32, reflect.Float64:
			out[i] = strconv.FormatFloat(reflect.ValueOf(value).Float(), 'g', -1, 64)
		default:
			out[i] = fmt.Sprint(value)
		}
	}
	slices.Sort(out)
	return out
}

// TestClearAndResync runs a full refresh, a CDC (or incremental) sync after firstOperation writes rowsPerStep rows, the
// clear-destination command, a full refresh again, and a CDC sync after secondOperation writes rowsPerStep more rows,
// counting the rows at every step. The counts are seedRows, then seedRows+rowsPerStep, then zero after the clear, then
// seedRows+rowsPerStep again (the full refresh brings back every row the source holds), then rowsPerStep more. The two
// operations differ when the source rejects the same row twice (a repeated primary key).
//
// rowsAfterClearRefresh, when given, replaces the expected count after the full refresh that follows the clear; the last CDC
// sync then expects that count plus rowsPerStep. Kafka passes 0 (see TestKafkaClearAndResync).
func (th *TestHandler) TestClearAndResync(t *testing.T, firstOperation, secondOperation string, seedRows, rowsPerStep int64, rowsAfterClearRefresh ...int64) {
	th.runResyncScenario(t, func(ctx context.Context, t *testing.T, table string) {
		spark := getSparkSession(ctx, t)
		step := func(name string, want int64) {
			got := rowCount(ctx, t, spark, table)
			t.Logf("rows after %s: %d", name, got)
			require.Equal(t, want, got, "rows after %s", name)
		}

		afterClearRefresh, afterLastCDC := seedRows+rowsPerStep, seedRows+2*rowsPerStep
		if len(rowsAfterClearRefresh) > 0 {
			afterClearRefresh = rowsAfterClearRefresh[0]
			afterLastCDC = afterClearRefresh + rowsPerStep
		}

		th.sync(ctx, t, "full refresh", false)
		step("the full refresh", seedRows)
		th.runOnTables(ctx, t, firstOperation)
		th.sync(ctx, t, "CDC sync", true)
		step("the CDC sync", seedRows+rowsPerStep)

		require.NoError(t, testutils.RunClear(ctx, t, th.TestConfig, th.destinationFile("iceberg")))
		step("the clear", 0)
		th.sync(ctx, t, "full refresh after the clear", true)
		step("the full refresh after the clear", afterClearRefresh)
		th.runOnTables(ctx, t, secondOperation)
		th.sync(ctx, t, "CDC sync after the resync", true)
		step("the last CDC sync", afterLastCDC)
	})
}

// runOnTables runs a source operation on every table the handler drives.
func (th *TestHandler) runOnTables(ctx context.Context, t *testing.T, operation string) {
	t.Helper()
	for _, spec := range th.tables() {
		th.runSourceOperation(ctx, t, spec, operation)
	}
}

// rowCount is the number of rows of the destination table, zero when the table does not exist (a cleared destination).
func rowCount(ctx context.Context, t *testing.T, spark sql.SparkSession, table string) int64 {
	t.Helper()
	refreshTable(ctx, t, spark, table)
	df, err := spark.Sql(ctx, "SELECT count(*) as cnt FROM "+table)
	if err == nil {
		if _, err = df.Collect(ctx); err == nil {
			return countSpark(ctx, t, spark, "SELECT count(*) as cnt FROM "+table)
		}
	}
	require.Truef(t, isMissingTable(err), "counting rows of %s: %v", table, err)
	return 0
}

// columnType is the Spark type of a column of the destination table.
func columnType(ctx context.Context, t *testing.T, spark sql.SparkSession, table, column string) string {
	t.Helper()
	df, err := spark.Sql(ctx, fmt.Sprintf("SELECT typeof(`%s`) as type FROM %s LIMIT 1", column, table))
	require.NoError(t, err)
	rows, err := df.Collect(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	return fmt.Sprint(rows[0].Value("type"))
}
