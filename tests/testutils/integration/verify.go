package integration

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/apache/spark-connect-go/v35/spark/sql/types"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// requireExpectations fails a verification that has nothing to assert.
func requireExpectations(t *testing.T, datatypeSchema, defaultCDCColumnsSchema map[string]string, schema ExpectedRows, opSymbol, driver string, isCDC bool) {
	t.Helper()
	require.NotEmpty(t, datatypeSchema, "the %s suite passed no destination datatype schema; set DestinationDataTypeSchema, or UpdatedDestinationDataTypeSchema for a sync whose schema evolved", driver)
	if opSymbol != "d" {
		require.NotEmpty(t, schema, "the %s suite passed no expected row data for op %q; set ExpectedData, or ExpectedUpdatedData for a sync whose schema evolved", driver, opSymbol)
	}
	if isCDC {
		require.NotEmpty(t, defaultCDCColumnsSchema, "the %s suite passed no CDC columns schema; set DefaultCDCColumnsSchema", driver)
	}
}

// TODO: Refactor parsing logic into a reusable utility functions
// verifyIcebergSync verifies that data was correctly synchronized to Iceberg. partitions is how many partitions the
// table's data files must be spread over; 0 leaves the count unchecked.
func VerifyIcebergSync(t *testing.T, tableName, icebergDB string, datatypeSchema, typeMapping map[string]string, defaultCDCColumnsSchema map[string]string, rows RowExpectation, opSymbol, partitionRegex string, partitions int, driver string, isCDC bool, excludedColumn string) {
	t.Helper()
	requireExpectations(t, datatypeSchema, defaultCDCColumnsSchema, rows.Expected, opSymbol, driver, isCDC)
	ctx := t.Context()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server")

	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, icebergDB, tableName)
	// The shared session caches table snapshots, so refresh to see the rows the sync just committed.
	// Non-fatal: on a first sync the table may not exist yet, which the retry loop below handles.
	refreshTable(ctx, t, spark, fullTableName)
	selectQuery := fmt.Sprintf(
		"SELECT * FROM %s WHERE _op_type = '%s'",
		fullTableName, opSymbol,
	)
	// Kafka append keeps _op_type 'c'. Upsert writes c (first insert, Iceberg rewrite), u, or d.
	// col_included appears only on evolved/update rows.
	if driver == string(constants.Kafka) {
		if rows.Expected.hasColumn("col_included") {
			selectQuery += " AND col_included IS NOT NULL"
		}
	}
	t.Logf("Executing query: %s", selectQuery)

	var selectRows []types.Row
	var queryErr error
	maxRetries := 20
	retryDelay := 5 * time.Second
	// a sync whose filter drops every row writes none, so the table may not exist: that is zero rows, not stale data
	wantEmpty := rows.Count != nil && *rows.Count == 0
	tableMissing := false

	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(retryDelay)
		}
		var selectQueryDf sql.DataFrame
		// This is to check if the table exists in destination, as race condition might cause table to not be created yet
		selectQueryDf, queryErr = spark.Sql(ctx, selectQuery)
		if queryErr != nil {
			if wantEmpty && isMissingTable(queryErr) {
				queryErr, selectRows, tableMissing = nil, nil, true
				t.Logf("Table %s does not exist, which is the expected %d rows for _op_type = '%s'", fullTableName, 0, opSymbol)
				break
			}
			t.Logf("Query attempt %d failed: %v", attempt+1, queryErr)
			continue
		}

		// To ensure stale data is not being used for verification
		selectRows, queryErr = selectQueryDf.Collect(ctx)
		if queryErr != nil {
			t.Logf("Query attempt %d failed (Collect error): %v", attempt+1, queryErr)
			continue
		}
		if len(selectRows) > 0 {
			queryErr = nil
			break
		}

		// A count of zero is the expectation: nothing to wait for
		if wantEmpty {
			queryErr = nil
			break
		}

		// For delete operations, 0 rows is acceptable - exit immediately without retrying
		if opSymbol == "d" {
			queryErr = nil
			t.Logf("Delete verification passed: found 0 rows for _op_type = 'd' (acceptable)")
			break
		}

		// for every type of operation, op symbol will be different, using that to ensure data is not stale
		queryErr = fmt.Errorf("stale data: query succeeded but returned 0 rows for _op_type = '%s'", opSymbol)
		t.Logf("Query attempt %d/%d failed: %v", attempt+1, maxRetries, queryErr)

		// Force Spark to refresh the table metadata from the Iceberg catalog.
		refreshTable(ctx, t, spark, fullTableName)
	}

	require.NoError(t, queryErr, "Failed to collect data rows from Iceberg after %d attempts: %v", maxRetries, queryErr)
	// For delete operations, accept both 0 and 1 row (both are valid outcomes)
	if opSymbol == "d" {
		if len(selectRows) > 0 {
			deletedID := selectRows[0].Value("_olake_id")
			require.NotEmpty(t, deletedID, "Delete verification failed: _olake_id should not be empty")
		}
		t.Logf("Delete verification passed: found %d row(s) for _op_type = 'd'", len(selectRows))
		// the rows left in the table still sit in the partitions of their values
		// (a table the sync never wrote has no partitions to check)
		if partitionRegex != "" && !tableMissing {
			_, describeRows := testutils.DescribeSchema(ctx, t, spark, fullTableName)
			if fields := extractPartitionFieldsFromRows(describeRows); len(fields) > 0 {
				verifyIcebergPartitionValues(ctx, t, spark, fullTableName, fields)
			}
		}
		return
	}
	if rows.Count != nil {
		require.Len(t, selectRows, *rows.Count, "Iceberg holds %d rows with _op_type = '%s', expected %d", len(selectRows), opSymbol, *rows.Count)
		if *rows.Count == 0 {
			return
		}
	}
	require.NotEmpty(t, selectRows, "No rows returned for _op_type = '%s'", opSymbol)

	for rowIdx, row := range selectRows {
		icebergMap := make(map[string]interface{})
		for _, col := range row.FieldNames() {
			icebergMap[col] = row.Value(col)
		}
		for key, expected := range rows.expectedFor(t, rowIdx, icebergMap, "Iceberg") {
			icebergValue, ok := icebergMap[key]
			require.Truef(t, ok, "Row %d: missing column %q in Iceberg result", rowIdx, key)
			if bothNaN(expected, icebergValue) {
				continue
			}
			require.Equal(t, expected, sparkValueOf(expected, icebergValue), "Row %d: mismatch on %q: Iceberg has %#v, expected %#v", rowIdx, key, icebergValue, expected)
		}
		if isCDC {
			for key := range defaultCDCColumnsSchema {
				icebergValue, ok := icebergMap[key]
				require.Truef(t, ok, "Row %d: missing column %q in Iceberg result", rowIdx, key)
				// Kafka offset, partition can be 0, NotEmpty fails for 0 so we check for NotNil instead.
				if key == "_kafka_offset" || key == "_kafka_partition" {
					require.NotNil(t, icebergValue, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, icebergValue)
				} else {
					require.NotEmpty(t, icebergValue, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, icebergValue)
				}
				if key == constants.CdcTimestamp {
					ts, ok := normalizeToTime(icebergValue)
					require.Truef(t, ok, "Row %d: expected %q to be a timestamp, got %T (%#v)", rowIdx, key, icebergValue, icebergValue)
					minAllowed := time.Now().Add(-1 * time.Hour)
					require.Falsef(t, ts.Before(time.Now().Add(-1*time.Hour)), "Row %d: %q is too old: %v, should not be earlier than %v", rowIdx, key, ts, minAllowed)
				}
			}
		}
		if !isCDC && icebergMap[constants.CdcTimestamp] != nil {
			ts, ok := normalizeToTime(icebergMap[constants.CdcTimestamp])
			require.Truef(t, ok, "expected %q to be a timestamp, got %T", constants.CdcTimestamp, icebergMap[constants.CdcTimestamp])
			// Normalize to UTC to keep tests stable across environments (Local vs UTC).
			require.Equal(t, time.Unix(0, 0).UTC(), ts.UTC())
		}
	}
	t.Logf("Verified Iceberg synced data with respect to data synced from source[%s] found equal", driver)

	icebergSchema, describeRows := testutils.DescribeSchema(ctx, t, spark, fullTableName)

	if excludedColumn != "" {
		_, ok := icebergSchema[testutils.Reformat(excludedColumn)]
		require.Falsef(t, ok, "Excluded column %q should not exist in Iceberg schema", excludedColumn)
	}

	require.NotEmpty(t, typeMapping, "the %s suite declares no type mapping; set Test.TypeMapping", driver)
	for col, dbType := range datatypeSchema {
		iceType, found := icebergSchema[col]
		require.True(t, found, "Column %s not found in Iceberg schema", col)

		expectedIceType, mapped := typeMapping[dbType]
		require.Truef(t, mapped, "column %s is declared as %q, which the %s suite's TypeMapping does not define; the declared types and the mapping must agree", col, dbType, driver)
		require.Equal(t, sparkTypeOf(expectedIceType), iceType,
			"Data type mismatch for column %s: expected %s, got %s", col, expectedIceType, iceType)
	}
	t.Logf("Verified datatypes in Iceberg after sync")
	verifyIcebergBinaryTypes(ctx, t, spark, fullTableName, datatypeSchema, typeMapping)
	// Verify datatypes for CDC/default columns as well
	if isCDC {
		for col, expectedIceType := range defaultCDCColumnsSchema {
			iceType, found := icebergSchema[col]
			require.True(t, found, "CDC column %s not found in Iceberg schema", col)

			require.Equal(t, expectedIceType, iceType,
				"CDC data type mismatch for column %s: expected %s, got %s", col, expectedIceType, iceType)
		}
		t.Logf("Verified datatypes for CDC columns in Iceberg after sync")
	}

	// Partition verification using only metadata tables
	if partitionRegex == "" {
		t.Log("No partitionRegex provided, skipping partition verification")
		return
	}
	verifyIcebergPartitions(ctx, t, spark, fullTableName, describeRows, partitionRegex, partitions)
}

// verifyIcebergPartitions checks an Iceberg table's partitioning against its partition regex: the partition spec is
// the regex's (same fields, in order, each with its transform), every row sits in the partition Iceberg's own
// transform of its value gives, and the data files are spread over partitions partitions (0 leaves the count
// unchecked). describeRows is the table's DESCRIBE output, which holds the spec.
func verifyIcebergPartitions(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, describeRows []types.Row, partitionRegex string, partitions int) {
	t.Helper()
	expected := parseExpectedPartitionFields(t, partitionRegex)
	actual := extractPartitionFieldsFromRows(describeRows)
	require.NotEmpty(t, actual, "Partition fields not found in Iceberg metadata")
	require.Equal(t, expected, actual, "Partition spec does not match the regex '%s'", partitionRegex)
	t.Logf("Verified partition spec: %v", actual)
	verifyIcebergPartitionValues(ctx, t, spark, fullTableName, actual)
	verifyIcebergPartitionCount(ctx, t, spark, fullTableName, partitions)
}

// verifyIcebergPartitionCount checks how many partitions the table's data files are spread over. The spec and
// value checks pass when every row lands in one partition, so the count is what shows the rows were split.
// expected 0 leaves it unchecked; the count found is logged either way, which is where an expected number is read from.
func verifyIcebergPartitionCount(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, expected int) {
	t.Helper()
	query := "SELECT count(*) AS cnt FROM (SELECT DISTINCT partition FROM " + fullTableName + ".data_files)"
	df, err := spark.Sql(ctx, query)
	require.NoErrorf(t, err, "failed to count the partitions of %s: %s", fullTableName, query)
	counted, err := df.Collect(ctx)
	require.NoErrorf(t, err, "failed to collect the partition count of %s", fullTableName)
	require.Len(t, counted, 1, "the partition count of %s returned %d rows", fullTableName, len(counted))
	found, ok := counted[0].Value("cnt").(int64)
	require.Truef(t, ok, "the partition count of %s is not int64: %T", fullTableName, counted[0].Value("cnt"))
	if expected > 0 {
		require.Equalf(t, int64(expected), found, "%s: the data files are in %d partitions, expected %d", fullTableName, found, expected)
	}
	t.Logf("Verified the partition count of %s: %d partitions", fullTableName, found)
}

// VerifyIcebergNoDuplicates asserts that no duplicate _olake_id values exist for the given
// _op_type in the Iceberg table.
func VerifyIcebergNoDuplicates(ctx context.Context, t *testing.T, tableName, icebergDB, opSymbol string, expectedRowCountByOpType int64) {
	t.Helper()

	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server for duplicate check")

	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, icebergDB, tableName)

	// Refresh to get the latest committed Iceberg snapshot.
	refreshTable(ctx, t, spark, fullTableName)

	countQuery := fmt.Sprintf(
		"SELECT COUNT(*) AS total, COUNT(DISTINCT _olake_id) AS distinct_count FROM %s WHERE _op_type = '%s'",
		fullTableName, opSymbol,
	)
	t.Logf("Executing duplicate-check query: %s", countQuery)

	df, err := spark.Sql(ctx, countQuery)
	require.NoError(t, err, "Failed to run duplicate-check COUNT query")

	rows, err := df.Collect(ctx)
	require.NoError(t, err, "Failed to collect duplicate-check COUNT results")
	require.Len(t, rows, 1, "COUNT query must return exactly one row")

	total, ok := rows[0].Value("total").(int64)
	require.True(t, ok, "COUNT(*) value is not int64: %T", rows[0].Value("total"))

	distinct, ok2 := rows[0].Value("distinct_count").(int64)
	require.True(t, ok2, "COUNT(DISTINCT) value is not int64: %T", rows[0].Value("distinct_count"))

	// 1. No duplicates: every row must have a unique _olake_id.
	require.Equal(t, total, distinct,
		"Duplicate rows detected for _op_type='%s': total=%d, distinct=%d. "+
			"Iceberg MERGE INTO did not deduplicate re-synced records.",
		opSymbol, total, distinct)

	// 2. Exact count: when caller specifies an expected row count, enforce it so that both
	//    over-sync (old rows re-processed and inserted again) and under-sync (new rows missed)
	//    are caught.
	if expectedRowCountByOpType > 0 {
		require.Equal(t, expectedRowCountByOpType, distinct,
			"Row count mismatch for _op_type='%s': expected %d distinct rows, got %d. "+
				"Either old rows were re-synced (over-sync) or new rows were missed (under-sync).",
			opSymbol, expectedRowCountByOpType, distinct)
	}

	t.Logf("Duplicate check passed for _op_type='%s': %d rows, all unique by _olake_id (expected %d)",
		opSymbol, distinct, expectedRowCountByOpType)
}

// VerifyParquetSync verifies that data was correctly synchronized to Parquet files in MinIO. partitionRegex is the
// regex the table was synced with, in the Parquet writer's format ("" for an unpartitioned table): the data files
// must lie in the folders it gives. partitionFolders is how many partition folders they must be spread over; 0
// leaves the count unchecked.
func VerifyParquetSync(t *testing.T, tableName, parquetDB string, datatypeSchema, typeMapping map[string]string, defaultCDCColumnsSchema map[string]string, rowExpectation RowExpectation, opSymbol, partitionRegex string, partitionFolders int, driver string, isCDC bool, excludedColumn string) {
	t.Helper()
	requireExpectations(t, datatypeSchema, defaultCDCColumnsSchema, rowExpectation.Expected, opSymbol, driver, isCDC)
	ctx := t.Context()

	// The layout first: it reads the files themselves, so it also holds for a sync whose rows the checks below skip.
	testutils.VerifyParquetPartitions(ctx, t, parquetDB, tableName, partitionRegex, partitionFolders)

	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server")

	viewName := fmt.Sprintf("`%s_view_%d`", tableName, time.Now().UnixNano())

	// Retry logic for transient Spark connection issues (e.g., catalog connection pool exhaustion)
	const maxRetries = 3
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err = testutils.CreateParquetView(ctx, t, spark, viewName, parquetDB, tableName)
		if err == nil {
			break
		}
		// For delete operations, if path doesn't exist that's acceptable (no data written)
		if opSymbol == "d" && strings.Contains(err.Error(), "PATH_NOT_FOUND") {
			t.Logf("Delete verification passed: Parquet path does not exist (no data written)")
			return
		}
		// A sync whose filter drops every row writes no file: that is the expected zero rows
		if rowExpectation.Count != nil && *rowExpectation.Count == 0 && strings.Contains(err.Error(), "PATH_NOT_FOUND") {
			t.Logf("Parquet path does not exist, which is the expected 0 rows for _op_type = '%s'", opSymbol)
			return
		}
		if attempt < maxRetries {
			t.Logf("Attempt %d/%d: Failed to create view, retrying in 2s: %v", attempt, maxRetries, err)
			time.Sleep(2 * time.Second)
		}
	}
	require.NoError(t, err, "Failed to create temporary view for Parquet files")

	selectQuery := fmt.Sprintf(
		"SELECT * FROM %s WHERE `_op_type` = '%s'",
		viewName, opSymbol,
	)
	// Kafka append keeps _op_type 'c'. Upsert writes c (first insert, Iceberg rewrite), u, or d.
	// col_included appears only on evolved/update rows.
	if driver == string(constants.Kafka) {
		if rowExpectation.Expected.hasColumn("col_included") {
			selectQuery += " AND `col_included` IS NOT NULL"
		}
	}
	t.Logf("Executing Parquet query: %s", selectQuery)

	df, err := spark.Sql(ctx, selectQuery)
	require.NoError(t, err, "Failed to run select query on Parquet files")

	parquetRows, err := df.Collect(ctx)
	require.NoError(t, err, "Failed to collect rows from Parquet query")

	// For delete operations, accept both 0 and 1 row (both are valid outcomes)
	if opSymbol == "d" {
		if len(parquetRows) > 0 {
			deletedID := parquetRows[0].Value("_olake_id")
			require.NotEmpty(t, deletedID, "Delete verification failed: _olake_id should not be empty")
		}
		t.Logf("Delete verification passed: found %d row(s) for _op_type = 'd'", len(parquetRows))
		return
	}

	if rowExpectation.Count != nil {
		require.Len(t, parquetRows, *rowExpectation.Count, "Parquet holds %d rows with _op_type = '%s', expected %d", len(parquetRows), opSymbol, *rowExpectation.Count)
		if *rowExpectation.Count == 0 {
			return
		}
	}

	// For non-delete operations, require at least one row
	require.NotEmpty(t, parquetRows, "No rows returned for _op_type = '%s'", opSymbol)

	for rowIdx, row := range parquetRows {
		parquetMap := make(map[string]interface{})
		for _, col := range row.FieldNames() {
			parquetMap[col] = row.Value(col)
		}
		for key, expected := range rowExpectation.expectedFor(t, rowIdx, parquetMap, "Parquet") {
			val, ok := parquetMap[key]
			require.Truef(t, ok, "Row %d: missing column %q in Parquet result", rowIdx, key)
			if bothNaN(expected, val) {
				continue
			}
			require.Equal(t, expected, sparkValueOf(expected, val),
				"Row %d: mismatch on %q: Parquet has %#v, expected %#v", rowIdx, key, val, expected)
		}
		if isCDC {
			for key := range defaultCDCColumnsSchema {
				val, ok := parquetMap[key]
				require.Truef(t, ok, "Row %d: missing column %q in Parquet result", rowIdx, key)
				// Kafka offset, partition can be 0, NotEmpty fails for 0 so we check for NotNil instead.
				if key == "_kafka_offset" || key == "_kafka_partition" {
					require.NotNil(t, val, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, val)
				} else {
					require.NotEmpty(t, val, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, val)
				}
				if key == constants.CdcTimestamp {
					ts, ok := normalizeToTime(val)
					require.Truef(t, ok, "Row %d: expected %q to be a timestamp, got %T (%#v)", rowIdx, key, val, val)
					minAllowed := time.Now().Add(-1 * time.Hour)
					require.Falsef(t, ts.Before(time.Now().Add(-1*time.Hour)), "Row %d: %q is too old: %v, should not be earlier than %v", rowIdx, key, ts, minAllowed)
				}
			}
		}
		if !isCDC && parquetMap[constants.CdcTimestamp] != nil {
			ts, ok := normalizeToTime(parquetMap[constants.CdcTimestamp])
			require.Truef(t, ok, "expected %q to be a timestamp, got %T", constants.CdcTimestamp, parquetMap[constants.CdcTimestamp])
			// Normalize to UTC to keep tests stable across environments (Local vs UTC).
			require.Equal(t, time.Unix(0, 0).UTC(), ts.UTC())
		}
	}

	t.Logf("Verified Parquet synced data with respect to data synced from source[%s] found equal", driver)

	parquetSchema, _ := testutils.DescribeSchema(ctx, t, spark, viewName)
	if excludedColumn != "" {
		_, ok := parquetSchema[testutils.Reformat(excludedColumn)]
		require.Falsef(t, ok, "Excluded column %q should not exist in Parquet schema", excludedColumn)
	}

	require.NotEmpty(t, typeMapping, "the %s suite declares no type mapping; set Test.TypeMapping", driver)
	for col, dbType := range datatypeSchema {
		pqType, found := parquetSchema[col]
		require.True(t, found, "Column %s not found in Parquet schema", col)

		expectedType, mapped := typeMapping[dbType]
		require.Truef(t, mapped, "column %s is declared as %q, which the %s suite's TypeMapping does not define; the declared types and the mapping must agree", col, dbType, driver)
		require.Equal(t, sparkTypeOf(expectedType), pqType,
			"Data type mismatch for column %s: expected %s, got %s", col, expectedType, pqType)
	}
	t.Logf("Verified datatypes in Parquet after sync")
	verifyParquetBinaryTypes(ctx, t, parquetDB, tableName, datatypeSchema, typeMapping)
	// Verify datatypes for CDC/default columns as well
	if isCDC {
		for col, expectedPqType := range defaultCDCColumnsSchema {
			pqType, found := parquetSchema[col]
			require.True(t, found, "CDC column %s not found in Parquet schema", col)
			require.Equal(t, expectedPqType, pqType,
				"CDC data type mismatch for column %s: expected %s, got %s", col, expectedPqType, pqType)
		}
	}
	t.Logf("Verified datatypes for CDC columns in Parquet after sync")
}

// partitionField is one field of a partition spec: the source column and its transform, spelled the way
// a partition regex spells it (identity, year, month, day, hour, bucket[N], truncate[N]).
type partitionField struct {
	Column    string
	Transform string
}

var partitionRegexEntry = regexp.MustCompile(`\{([^,]+),\s*([^}]+)\}`)

// parseExpectedPartitionFields reads the fields of a partition regex such as "/{id,identity}/{ts,day}".
func parseExpectedPartitionFields(t *testing.T, partitionRegex string) []partitionField {
	t.Helper()
	var fields []partitionField
	for _, match := range partitionRegexEntry.FindAllStringSubmatch(partitionRegex, -1) {
		fields = append(fields, partitionField{
			Column:    strings.TrimSpace(strings.Trim(match[1], `'"`)),
			Transform: strings.TrimSpace(strings.Trim(match[2], `'"`)),
		})
	}
	require.NotEmpty(t, fields, "no {column, transform} entry in partition regex '%s'", partitionRegex)
	return fields
}

// extractPartitionFieldsFromRows reads the partition spec from DESCRIBE TABLE rows. Spark lists a table
// partitioned only by identity under "# Partition Information" as "column type" rows, and any other
// table under "# Partitioning" as "Part N | transform(column)" rows.
func extractPartitionFieldsFromRows(rows []types.Row) []partitionField {
	var fields []partitionField
	section := ""
	for _, row := range rows {
		// Convert []any -> []string
		vals := row.Values()
		cells := make([]string, len(vals))
		for i, v := range vals {
			if v != nil {
				cells[i] = strings.TrimSpace(fmt.Sprint(v))
			}
		}
		if len(cells) == 0 || strings.Join(cells, "") == "" {
			continue
		}
		switch {
		case strings.HasPrefix(cells[0], "# Partition Information"):
			section = "information"
		case strings.HasPrefix(cells[0], "# Partitioning"):
			section = "partitioning"
		case strings.HasPrefix(cells[0], "#"):
			if section == "information" && cells[0] == "# col_name" {
				continue
			}
			section = ""
		case section == "information":
			fields = append(fields, partitionField{Column: cells[0], Transform: "identity"})
		case section == "partitioning" && len(cells) > 1 && strings.HasPrefix(cells[0], "Part "):
			fields = append(fields, parseSparkPartitionField(cells[1]))
		}
	}
	return fields
}

// sparkTransformNames maps the transform names DESCRIBE prints to the regex's.
var sparkTransformNames = map[string]string{"years": "year", "months": "month", "days": "day", "hours": "hour"}

// parseSparkPartitionField reads one partition entry as DESCRIBE prints it: a bare column for identity,
// or transform(column), bucket(N, column) and truncate(N, column).
func parseSparkPartitionField(entry string) partitionField {
	entry = strings.TrimSpace(entry)
	open := strings.Index(entry, "(")
	if open < 0 || !strings.HasSuffix(entry, ")") {
		return partitionField{Column: entry, Transform: "identity"}
	}
	name := entry[:open]
	args := strings.Split(entry[open+1:len(entry)-1], ",")
	column := strings.TrimSpace(args[len(args)-1])
	switch name {
	case "bucket", "truncate":
		return partitionField{Column: column, Transform: name + "[" + strings.TrimSpace(args[0]) + "]"}
	}
	if short, ok := sparkTransformNames[name]; ok {
		name = short
	}
	return partitionField{Column: column, Transform: name}
}

func normalizeToTime(v interface{}) (time.Time, bool) {
	switch ts := v.(type) {
	case time.Time:
		return ts, true
	case arrow.Timestamp:
		return time.Unix(0, int64(ts)*int64(time.Microsecond)).UTC(), true
	default:
		return time.Time{}, false
	}
}

// sparkTypeOf is the type Spark reports for an expected destination type. Iceberg's fixed[n] and
// parquet's FIXED_LEN_BYTE_ARRAY(n) both surface in Spark as plain binary, so a fixed width is
// asserted separately, from the destination's own metadata.
func sparkTypeOf(expected string) string {
	if _, fixed := fixedBinaryWidth(expected); fixed {
		return "binary"
	}
	return expected
}

// bothNaN reports whether expected and actual are both NaN floats; require.Equal never matches NaN with NaN.
func bothNaN(expected, actual any) bool {
	e, ok := expected.(float64)
	if !ok || !math.IsNaN(e) {
		return false
	}
	a, ok := actual.(float64)
	return ok && math.IsNaN(a)
}

// sparkValueOf is a destination value in the form its expectation states it. A Decimal expectation is exact
// text at the column's scale; Spark returns a decimal as its unscaled integer.
func sparkValueOf(expected, actual any) any {
	if _, isDecimal := expected.(testutils.Decimal); !isDecimal {
		return actual
	}
	if v, isNum := actual.(decimal128.Num); isNum {
		_, fraction, _ := strings.Cut(string(expected.(testutils.Decimal)), ".")
		return testutils.Decimal(decimalText(v, len(fraction)))
	}
	return actual
}

// decimalText prints an unscaled integer at scale exactly, with every digit of the scale.
func decimalText(unscaled decimal128.Num, scale int) string {
	digits := unscaled.Abs().BigInt().String()
	if scale > 0 {
		digits = strings.Repeat("0", max(scale+1-len(digits), 0)) + digits
		digits = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if unscaled.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// fixedBinaryWidth parses the n of an expected fixed[n].
func fixedBinaryWidth(expected string) (int, bool) {
	inner, ok := strings.CutPrefix(expected, "fixed[")
	if !ok || !strings.HasSuffix(inner, "]") {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSuffix(inner, "]"))
	return n, err == nil && n > 0
}

// binaryExpectations picks the columns expected to land as bytes, with the precise type each
// should have: fixed[n] or binary.
func binaryExpectations(datatypeSchema, typeMapping map[string]string) map[string]string {
	precise := map[string]string{}
	for col, dbType := range datatypeSchema {
		expected := typeMapping[dbType]
		if _, fixed := fixedBinaryWidth(expected); fixed || expected == "binary" {
			precise[col] = expected
		}
	}
	return precise
}

// parquetKindOf is the parquet physical type an expected byte type must be written as.
func parquetKindOf(expected string) string {
	if n, fixed := fixedBinaryWidth(expected); fixed {
		return fmt.Sprintf("FIXED_LEN_BYTE_ARRAY(%d)", n)
	}
	return "BYTE_ARRAY"
}

// verifyIcebergBinaryTypes asserts the byte columns' types from the table's own metadata, where
// fixed[16] and binary are distinct; in Spark's view of the table they are not.
func verifyIcebergBinaryTypes(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, datatypeSchema, typeMapping map[string]string) {
	t.Helper()
	expected := binaryExpectations(datatypeSchema, typeMapping)
	if len(expected) == 0 {
		return
	}
	schema, err := testutils.IcebergSchemaTypes(ctx, spark, fullTableName)
	require.NoError(t, err, "failed to read the Iceberg schema of %s", fullTableName)
	actual := make(map[string]string, len(expected))
	for col := range expected {
		actual[col] = schema[col]
	}
	require.Equal(t, expected, actual, "binary columns of %s land with a different Iceberg type than expected (Spark shows fixed[n] as binary, so this reads the table metadata)", fullTableName)
	t.Logf("Verified fixed and variable-length binary types in the Iceberg schema of %s", fullTableName)
}

// verifyParquetBinaryTypes asserts the byte columns' physical types from every parquet file's
// footer, where FIXED_LEN_BYTE_ARRAY(16) and BYTE_ARRAY are distinct; in Spark's view of the
// files they are not.
func verifyParquetBinaryTypes(ctx context.Context, t *testing.T, parquetDB, tableName string, datatypeSchema, typeMapping map[string]string) {
	t.Helper()
	precise := binaryExpectations(datatypeSchema, typeMapping)
	if len(precise) == 0 {
		return
	}
	expected := make(map[string]string, len(precise))
	for col, typ := range precise {
		expected[col] = parquetKindOf(typ)
	}
	client, err := testutils.MinIOClient()
	require.NoError(t, err)
	files, err := testutils.ParquetColumnKinds(ctx, client, parquetDB, tableName)
	require.NoError(t, err, "failed to read the parquet footers of %s/%s", parquetDB, tableName)
	require.NotEmpty(t, files, "no parquet files found for %s/%s", parquetDB, tableName)
	for file, columns := range files {
		actual := make(map[string]string, len(expected))
		for col := range expected {
			actual[col] = columns[col]
		}
		require.Equal(t, expected, actual, "binary columns in %s carry a different parquet physical type than expected (Spark shows both as binary, so this reads the footer)", file)
	}
	t.Logf("Verified fixed and variable-length binary types in %d parquet footer(s) of %s/%s", len(files), parquetDB, tableName)
}

// isMissingTable reports whether err is Spark saying the table does not exist, which a sync that wrote no row leaves.
func isMissingTable(err error) bool {
	message := strings.ToUpper(err.Error())
	return strings.Contains(message, "TABLE_OR_VIEW_NOT_FOUND") || strings.Contains(message, "NOSUCHTABLE") || strings.Contains(message, "NOT FOUND")
}
