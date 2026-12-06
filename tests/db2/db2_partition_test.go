package db2

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/jmoiron/sqlx"
)

// v is a seeded column value: the SQL literal and the value the destination returns.
func v(sql string, expected any) integration.PartitionValue {
	return integration.PartitionValue{Source: sql, Expected: expected}
}

// db2PartitionTables lists the partition tables of the DB2 suite, with the rows each holds (see
// integration.PartitionCase). A row sets one column to its updated value from seedColumns, which is another value than
// the base row's, so the row lands in another partition; the columns the update leaves alone, and col_varchar_empty (whose
// update is NULL), use values of their own, after 1970 and before year 2200, which keeps clear of the known writer
// limits on far and pre-epoch dates.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ.
var db2PartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{col_int,identity}/{col_bigint,identity}/{col_real,identity}" +
			"/{col_double,identity}/{col_cursor_decimal,identity}" +
			"/{col_bool,identity}/{col_varchar,identity}" +
			"/{col_timestamp,identity}/{col_dec31_0,bucket[4]}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_dec31_31,identity}" +
			"/{col_double_max,identity}/{col_double_tiny,identity}" +
			"/{col_real_max,identity}" +
			"/{col_varchar_special,identity}/{col_varchar_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_varchar,truncate[3]}/{col_null_ts,day}" +
			"/{col_null_double,identity}/{col_null_bool,identity}",
		IcebergPartitions: map[int]int{1: 29},
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_real,null_col_real,}/{col_double,null_col_double,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_bool,null_col_bool,}" +
			"/{col_varchar,null_col_varchar,}/{col_timestamp,null_col_timestamp,}" +
			"/{col_dec31_0,null_col_dec31_0,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_dec31_31,null_col_dec31_31,}/{col_double_max,null_col_double_max,}" +
			"/{col_double_tiny,null_col_double_tiny,}/{col_real_max,null_col_real_max,}" +
			"/{col_varchar_special,null_col_varchar_special,}/{col_varchar_empty,null_col_varchar_empty,}" +
			"/{col_null_bigint,,}/{col_null_decimal,null_col_null_decimal,}" +
			"/{col_null_varchar,null_col_null_varchar,}/{col_null_ts,null_col_null_ts,DD}" +
			"/{col_null_double,null_col_null_double,}/{col_null_bool,null_col_null_bool,}",
		ParquetFolders: map[int]int{1: 29},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_real": v("0.5", float32(0.5))},
			{"col_double": v("0.5", 0.5)},
			{"col_cursor_decimal": v("9", nil)},
			{"col_bool": v("FALSE", false)},
			{"col_varchar": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_dec31_0": v("-9999999999999999999999999999999", testutils.Decimal("-9999999999999999999999999999999"))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_dec31_31": v("CAST('-.9999999999999999999999999999999' AS DECIMAL(31, 31))", testutils.Decimal("-0.9999999999999999999999999999999"))},
			{"col_double_max": v("-1.79769E308", float64(-1.79769e308))},
			{"col_double_tiny": v("-2.225E-307", float64(-2.225e-307))},
			{"col_real_max": v("-3.402E38", float32(-3.402e38))},
			{"col_varchar_special": v(`''`, "")},
			{"col_varchar_empty": v("'x'", "x")},
			{"col_null_bigint": v("9223372036854775807", int64(9223372036854775807))},
			{"col_null_decimal": v("-1.5", testutils.Decimal("-1.5000"))},
			{"col_null_varchar": v(`'x'`, "x")},
			{"col_null_ts": v(`TIMESTAMP('2024-01-01-00.00.00.000000')`, arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_null_double": v("1.5", float64(1.5))},
			{"col_null_bool": v("FALSE", false)},
		},
	},
	{
		Key: "t2",
		IcebergRegex: "/{col_int,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar,bucket[8]}" +
			"/{col_timestamp,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,bucket[8]}" +
			"/{col_dec31_31,bucket[4]}" +
			"/{col_varchar_special,bucket[8]}/{col_varchar_empty,bucket[8]}",
		IcebergPartitions: map[int]int{1: 13},
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar,null_col_varchar,}" +
			"/{col_timestamp,null_col_timestamp,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_dec31_31,null_col_dec31_31,}/{col_varchar_special,null_col_varchar_special,}" +
			"/{col_varchar_empty,null_col_varchar_empty,}",
		ParquetFolders: map[int]int{1: 16},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_dec31_31": v("CAST('-.9999999999999999999999999999999' AS DECIMAL(31, 31))", testutils.Decimal("-0.9999999999999999999999999999999"))},
			{"col_varchar_special": v(`''`, "")},
			{"col_varchar_empty": v("'x'", "x")},
		},
	},
	{
		Key: "t3",
		IcebergRegex: "/{col_int,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar,truncate[3]}" +
			"/{col_timestamp,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,truncate[100]}" +
			"/{col_varchar_special,truncate[3]}" +
			"/{col_varchar_empty,truncate[3]}",
		IcebergPartitions: map[int]int{1: 15},
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar,null_col_varchar,}" +
			"/{col_timestamp,null_col_timestamp,YYYY}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_varchar_special,null_col_varchar_special,}/{col_varchar_empty,null_col_varchar_empty,}",
		ParquetFolders: map[int]int{1: 15},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_varchar_special": v(`''`, "")},
			{"col_varchar_empty": v("'x'", "x")},
		},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{col_bigint,truncate[100]}/{col_timestamp,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{col_bigint,null_col_bigint,}/{col_timestamp,null_col_timestamp,MM}",
		ParquetFolders:    map[int]int{1: 2},
		Rows: []integration.PartitionRow{
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{col_timestamp,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_timestamp,null_col_timestamp,DD}",
		ParquetFolders:    map[int]int{1: 1},
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{col_timestamp,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_timestamp,null_col_timestamp,HH}",
		ParquetFolders:    map[int]int{1: 2},
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("TIMESTAMP('2024-01-01-11.00.00.000000')", arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
}

// db2TableOf finds the partition case of a table by its key.
func db2TableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range db2PartitionTables {
		if table.Key == key {
			return table
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// A seeded row must not carry the value the update sets in the cursor's fallback column (col_timestamp,
// 2024-01-01 12:00:00.573605): the sync reads a row whose col_cursor is NULL, as the update leaves row 1, only when that
// column is above the saved cursor, and a seed at that value would skip row 1, and with it the column the update adds.
//
// The partition tables' rows are copies of row 1 (id 1), under the ids integration.SeedID and CopyID count from. The
// inserted and moved rows get a col_cursor above every earlier one, so the incremental sync, which reads the rows above
// its saved cursor, reads them too.
const (
	db2RowKey      = "id"
	db2CopyCursor  = 1000
	db2MovedCursor = 3000
)

// executeDB2Seed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// source table.
func executeDB2Seed(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, tableKey, operation string) {
	t.Helper()
	table := db2TableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	run := func(format string, args ...any) {
		require.NoErrorf(t, exec(ctx, db, fmt.Sprintf(format, args...)), "%s failed on %s", operation, tableName)
	}
	// DB2 names are case-insensitive unquoted, so they are kept lowercase
	var columns []string
	require.NoErrorf(t, db.SelectContext(ctx, &columns,
		"SELECT LOWER(COLNAME) FROM SYSCAT.COLUMNS WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = UPPER(?) ORDER BY COLNO", tableName),
		"failed to read the columns of %s", tableName)
	// copyRow inserts a copy of row from under the key to, with the columns of set replaced
	copyRow := func(from, to int64, set map[string]string) {
		selected := slices.Clone(columns)
		for i, column := range columns {
			if column == db2RowKey {
				selected[i] = fmt.Sprint(to)
			} else if value, ok := set[column]; ok {
				selected[i] = value
			}
		}
		run("INSERT INTO %[1]s (%[2]s) SELECT %[3]s FROM %[1]s WHERE %[4]s = %[5]d", tableName, strings.Join(columns, ", "), strings.Join(selected, ", "), db2RowKey, from)
	}

	switch operation {
	case integration.SeedAddOp:
		for i, row := range rows {
			id := integration.SeedID + int64(i)
			copyRow(1, id, nil)
			var assignments []string
			for _, column := range slices.Sorted(maps.Keys(row)) {
				assignments = append(assignments, column+" = "+fmt.Sprint(row[column].Source))
			}
			run("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), db2RowKey, id)
		}
	case integration.SeedInsertOp:
		for i := range n {
			copyRow(integration.SeedID+int64(i), integration.CopyID+int64(i), map[string]string{"col_cursor": fmt.Sprint(db2CopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches
			assignments := []string{fmt.Sprintf("col_cursor = %d", db2MovedCursor+i)}
			for _, column := range table.Columns() {
				assignments = append(assignments, fmt.Sprintf("%[1]s = (SELECT %[1]s FROM %[2]s WHERE %[3]s = %[4]d)", column, tableName, db2RowKey, integration.CopyID+int64((i+1)%n)))
			}
			run("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), db2RowKey, integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		run("DELETE FROM %s WHERE %s IN (%d, %d)", tableName, db2RowKey, integration.SeedID, integration.SeedID+int64(n))
	}
}
