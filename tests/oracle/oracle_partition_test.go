package oracle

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

// oraclePartitionTables lists the partition tables of the Oracle suite, with the rows each holds (see
// integration.PartitionCase). A row sets one column to its value from the update case, which is another value than the
// base row's, so the row lands in another partition; the columns the update leaves alone, and col_varchar2_special (whose
// update is an empty string, which Oracle stores as NULL), use values of their own, after 1970 and before year 2200,
// which keeps clear of the known writer limits on far and pre-epoch dates.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ.
var oraclePartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{col_smallint,identity}/{col_bigint,identity}" +
			"/{col_float,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_varchar2,identity}" +
			"/{col_timestamp,identity}/{col_smallint_edge,identity}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,identity}" +
			"/{col_bd_max,identity}/{col_bd_tiny,identity}" +
			"/{col_bf_max,identity}" +
			"/{col_tstz_offset,identity}" +
			"/{col_varchar2_special,identity}/{col_varchar2_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_varchar2,truncate[3]}/{col_null_ts,day}" +
			"/{col_null_bd,identity}",
		IcebergPartitions: map[int]int{1: 26},
		// Null rows: {col_null_bigint,,} names no default, so the writer names their folder itself,
		// default_col_null_bigint. The other null columns name a default of their own (null_<column>).
		ParquetRegex: "/{col_smallint,null_col_smallint,}/{col_bigint,null_col_bigint,}" +
			"/{col_float,null_col_float,}/{col_double_precision,null_col_double_precision,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar2,null_col_varchar2,}" +
			"/{col_timestamp,null_col_timestamp,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_bd_max,null_col_bd_max,}/{col_bd_tiny,null_col_bd_tiny,}" +
			"/{col_bf_max,null_col_bf_max,}/{col_tstz_offset,null_col_tstz_offset,}" +
			"/{col_varchar2_special,null_col_varchar2_special,}/{col_varchar2_empty,null_col_varchar2_empty,}" +
			"/{col_null_bigint,,}/{col_null_decimal,null_col_null_decimal,}" +
			"/{col_null_varchar2,null_col_null_varchar2,}/{col_null_ts,null_col_null_ts,DD}" +
			"/{col_null_bd,null_col_null_bd,}",
		ParquetFolders: map[int]int{1: 26},
		Rows: []integration.PartitionRow{
			{"col_smallint": v("200", int32(200))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_float": v("0.5", float32(0.5))},
			{"col_double_precision": v("0.5", 0.5)},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar2": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_smallint_edge": v("99999", int32(99999))},
			{"col_int_edge": v("999999999", int32(999999999))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_bd_max": v("TO_BINARY_DOUBLE('-1.7976931348623157E308')", float64(-1.7976931348623157e308))},
			{"col_bd_tiny": v("TO_BINARY_DOUBLE('-2.2250738585072014E-308')", float64(-2.2250738585072014e-308))},
			{"col_bf_max": v("TO_BINARY_FLOAT('-3.40282347E+38')", float32(-3.4028234663852886e38))},
			{"col_tstz_offset": v("TIMESTAMP '2024-06-15 10:30:00-12:00'", arrow.Timestamp(time.Date(2024, 6, 15, 22, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_varchar2_special": v("'plain'", "plain")},
			{"col_varchar2_empty": v("'x'", "x")},
			{"col_null_bigint": v("9223372036854775807", int64(9223372036854775807))},
			{"col_null_decimal": v("-1.5", testutils.Decimal("-1.5000"))},
			{"col_null_varchar2": v("'x'", "x")},
			{"col_null_ts": v("TIMESTAMP '2024-01-01 00:00:00'", arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_null_bd": v("1.5d", float64(1.5))},
		},
	},
	{
		Key: "t2",
		IcebergRegex: "/{col_smallint,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar2,bucket[8]}" +
			"/{col_timestamp,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,bucket[8]}" +
			"/{col_tstz_offset,bucket[4]}/{col_varchar2_special,bucket[8]}" +
			"/{col_varchar2_empty,bucket[8]}",
		IcebergPartitions: map[int]int{1: 12},
		ParquetRegex: "/{col_smallint,null_col_smallint,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar2,null_col_varchar2,}" +
			"/{col_timestamp,null_col_timestamp,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_tstz_offset,null_col_tstz_offset,}/{col_varchar2_special,null_col_varchar2_special,}" +
			"/{col_varchar2_empty,null_col_varchar2_empty,}",
		ParquetFolders: map[int]int{1: 16},
		Rows: []integration.PartitionRow{
			{"col_smallint": v("200", int32(200))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar2": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_smallint_edge": v("99999", int32(99999))},
			{"col_int_edge": v("999999999", int32(999999999))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_tstz_offset": v("TIMESTAMP '2024-06-15 10:30:00-12:00'", arrow.Timestamp(time.Date(2024, 6, 15, 22, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_varchar2_special": v("'plain'", "plain")},
			{"col_varchar2_empty": v("'x'", "x")},
		},
	},
	{
		Key: "t3",
		IcebergRegex: "/{col_smallint,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar2,truncate[3]}" +
			"/{col_timestamp,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_bigint_edge,truncate[100]}/{col_tstz_offset,day}" +
			"/{col_varchar2_special,truncate[3]}",
		IcebergPartitions: map[int]int{1: 13},
		ParquetRegex: "/{col_smallint,null_col_smallint,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar2,null_col_varchar2,}" +
			"/{col_timestamp,null_col_timestamp,YYYY}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_bigint_edge,null_col_bigint_edge,}/{col_tstz_offset,null_col_tstz_offset,DD}" +
			"/{col_varchar2_special,null_col_varchar2_special,}",
		ParquetFolders: map[int]int{1: 14},
		Rows: []integration.PartitionRow{
			{"col_smallint": v("200", int32(200))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar2": v("'a'", "a")},
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_smallint_edge": v("99999", int32(99999))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_tstz_offset": v("TIMESTAMP '2024-06-15 10:30:00-12:00'", arrow.Timestamp(time.Date(2024, 6, 15, 22, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_varchar2_special": v("'plain'", "plain")},
		},
	},
	{
		Key: "t4",
		IcebergRegex: "/{col_bigint,truncate[100]}/{col_timestamp,month}" +
			"/{col_tstz_offset,hour}",
		IcebergPartitions: map[int]int{1: 4},
		ParquetRegex: "/{col_bigint,null_col_bigint,}/{col_timestamp,null_col_timestamp,MM}" +
			"/{col_tstz_offset,null_col_tstz_offset,HH}",
		ParquetFolders: map[int]int{1: 4},
		Rows: []integration.PartitionRow{
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_tstz_offset": v("TIMESTAMP '2024-06-15 10:30:00-12:00'", arrow.Timestamp(time.Date(2024, 6, 15, 22, 30, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{col_timestamp,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_timestamp,null_col_timestamp,DD}",
		ParquetFolders:    map[int]int{1: 2},
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{col_timestamp,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_timestamp,null_col_timestamp,HH}",
		ParquetFolders:    map[int]int{1: 2},
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("TIMESTAMP '2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
		},
	},
}

// oracleTableOf finds the partition case of a table by its key.
func oracleTableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range oraclePartitionTables {
		if table.Key == key {
			return table
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// A seeded row must not carry the value the update sets in the cursor's fallback column (col_smallint, 321): the sync
// reads a row whose col_cursor is NULL, as the update leaves row 1, only when that column is above the saved cursor,
// and a seed at 321 would put the saved cursor there and skip row 1, and with it the column the update adds.
//
// The partition tables' rows are copies of row 1 (id 1), under the ids integration.SeedID and CopyID count from. The
// inserted and moved rows get a col_cursor above every earlier one, so the incremental sync, which reads the rows above
// its saved cursor, reads them too.
const (
	oracleRowKey      = "id"
	oracleCopyCursor  = 1000
	oracleMovedCursor = 3000
)

// executeOracleSeed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// source table.
func executeOracleSeed(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, tableKey, operation string) {
	t.Helper()
	table := oracleTableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	exec := func(format string, args ...any) {
		_, err := db.ExecContext(ctx, fmt.Sprintf(format, args...))
		require.NoErrorf(t, err, "%s failed on %s", operation, tableName)
	}
	// Oracle names are case-insensitive unquoted, so they are kept lowercase. A LONG column cannot be copied with
	// INSERT ... SELECT, so the copy leaves it out and sets it afterwards.
	var columns []string
	require.NoErrorf(t, db.SelectContext(ctx, &columns,
		"SELECT LOWER(column_name) FROM user_tab_columns WHERE table_name = UPPER(:1) AND data_type <> 'LONG' ORDER BY column_id", tableName),
		"failed to read the columns of %s", tableName)
	// copyRow inserts a copy of row from under the key to, with the columns of set replaced
	copyRow := func(from, to int64, set map[string]string) {
		selected := slices.Clone(columns)
		for i, column := range columns {
			if column == oracleRowKey {
				selected[i] = fmt.Sprint(to)
			} else if value, ok := set[column]; ok {
				selected[i] = value
			}
		}
		exec("INSERT INTO %[1]s (%[2]s) SELECT %[3]s FROM %[1]s WHERE %[4]s = %[5]d", tableName, strings.Join(columns, ", "), strings.Join(selected, ", "), oracleRowKey, from)
		exec("UPDATE %s SET col_long = 'long_val' WHERE %s = %d", tableName, oracleRowKey, to)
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
			exec("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), oracleRowKey, id)
		}
	case integration.SeedInsertOp:
		for i := range n {
			copyRow(integration.SeedID+int64(i), integration.CopyID+int64(i), map[string]string{"col_cursor": fmt.Sprint(oracleCopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches
			assignments := []string{fmt.Sprintf("col_cursor = %d", oracleMovedCursor+i)}
			for _, column := range table.Columns() {
				assignments = append(assignments, fmt.Sprintf("%[1]s = (SELECT %[1]s FROM %[2]s WHERE %[3]s = %[4]d)", column, tableName, oracleRowKey, integration.CopyID+int64((i+1)%n)))
			}
			exec("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), oracleRowKey, integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		exec("DELETE FROM %s WHERE %s IN (%d, %d)", tableName, oracleRowKey, integration.SeedID, integration.SeedID+int64(n))
	}
}
