package mssql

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

// mssqlPartitionTables lists the partition tables of the MSSQL suite, with the rows each holds (see
// integration.PartitionCase). A row sets one column to its updated value from updateCDCRow, which is another value than
// the base row's, so the row lands in another partition; the columns the update leaves alone and the datetime edge
// (whose update is year 9999) use values of their own, after 1970 and before year 2200, which keeps clear of the known
// writer limits on far and pre-epoch dates.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ.
var mssqlPartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{col_int,identity}/{col_bigint,identity}/{col_real,identity}" +
			"/{col_float,identity}/{col_cursor_decimal,identity}" +
			"/{col_bit,identity}/{col_varchar,identity}" +
			"/{col_datetime2,identity}/{col_decimal_38_0,bucket[4]}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_tinyint_edge,bucket[4]}" +
			"/{col_money_edge,identity}/{col_smallmoney_edge,bucket[4]}" +
			"/{col_float_max,identity}/{col_float_tiny,identity}" +
			"/{col_real_max,identity}" +
			"/{col_datetime_edge,bucket[4]}/{col_smalldt_edge,month}" +
			"/{col_dto_edge,identity}/{col_nvarchar_special,identity}" +
			"/{col_varchar_empty,identity}/{col_null_bigint,identity}" +
			"/{col_null_decimal,truncate[50]}/{col_null_nvarchar,bucket[8]}" +
			"/{col_null_datetime2,day}/{col_null_float,identity}",
		IcebergPartitions: map[int]int{1: 31},
		// Null rows: {col_null_bigint,,} names no default, so the writer names their folder itself,
		// default_col_null_bigint. The other null columns name a default of their own (null_<column>).
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_real,null_col_real,}/{col_float,null_col_float,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_bit,null_col_bit,}" +
			"/{col_varchar,null_col_varchar,}/{col_datetime2,null_col_datetime2,}" +
			"/{col_decimal_38_0,null_col_decimal_38_0,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_tinyint_edge,null_col_tinyint_edge,}/{col_money_edge,null_col_money_edge,}" +
			"/{col_smallmoney_edge,null_col_smallmoney_edge,}/{col_float_max,null_col_float_max,}" +
			"/{col_float_tiny,null_col_float_tiny,}/{col_real_max,null_col_real_max,}" +
			"/{col_datetime_edge,null_col_datetime_edge,}/{col_smalldt_edge,null_col_smalldt_edge,MM}" +
			"/{col_dto_edge,null_col_dto_edge,}/{col_nvarchar_special,null_col_nvarchar_special,}" +
			"/{col_varchar_empty,null_col_varchar_empty,}/{col_null_bigint,,}" +
			"/{col_null_decimal,null_col_null_decimal,}/{col_null_nvarchar,null_col_null_nvarchar,}" +
			"/{col_null_datetime2,null_col_null_datetime2,DD}/{col_null_float,null_col_null_float,}",
		ParquetFolders: map[int]int{1: 33},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("20", int64(20))},
			{"col_real": v("321.0", float32(321.0))},
			{"col_float": v("0.5", float64(0.5))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_bit": v("0", false)},
			{"col_varchar": v("'a'", "a")},
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"col_decimal_38_0": v("-99999999999999999999999999999999999999", testutils.Decimal("-99999999999999999999999999999999999999"))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_tinyint_edge": v("255", int32(255))},
			{"col_money_edge": v("922337203685477.5807", testutils.Decimal("922337203685477.5807"))},
			{"col_smallmoney_edge": v("214748.3647", testutils.Decimal("214748.3647"))},
			{"col_float_max": v("-1.7976931348623157E+308", float64(-1.7976931348623157e308))},
			{"col_float_tiny": v("-2.2250738585072014E-308", float64(-2.2250738585072014e-308))},
			{"col_real_max": v("-3.4028234E+38", float32(-3.4028234663852886e38))},
			{"col_datetime_edge": v("'2000-02-29 12:00:00.003'", arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 3000000, time.UTC).UnixMicro()))},
			{"col_smalldt_edge": v("'2079-06-06 23:59:00'", arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro()))},
			{"col_dto_edge": v("'2024-06-15 10:30:00 -14:00'", arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_nvarchar_special": v("N''", "")},
			{"col_varchar_empty": v("'x'", "x")},
			{"col_null_bigint": v("9223372036854775807", int64(9223372036854775807))},
			{"col_null_decimal": v("-1.5", testutils.Decimal("-1.5000000000"))},
			{"col_null_nvarchar": v("N'x'", "x")},
			{"col_null_datetime2": v("'2024-01-01 00:00:00'", arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_null_float": v("1.5", float64(1.5))},
		},
	},
	{
		Key: "t2",
		IcebergRegex: "/{col_int,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar,bucket[8]}" +
			"/{col_datetime2,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,bucket[8]}" +
			"/{col_tinyint_edge,truncate[10]}/{col_money_edge,bucket[4]}" +
			"/{col_smallmoney_edge,truncate[50]}/{col_datetime_edge,year}" +
			"/{col_smalldt_edge,day}/{col_dto_edge,bucket[4]}" +
			"/{col_nvarchar_special,bucket[8]}/{col_varchar_empty,bucket[8]}",
		IcebergPartitions: map[int]int{1: 16},
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar,null_col_varchar,}" +
			"/{col_datetime2,null_col_datetime2,}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_tinyint_edge,null_col_tinyint_edge,}/{col_money_edge,null_col_money_edge,}" +
			"/{col_smallmoney_edge,null_col_smallmoney_edge,}/{col_datetime_edge,null_col_datetime_edge,YYYY}" +
			"/{col_smalldt_edge,null_col_smalldt_edge,DD}/{col_dto_edge,null_col_dto_edge,}" +
			"/{col_nvarchar_special,null_col_nvarchar_special,}/{col_varchar_empty,null_col_varchar_empty,}",
		ParquetFolders: map[int]int{1: 21},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("20", int64(20))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar": v("'a'", "a")},
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_tinyint_edge": v("255", int32(255))},
			{"col_money_edge": v("922337203685477.5807", testutils.Decimal("922337203685477.5807"))},
			{"col_smallmoney_edge": v("214748.3647", testutils.Decimal("214748.3647"))},
			{"col_datetime_edge": v("'2000-02-29 12:00:00.003'", arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 3000000, time.UTC).UnixMicro()))},
			{"col_smalldt_edge": v("'2079-06-06 23:59:00'", arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro()))},
			{"col_dto_edge": v("'2024-06-15 10:30:00 -14:00'", arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_nvarchar_special": v("N''", "")},
			{"col_varchar_empty": v("'x'", "x")},
		},
	},
	{
		Key: "t3",
		IcebergRegex: "/{col_int,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar,truncate[3]}" +
			"/{col_datetime2,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,truncate[100]}" +
			"/{col_money_edge,truncate[50]}/{col_smalldt_edge,hour}" +
			"/{col_dto_edge,day}/{col_nvarchar_special,truncate[3]}" +
			"/{col_varchar_empty,truncate[3]}",
		IcebergPartitions: map[int]int{1: 18},
		ParquetRegex: "/{col_int,null_col_int,}/{col_bigint,null_col_bigint,}" +
			"/{col_cursor_decimal,null_col_cursor_decimal,}/{col_varchar,null_col_varchar,}" +
			"/{col_datetime2,null_col_datetime2,YYYY}/{col_smallint_edge,null_col_smallint_edge,}" +
			"/{col_int_edge,null_col_int_edge,}/{col_bigint_edge,null_col_bigint_edge,}" +
			"/{col_money_edge,null_col_money_edge,}/{col_smalldt_edge,null_col_smalldt_edge,HH}" +
			"/{col_dto_edge,null_col_dto_edge,DD}/{col_nvarchar_special,null_col_nvarchar_special,}" +
			"/{col_varchar_empty,null_col_varchar_empty,}",
		ParquetFolders: map[int]int{1: 18},
		Rows: []integration.PartitionRow{
			{"col_int": v("-1", int32(-1))},
			{"col_bigint": v("20", int64(20))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_varchar": v("'a'", "a")},
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"col_smallint_edge": v("32767", int32(32767))},
			{"col_int_edge": v("2147483647", int32(2147483647))},
			{"col_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_money_edge": v("922337203685477.5807", testutils.Decimal("922337203685477.5807"))},
			{"col_smalldt_edge": v("'2079-06-06 23:59:00'", arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro()))},
			{"col_dto_edge": v("'2024-06-15 10:30:00 -14:00'", arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro()))},
			{"col_nvarchar_special": v("N''", "")},
			{"col_varchar_empty": v("'x'", "x")},
		},
	},
	{
		Key: "t4",
		IcebergRegex: "/{col_bigint,truncate[100]}/{col_datetime2,month}" +
			"/{col_dto_edge,hour}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex: "/{col_bigint,null_col_bigint,}/{col_datetime2,null_col_datetime2,MM}" +
			"/{col_dto_edge,null_col_dto_edge,HH}",
		ParquetFolders: map[int]int{1: 4},
		Rows: []integration.PartitionRow{
			{"col_bigint": v("20", int64(20))},
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"col_dto_edge": v("'2024-06-15 10:30:00 -14:00'", arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{col_datetime2,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_datetime2,null_col_datetime2,DD}",
		ParquetFolders:    map[int]int{1: 1},
		Rows: []integration.PartitionRow{
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
		},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{col_datetime2,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{col_datetime2,null_col_datetime2,HH}",
		ParquetFolders:    map[int]int{1: 2},
		Rows: []integration.PartitionRow{
			{"col_datetime2": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
		},
	},
}

// mssqlTableOf finds the partition case of a table by its key.
func mssqlTableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range mssqlPartitionTables {
		if table.Key == key {
			return table
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// The partition tables' rows are copies of row 1 (id 1), under the ids integration.SeedID and CopyID count from. The
// inserted and moved rows get an id_cursor above every earlier one, so the incremental sync, which reads the rows above
// its saved cursor, reads them too.
const (
	mssqlRowKey      = "id"
	mssqlCopyCursor  = 1000
	mssqlMovedCursor = 3000
)

// executeMSSQLSeed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// source table.
func executeMSSQLSeed(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, tableKey, operation string) {
	t.Helper()
	table := mssqlTableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	exec := func(format string, args ...any) {
		_, err := db.ExecContext(ctx, fmt.Sprintf(format, args...))
		require.NoErrorf(t, err, "%s failed on %s", operation, tableName)
	}
	var columns []string
	require.NoErrorf(t, db.SelectContext(ctx, &columns,
		"SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(@p1) ORDER BY column_id", "dbo."+tableName),
		"failed to read the columns of %s", tableName)
	for i, column := range columns {
		columns[i] = "[" + column + "]"
	}
	// copyRow inserts a copy of row from under the key to, with the columns of set replaced. The key column is an
	// identity, so the batch switches IDENTITY_INSERT on for its own insert.
	copyRow := func(from, to int64, set map[string]string) {
		selected := slices.Clone(columns)
		for i, column := range columns {
			if column == "["+mssqlRowKey+"]" {
				selected[i] = fmt.Sprint(to)
			} else if value, ok := set[strings.Trim(column, "[]")]; ok {
				selected[i] = value
			}
		}
		exec("SET IDENTITY_INSERT dbo.%[1]s ON; INSERT INTO dbo.%[1]s (%[2]s) SELECT %[3]s FROM dbo.%[1]s WHERE %[4]s = %[5]d; SET IDENTITY_INSERT dbo.%[1]s OFF;",
			tableName, strings.Join(columns, ", "), strings.Join(selected, ", "), mssqlRowKey, from)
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
			exec("UPDATE dbo.%s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), mssqlRowKey, id)
		}
	case integration.SeedInsertOp:
		for i := range n {
			copyRow(integration.SeedID+int64(i), integration.CopyID+int64(i), map[string]string{"id_cursor": fmt.Sprint(mssqlCopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches
			assignments := []string{fmt.Sprintf("a.id_cursor = %d", mssqlMovedCursor+i)}
			for _, column := range table.Columns() {
				assignments = append(assignments, fmt.Sprintf("a.%[1]s = b.%[1]s", column))
			}
			exec("UPDATE a SET %[1]s FROM dbo.%[2]s a JOIN dbo.%[2]s b ON b.%[3]s = %[4]d WHERE a.%[3]s = %[5]d",
				strings.Join(assignments, ", "), tableName, mssqlRowKey, integration.CopyID+int64((i+1)%n), integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		exec("DELETE FROM dbo.%s WHERE %s IN (%d, %d)", tableName, mssqlRowKey, integration.SeedID, integration.SeedID+int64(n))
	}
}
