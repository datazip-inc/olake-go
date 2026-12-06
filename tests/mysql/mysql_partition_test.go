package mysql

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

// mysqlPartitionTables lists the partition tables of the MySQL suite, with the rows each holds (see
// integration.PartitionCase). A row sets one column to its updated value from seedColumns, which is another value than
// the base row's, so the row lands in another partition; the date and datetime edges and the zero-time columns use values
// of their own, after 1970 and before year 2200, which keeps clear of the known writer limits on far and pre-epoch dates.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ.
var mysqlPartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{id_integer,identity}/{id_bigint,identity}" +
			"/{price_float_max,identity}/{price_double,identity}" +
			"/{id_cursor_decimal,identity}/{name_varchar,identity}" +
			"/{created_timestamp,identity}/{data_varbinary,identity}" +
			"/{amount_decimal_9_2,bucket[4]}" +
			"/{amount_decimal_38_30,bucket[4]}/{id_tinyint_edge,identity}" +
			"/{id_mediumint_edge,truncate[10]}/{id_int_edge,identity}" +
			"/{id_int_unsigned_max,identity}" +
			"/{price_double_negzero,identity}" +
			"/{name_text_empty,identity}/{col_date_edge,identity}" +
			"/{col_datetime_edge,bucket[4]}" +
			"/{col_tinyblob,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_text,truncate[3]}/{col_null_datetime,day}" +
			"/{col_null_double,identity}/{col_null_blob,bucket[4]}" +
			"/{col_null_tinyint,truncate[10]}",
		IcebergPartitions: map[int]int{1: 28},
		// Null rows: {col_null_double,,} names no default, so the writer names their folder itself,
		// default_col_null_double. The other null columns name a default of their own (null_<column>).
		ParquetRegex: "/{id_integer,null_id_integer,}/{id_bigint,null_id_bigint,}" +
			"/{price_float_max,null_price_float_max,}/{price_double,null_price_double,}" +
			"/{id_cursor_decimal,null_id_cursor_decimal,}/{name_varchar,null_name_varchar,}" +
			"/{created_timestamp,null_created_timestamp,}/{data_varbinary,null_data_varbinary,}" +
			"/{amount_decimal_9_2,null_amount_decimal_9_2,}/{amount_decimal_38_30,null_amount_decimal_38_30,}" +
			"/{id_tinyint_edge,null_id_tinyint_edge,}/{id_mediumint_edge,null_id_mediumint_edge,}" +
			"/{id_int_edge,null_id_int_edge,}/{id_int_unsigned_max,null_id_int_unsigned_max,}" +
			"/{price_double_negzero,null_price_double_negzero,}/{name_text_empty,null_name_text_empty,}" +
			"/{col_date_edge,null_col_date_edge,}/{col_datetime_edge,null_col_datetime_edge,}" +
			"/{col_tinyblob,null_col_tinyblob,}/{col_null_decimal,null_col_null_decimal,}" +
			"/{col_null_text,null_col_null_text,}/{col_null_datetime,null_col_null_datetime,DD}" +
			"/{col_null_double,,}/{col_null_blob,null_col_null_blob,}" +
			"/{col_null_tinyint,null_col_null_tinyint,}",
		ParquetFolders: map[int]int{1: 30},
		Rows: []integration.PartitionRow{
			{"id_integer": v("202", int32(202))},
			{"id_bigint": v("987654321098765", int64(987654321098765))},
			{"price_float_max": v("-3.4e38", float32(-3.4e38))},
			{"price_double": v("654.321", float64(654.321))},
			{"id_cursor_decimal": v("9", nil)},
			{"name_varchar": v("'updated varchar'", "updated varchar")},
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"data_varbinary": v("X'0102FF0000'", []byte{0x01, 0x02, 0xff, 0x00, 0x00})},
			{"amount_decimal_9_2": v("1234567.89", testutils.Decimal("1234567.89"))},
			{"amount_decimal_38_30": v("87654321.098765432109876543210987654321", testutils.Decimal("87654321.098765432109876543210987654321"))},
			{"id_tinyint_edge": v("127", int32(127))},
			{"id_mediumint_edge": v("8388607", int32(8388607))},
			{"id_int_edge": v("2147483647", int32(2147483647))},
			{"id_int_unsigned_max": v("4294967294", int64(4294967294))},
			{"price_double_negzero": v("1.5", float64(1.5))},
			{"name_text_empty": v("'x'", "x")},
			{"col_date_edge": v("'2000-02-29'", arrow.Timestamp(time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_datetime_edge": v("'2000-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2000, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_tinyblob": v(`X'FE02'`, []byte{0xfe, 0x02})},
			{"col_null_decimal": v("-1.5", testutils.Decimal("-1.5000"))},
			{"col_null_text": v(`''`, "")},
			{"col_null_datetime": v(`'2024-01-01 00:00:00'`, arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_null_double": v("1.5", float64(1.5))},
			{"col_null_blob": v(`X'00'`, []byte{0x00})},
			{"col_null_tinyint": v("127", int32(127))},
		},
	},
	{
		Key: "t2",
		IcebergRegex: "/{id_integer,bucket[4]}/{id_bigint,bucket[4]}" +
			"/{id_cursor_decimal,bucket[4]}/{name_varchar,bucket[8]}" +
			"/{created_timestamp,bucket[4]}/{data_varbinary,bucket[4]}" +
			"/{data_fixed_binary,bucket[4]}/{id_tinyint_edge,bucket[4]}" +
			"/{id_int_edge,bucket[4]}/{id_bigint_edge,bucket[8]}" +
			"/{id_int_unsigned_max,bucket[8]}" +
			"/{id_bigint_unsigned_max,bucket[8]}/{col_decimal_neg,bucket[4]}" +
			"/{name_text_special,bucket[8]}/{name_text_empty,bucket[8]}" +
			"/{col_date_edge,year}/{col_datetime_edge,month}" +
			"/{col_timestamp_edge,day}/{col_tinyblob,bucket[4]}",
		IcebergPartitions: map[int]int{1: 21},
		ParquetRegex: "/{id_integer,null_id_integer,}/{id_bigint,null_id_bigint,}" +
			"/{id_cursor_decimal,null_id_cursor_decimal,}/{name_varchar,null_name_varchar,}" +
			"/{created_timestamp,null_created_timestamp,}/{data_varbinary,null_data_varbinary,}" +
			"/{data_fixed_binary,null_data_fixed_binary,}/{id_tinyint_edge,null_id_tinyint_edge,}" +
			"/{id_int_edge,null_id_int_edge,}/{id_bigint_edge,null_id_bigint_edge,}" +
			"/{id_int_unsigned_max,null_id_int_unsigned_max,}/{id_bigint_unsigned_max,null_id_bigint_unsigned_max,}" +
			"/{col_decimal_neg,null_col_decimal_neg,}/{name_text_special,null_name_text_special,}" +
			"/{name_text_empty,null_name_text_empty,}/{col_date_edge,null_col_date_edge,YYYY}" +
			"/{col_datetime_edge,null_col_datetime_edge,MM}/{col_timestamp_edge,null_col_timestamp_edge,DD}" +
			"/{col_tinyblob,null_col_tinyblob,}",
		ParquetFolders: map[int]int{1: 24},
		Rows: []integration.PartitionRow{
			{"id_integer": v("202", int32(202))},
			{"id_bigint": v("987654321098765", int64(987654321098765))},
			{"id_cursor_decimal": v("9", nil)},
			{"name_varchar": v("'updated varchar'", "updated varchar")},
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"data_varbinary": v("X'0102FF0000'", []byte{0x01, 0x02, 0xff, 0x00, 0x00})},
			{"data_fixed_binary": v("X'FFFE'", []byte{0xff, 0xfe, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})},
			{"id_tinyint_edge": v("127", int32(127))},
			{"id_int_edge": v("2147483647", int32(2147483647))},
			{"id_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"id_int_unsigned_max": v("4294967294", int64(4294967294))},
			{"id_bigint_unsigned_max": v("18446744073709551614", int64(-2))},
			{"col_decimal_neg": v("0.0001", testutils.Decimal("0.0001"))},
			{"name_text_special": v(`''`, "")},
			{"name_text_empty": v("'x'", "x")},
			{"col_date_edge": v("'2000-02-29'", arrow.Timestamp(time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_datetime_edge": v("'2000-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2000, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_timestamp_edge": v(`'2038-01-19 03:14:07.999999'`, arrow.Timestamp(time.Date(2038, 1, 19, 3, 14, 7, 999999000, time.UTC).UnixMicro()))},
			{"col_tinyblob": v(`X'FE02'`, []byte{0xfe, 0x02})},
		},
	},
	{
		Key: "t3",
		IcebergRegex: "/{id_integer,truncate[10]}/{id_bigint,bucket[8]}" +
			"/{id_cursor_decimal,truncate[50]}/{name_varchar,truncate[3]}" +
			"/{created_timestamp,year}/{data_varbinary,truncate[2]}" +
			"/{id_tinyint_edge,truncate[10]}/{id_int_edge,truncate[10]}" +
			"/{id_bigint_edge,truncate[100]}" +
			"/{id_int_unsigned_max,truncate[100]}" +
			"/{id_bigint_unsigned_max,truncate[100]}" +
			"/{name_text_special,truncate[3]}/{name_text_empty,truncate[3]}" +
			"/{col_timestamp_edge,hour}/{col_tinyblob,truncate[2]}",
		IcebergPartitions: map[int]int{1: 18},
		ParquetRegex: "/{id_integer,null_id_integer,}/{id_bigint,null_id_bigint,}" +
			"/{id_cursor_decimal,null_id_cursor_decimal,}/{name_varchar,null_name_varchar,}" +
			"/{created_timestamp,null_created_timestamp,YYYY}/{data_varbinary,null_data_varbinary,}" +
			"/{id_tinyint_edge,null_id_tinyint_edge,}/{id_int_edge,null_id_int_edge,}" +
			"/{id_bigint_edge,null_id_bigint_edge,}/{id_int_unsigned_max,null_id_int_unsigned_max,}" +
			"/{id_bigint_unsigned_max,null_id_bigint_unsigned_max,}/{name_text_special,null_name_text_special,}" +
			"/{name_text_empty,null_name_text_empty,}/{col_timestamp_edge,null_col_timestamp_edge,HH}" +
			"/{col_tinyblob,null_col_tinyblob,}",
		ParquetFolders: map[int]int{1: 20},
		Rows: []integration.PartitionRow{
			{"id_integer": v("202", int32(202))},
			{"id_bigint": v("987654321098765", int64(987654321098765))},
			{"id_cursor_decimal": v("9", nil)},
			{"name_varchar": v("'updated varchar'", "updated varchar")},
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"data_varbinary": v("X'0102FF0000'", []byte{0x01, 0x02, 0xff, 0x00, 0x00})},
			{"id_tinyint_edge": v("127", int32(127))},
			{"id_int_edge": v("2147483647", int32(2147483647))},
			{"id_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"id_int_unsigned_max": v("4294967294", int64(4294967294))},
			{"id_bigint_unsigned_max": v("18446744073709551614", int64(-2))},
			{"name_text_special": v(`''`, "")},
			{"name_text_empty": v("'x'", "x")},
			{"col_timestamp_edge": v(`'2038-01-19 03:14:07.999999'`, arrow.Timestamp(time.Date(2038, 1, 19, 3, 14, 7, 999999000, time.UTC).UnixMicro()))},
			{"col_tinyblob": v(`X'FE02'`, []byte{0xfe, 0x02})},
		},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{id_bigint,truncate[100]}/{created_timestamp,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{id_bigint,null_id_bigint,}/{created_timestamp,null_created_timestamp,MM}",
		ParquetFolders:    map[int]int{1: 3},
		Rows: []integration.PartitionRow{
			{"id_bigint": v("987654321098765", int64(987654321098765))},
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
		},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{created_timestamp,day}/{name_text_special,identity}/{id_bigint_unsigned_max,identity}/{data_fixed_binary,identity}",
		IcebergPartitions: map[int]int{1: 5},
		ParquetRegex: "/{created_timestamp,null_created_timestamp,DD}/{name_text_special,null_name_text_special,}" +
			"/{id_bigint_unsigned_max,null_id_bigint_unsigned_max,}/{data_fixed_binary,null_data_fixed_binary,}",
		ParquetFolders: map[int]int{1: 4},
		Rows: []integration.PartitionRow{
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"name_text_special": v(`''`, "")},
			{"id_bigint_unsigned_max": v("18446744073709551614", int64(-2))},
			{"data_fixed_binary": v("X'FFFE'", []byte{0xff, 0xfe, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})},
		},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{created_timestamp,hour}/{price_double_max,identity}/{price_double_tiny,identity}/{col_decimal_neg,identity}/{id_bigint_edge,identity}/{col_timestamp_edge,identity}",
		IcebergPartitions: map[int]int{1: 7},
		ParquetRegex: "/{created_timestamp,null_created_timestamp,HH}/{price_double_max,null_price_double_max,}" +
			"/{price_double_tiny,null_price_double_tiny,}/{col_decimal_neg,null_col_decimal_neg,}" +
			"/{id_bigint_edge,null_id_bigint_edge,}/{col_timestamp_edge,null_col_timestamp_edge,}",
		ParquetFolders: map[int]int{1: 7},
		Rows: []integration.PartitionRow{
			{"created_timestamp": v("'2024-07-01 15:30:00.573605'", arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano()/int64(time.Microsecond)))},
			{"price_double_max": v("-1.7976931348623157e308", float64(-1.7976931348623157e308))},
			{"price_double_tiny": v("-2.2250738585072014e-308", float64(-2.2250738585072014e-308))},
			{"col_decimal_neg": v("0.0001", testutils.Decimal("0.0001"))},
			{"id_bigint_edge": v("9223372036854775807", int64(9223372036854775807))},
			{"col_timestamp_edge": v(`'2038-01-19 03:14:07.999999'`, arrow.Timestamp(time.Date(2038, 1, 19, 3, 14, 7, 999999000, time.UTC).UnixMicro()))},
		},
	},
}

// mysqlTableOf finds the partition case of a table by its key.
func mysqlTableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range mysqlPartitionTables {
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
	mysqlRowKey      = "id"
	mysqlCopyCursor  = 1000
	mysqlMovedCursor = 3000
)

// executeMySQLSeed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// source table.
func executeMySQLSeed(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, tableKey, operation string) {
	t.Helper()
	table := mysqlTableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	exec := func(format string, args ...any) {
		_, err := db.ExecContext(ctx, fmt.Sprintf(format, args...))
		require.NoErrorf(t, err, "%s failed on %s", operation, tableName)
	}
	var columns []string
	require.NoErrorf(t, db.SelectContext(ctx, &columns,
		"SELECT column_name FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position", tableName),
		"failed to read the columns of %s", tableName)
	for i, column := range columns {
		columns[i] = "`" + column + "`"
	}
	// copyRow inserts a copy of row from under the key to, with the columns of set replaced
	copyRow := func(from, to int64, set map[string]string) {
		selected := slices.Clone(columns)
		for i, column := range columns {
			if column == "`"+mysqlRowKey+"`" {
				selected[i] = fmt.Sprint(to)
			} else if value, ok := set[strings.Trim(column, "`")]; ok {
				selected[i] = value
			}
		}
		exec("INSERT INTO %[1]s (%[2]s) SELECT %[3]s FROM %[1]s WHERE %[4]s = %[5]d", tableName, strings.Join(columns, ", "), strings.Join(selected, ", "), mysqlRowKey, from)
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
			exec("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), mysqlRowKey, id)
		}
	case integration.SeedInsertOp:
		for i := range n {
			copyRow(integration.SeedID+int64(i), integration.CopyID+int64(i), map[string]string{"id_cursor": fmt.Sprint(mysqlCopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches; MySQL cannot read the table it updates in
			// a subquery, so the copy is joined in
			assignments := []string{fmt.Sprintf("a.id_cursor = %d", mysqlMovedCursor+i)}
			for _, column := range table.Columns() {
				assignments = append(assignments, fmt.Sprintf("a.%[1]s = b.%[1]s", column))
			}
			exec("UPDATE %[1]s a JOIN %[1]s b ON b.%[2]s = %[3]d SET %[4]s WHERE a.%[2]s = %[5]d",
				tableName, mysqlRowKey, integration.CopyID+int64((i+1)%n), strings.Join(assignments, ", "), integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		exec("DELETE FROM %s WHERE %s IN (%d, %d)", tableName, mysqlRowKey, integration.SeedID, integration.SeedID+int64(n))
	}
}
