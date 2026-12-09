package postgres

import (
	"context"
	"fmt"
	"maps"
	"math"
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

// postgresPartitionTables lists the partition tables of the Postgres suite, with the rows each holds (see
// integration.PartitionCase).
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ. Every seeded value stays inside the table's filter (col_timestamp from 2022-07-01,
// col_double_precision under 239834.89), after 1970 and before year 2200, so a mismatch is a transform that differs
// from Iceberg's and not a known writer limit on far or pre-epoch dates. No value is longer than the base row's, which
// keeps the partition path under MinIO's 1024 byte key limit. col_text_special and col_numeric_38 are partitioned on in
// t5 and not t1: with them t1's data file paths pass 1024 bytes on a macOS checkout (the MinIO volume is a bind mount,
// and macOS refuses paths past 1024 bytes), so Spark cannot read the files.
var postgresPartitionTables = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{col_integer,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_bool,identity}" +
			"/{col_timestamp,identity}/{col_text,identity}" +
			"/{col_character_varying,identity}" +
			"/{col_int2_edge,identity}/{col_int4_edge,identity}" +
			"/{col_int8_edge,identity}/{col_float8_max,identity}" +
			"/{col_float8_tiny,identity}/{col_float8_negzero,identity}" +
			"/{col_float_nan,identity}/{col_float_inf,identity}" +
			"/{col_float4_max,identity}/{col_text_empty,identity}" +
			"/{col_tstz_offset,identity}" +
			"/{col_null_bigint,identity}/{col_null_text,bucket[8]}" +
			"/{col_null_ts,day}/{col_null_numeric,truncate[50]}" +
			"/{col_null_double,identity}/{col_bool_null,identity}" +
			"/{col_null_stay,truncate[10]}",
		Rows: []integration.PartitionRow{
			{"col_integer": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_real": v("0.5", float32(0.5))},
			{"col_double_precision": v("0.5", 0.5)},
			{"col_cursor_decimal": v("9", nil)},
			{"col_bool": v("FALSE", false)},
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_text": v("'abcdef'", "abcdef")},
			{"col_character_varying": v("'a'", "a")},
			{"col_int2_edge": v("32767", int32(32767))},
			{"col_int4_edge": v("2147483647", int32(2147483647))},
			{"col_int8_edge": v("9223372036854775807", int64(math.MaxInt64))},
			{"col_float8_max": v("'-1.7976931348623157e308'", -math.MaxFloat64)},
			{"col_float8_tiny": v("'2.2250738585072014e-308'", 2.2250738585072014e-308)},
			{"col_float8_negzero": v("1.5", 1.5)},
			{"col_float_nan": v("1.5", 1.5)},
			{"col_float_inf": v("'-Infinity'", math.Inf(-1))},
			{"col_float4_max": v("'-3.4028235e38'", float32(-3.4028234663852886e38))},
			{"col_text_empty": v("'x'", "x")},
			{"col_tstz_offset": v("'2025-01-01 00:00:00+00'", arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
			{"col_null_bigint": v("5", int64(5))},
			{"col_null_text": v("'abc'", "abc")},
			{"col_null_ts": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_null_numeric": v("123.4567", testutils.Decimal("123.4567"))},
			{"col_null_double": v("1.5", 1.5)},
			{"col_bool_null": v("TRUE", true)},
			{"col_null_stay": v("25", int32(25))},
		},
	},
	{
		Key: "t2",
		Regex: "/{col_integer,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_timestamp,bucket[4]}" +
			"/{col_text,bucket[8]}/{col_numeric_38,bucket[4]}" +
			"/{col_int2_edge,bucket[4]}/{col_int4_edge,bucket[4]}" +
			"/{col_int8_edge,bucket[8]}/{col_text_empty,bucket[8]}" +
			"/{col_tstz_offset,bucket[4]}",
		Rows: []integration.PartitionRow{
			{"col_integer": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_text": v("'abcdef'", "abcdef")},
			{"col_numeric_38": v("0", testutils.Decimal("0"))},
			{"col_int2_edge": v("32767", int32(32767))},
			{"col_int4_edge": v("2147483647", int32(2147483647))},
			{"col_int8_edge": v("9223372036854775807", int64(math.MaxInt64))},
			{"col_text_empty": v("'x'", "x")},
			{"col_tstz_offset": v("'2025-01-01 00:00:00+00'", arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key: "t3",
		Regex: "/{col_integer,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_timestamp,year}" +
			"/{col_text,truncate[3]}/{col_int2_edge,truncate[10]}" +
			"/{col_int4_edge,truncate[10]}/{col_int8_edge,truncate[100]}" +
			"/{col_text_empty,truncate[3]}/{col_text_special,bucket[8]}" +
			"/{col_tstz_offset,day}",
		Rows: []integration.PartitionRow{
			{"col_integer": v("-1", int32(-1))},
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_cursor_decimal": v("9", nil)},
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_text": v("'abcdef'", "abcdef")},
			{"col_int2_edge": v("32767", int32(32767))},
			{"col_int4_edge": v("2147483647", int32(2147483647))},
			{"col_int8_edge": v("9223372036854775807", int64(math.MaxInt64))},
			{"col_text_empty": v("'x'", "x")},
			{"col_text_special": v("'plain'", "plain")},
			{"col_tstz_offset": v("'2025-01-01 00:00:00+00'", arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key: "t4",
		Regex: "/{col_bigint,truncate[100]}/{col_timestamp,month}" +
			"/{col_text_special,truncate[3]}/{col_tstz_offset,hour}",
		Rows: []integration.PartitionRow{
			{"col_bigint": v("-123456789", int64(-123456789))},
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_text_special": v("'plain'", "plain")},
			{"col_tstz_offset": v("'2025-01-01 00:00:00+00'", arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))},
		},
	},
	{
		Key:   "t5",
		Regex: "/{col_timestamp,day}/{col_text_special,identity}/{col_numeric_38,identity}",
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
			{"col_text_special": v("'plain'", "plain")},
			{"col_numeric_38": v("0", testutils.Decimal("0"))},
		},
	},
	{
		Key:   "t6",
		Regex: "/{col_timestamp,hour}",
		Rows: []integration.PartitionRow{
			{"col_timestamp": v("'2024-02-29 23:59:59.999999'", arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro()))},
		},
	},
}

// postgresTableOf finds the partition case of a table by its key.
func postgresTableOf(t *testing.T, key string) integration.PartitionCase {
	t.Helper()
	for _, table := range postgresPartitionTables {
		if table.Key == key {
			return table
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// The partition tables' rows are copies of row 1 (col_bigserial 1), under the ids integration.SeedID and CopyID count
// from. The inserted and moved rows get a col_cursor above every earlier one, so the incremental sync, which reads the
// rows above its saved cursor, reads them too.
const (
	postgresRowKey      = "col_bigserial"
	postgresCopyCursor  = 1000
	postgresMovedCursor = 3000
)

// executePostgresSeed runs one of the partition tables' own operations (integration.SeedAddOp and the others) on its
// source table.
func executePostgresSeed(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, tableKey, operation string) {
	t.Helper()
	table := postgresTableOf(t, tableKey)
	rows, n := table.SeedRows(), len(table.Rows)
	exec := func(format string, args ...any) {
		_, err := db.ExecContext(ctx, fmt.Sprintf(format, args...))
		require.NoErrorf(t, err, "%s failed on %s", operation, tableName)
	}
	var columns []string
	require.NoErrorf(t, db.SelectContext(ctx, &columns, fmt.Sprintf(
		"SELECT quote_ident(attname) FROM pg_attribute WHERE attrelid = '%s'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", tableName)),
		"failed to read the columns of %s", tableName)
	// copyRow inserts a copy of row from under the key to, with the columns of set replaced
	copyRow := func(from, to int64, set map[string]string) {
		selected := slices.Clone(columns)
		for i, column := range columns {
			if column == postgresRowKey {
				selected[i] = fmt.Sprint(to)
			} else if value, ok := set[column]; ok {
				selected[i] = value
			}
		}
		exec("INSERT INTO %[1]s (%[2]s) SELECT %[3]s FROM %[1]s WHERE %[4]s = %[5]d", tableName, strings.Join(columns, ", "), strings.Join(selected, ", "), postgresRowKey, from)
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
			exec("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), postgresRowKey, id)
		}
	case integration.SeedInsertOp:
		for i := range n {
			copyRow(integration.SeedID+int64(i), integration.CopyID+int64(i), map[string]string{"col_cursor": fmt.Sprint(postgresCopyCursor + i)})
		}
	case integration.SeedUpdateOp:
		for i := range n {
			// the next row's values come from its copy, which no update touches
			assignments := []string{fmt.Sprintf("col_cursor = %d", postgresMovedCursor+i)}
			for _, column := range table.Columns() {
				assignments = append(assignments, fmt.Sprintf("%[1]s = (SELECT %[1]s FROM %[2]s WHERE %[3]s = %[4]d)", column, tableName, postgresRowKey, integration.CopyID+int64((i+1)%n)))
			}
			exec("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), postgresRowKey, integration.SeedID+int64(i))
		}
	case integration.SeedDeleteOp:
		exec("DELETE FROM %s WHERE %s IN (%d, %d)", tableName, postgresRowKey, integration.SeedID, integration.SeedID+int64(n))
	}
}

// postgresPartitionSettings is the filter and excluded column every partition table is selected with (the partition regex is
// each case's own). They are the settings the removed second default table carried.
var postgresPartitionSettings = testutils.StreamSettings{
	ExcludedColumns: []string{"excludedcolumn"},
	FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "col_double_precision",
					"operator": "<",
					"value": 239834.89
				},
				{
					"column": "col_timestamp",
					"operator": ">=",
					"value": "2022-07-01T15:30:00.000+00:00"
				}
			]
		}`,
}
