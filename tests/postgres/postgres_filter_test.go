package postgres

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// postgresFilterRowCount is the rows a destination holds per source operation when a filter keeps what the seed makes pass:
// 5 seeded rows, the CDC or incremental insert of row 6, and the update of row 1. A case that says otherwise sets its own ExpectedRowCount.
var postgresFilterRowCount = map[string]int{"": 5, "insert": 1, "update": 1}

// postgresFilterCases lists the filter tables of the Postgres suite.
// A filter holds at most 2 conditions, so each table filters on two columns. Every table is a clone of the first table
// (same schema, same rows, same default operations), so each filter keeps the seeded rows and the updated row and
// drops the row the first table's seed filters out. Together the tables use one operator on each datatype.
var postgresFilterCases = []integration.FilterCase{
	{
		// int >= and double <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10},
				{"column": "col_double_precision", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// timestamp > (UTC) and <= (offset)
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_timestamp", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "col_timestamp", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// bigint = or string =; the update moves the row from the first to the second
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bigint", "operator": "=", "value": 123456789012345},
				{"column": "col_text", "operator": "=", "value": "updated text"}
			]
		}`,
	},
	{
		// bool = or int >=; the update moves the row from the first to the second
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bool", "operator": "=", "value": true},
				{"column": "col_integer", "operator": ">=", "value": 54321}
			]
		}`,
	},
	{
		// smallint >= and real <
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_int2", "operator": ">=", "value": 100},
				{"column": "col_float4", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// decimal >= and real <; the filtered rows fail the real (seeded 500234.0) or the decimal (seeded 50.123)
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": ">=", "value": 100},
				{"column": "col_real", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// char(1) != and numeric >=; the filtered row keeps the numeric, so only the char drops it
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_char", "operator": "!=", "value": "x"},
				{"column": "col_numeric", "operator": ">=", "value": 100}
			]
		}`,
	},
	{
		// date >= (a DATE column against an ISO timestamp)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_date", "operator": ">=", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// timestamptz > (UTC) and <= (offset)
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_timestamptz", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "col_timestamptz", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// IS NULL on a column that stays null (the standard rows leave col_null_stay null before and after the update)
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_null_stay", "operator": "=", "value": null},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// IS NOT NULL on a column the filtered row also fills; the int drops it
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_text", "operator": "!=", "value": null},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_text", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// an empty-string bound (!= keeps every seeded row)
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_text", "operator": "!=", "value": ""},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t14",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_bigint", "operator": "!=", "value": 9007199254740993},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t15",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_timestamp", "operator": ">", "value": "2023-01-01T12:00:00.573+00:00"},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// the seeded rows pass; the update moves row 1 out of the filter, so the update sync writes no row
		Key: "t16",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10},
				{"column": "col_double_precision", "operator": "<", "value": 500}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// no seeded row passes; the update moves row 1 into the filter, so only the update sync writes a row
		Key: "t17",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 50000},
				{"column": "col_double_precision", "operator": ">=", "value": 500}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "insert": 0, "update": 1},
	},
	{
		// a filter on the stream's cursor column: only cursors 3, 4 and 5 are seeded rows that pass, row 6 passes, and the update sets the cursor to NULL
		Key: "t18",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_cursor", "operator": ">=", "value": 3},
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 3, "insert": 1, "update": 0},
	},
}

// TestPostgresFilterSync runs the common sync over the first table and every filter table. The partition regex and
// excluded column are the first table's.
func TestPostgresFilterSync(t *testing.T) {
	t.Parallel()
	cfg := postgresSyncConfig(t)
	base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
	cfg.TestFilterTablesSync(t, integration.FilterTables(base, postgresFilterCases, postgresFilterRowCount))
}
