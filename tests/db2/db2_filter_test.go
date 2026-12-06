package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// db2FilterRowCount is the rows a destination holds per source operation when a filter keeps what the seed makes pass:
// 5 seeded rows, the incremental insert of row 6, and the update of row 1. A case that says otherwise sets its own ExpectedRowCount.
var db2FilterRowCount = map[string]int{"": 5, "insert": 1, "update": 1}

// db2FilterCases lists the filter tables of the DB2 suite.
// A filter holds at most 2 conditions, so each table filters on two columns. Every table is a clone of the first table
// (same schema, same rows, same default operations), so each filter keeps the seeded rows and the updated row and
// drops the row the first table's seed filters out. Together the tables use one operator on each datatype.
var db2FilterCases = []integration.FilterCase{
	{
		// int >= and double <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_INT", "operator": ">=", "value": 10},
				{"column": "COL_DOUBLE", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// timestamp > (UTC) and <= (offset)
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "COL_TIMESTAMP", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// bigint = or string =
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_BIGINT", "operator": "=", "value": 12345678901234},
				{"column": "COL_VARCHAR", "operator": "=", "value": "varchar_val"}
			]
		}`,
	},
	{
		// bool = or int >=
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_BOOL", "operator": "=", "value": true},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// decimal >= and real <; the filtered rows fail the real (seeded 500234.0) or the decimal (seeded 50.123)
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DECIMAL", "operator": ">=", "value": 100},
				{"column": "COL_REAL", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// smallint >= and char(10) !=
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_SMALLINT", "operator": ">=", "value": 100},
				{"column": "COL_CHARACTER", "operator": "!=", "value": "filtered"}
			]
		}`,
	},
	{
		// char(1) = and bigint >=; the filtered row keeps the bigint, so only the char drops it
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_CHAR", "operator": "=", "value": "c"},
				{"column": "COL_BIGINT", "operator": ">=", "value": 100}
			]
		}`,
	},
	{
		// date >= (a DATE column against a TIMESTAMP literal)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DATE", "operator": ">=", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// decfloat >= and real <
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DECFLOAT", "operator": ">=", "value": 100},
				{"column": "COL_REAL", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// IS NULL on a column that stays null
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_NULL_STAY", "operator": "=", "value": null},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// IS NOT NULL on either column: the seed fills col_val_to_null_ts, the update fills col_null_ts, and the filtered row fills neither
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_VAL_TO_NULL_TS", "operator": "!=", "value": null},
				{"column": "COL_NULL_TS", "operator": "!=", "value": null}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_VARCHAR", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// an empty-string bound (!= keeps every seeded row)
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_VARCHAR", "operator": "!=", "value": ""},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t14",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_BIGINT", "operator": "!=", "value": 9007199254740993},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t15",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": ">", "value": "2023-01-01T12:00:00.573+00:00"},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// the seeded rows pass; the update moves row 1 out of the filter, so the update sync writes no row
		Key: "t16",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DECIMAL", "operator": "<", "value": 1000},
				{"column": "COL_INT", "operator": ">=", "value": 10}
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
				{"column": "COL_DECIMAL", "operator": ">=", "value": 1000000},
				{"column": "COL_INT", "operator": ">=", "value": 10}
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
				{"column": "COL_CURSOR", "operator": ">=", "value": 3},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 3, "insert": 1, "update": 0},
	},
}

// TestDB2FilterSync runs the common sync over the first table and every filter table. The partition regex and
// excluded column are the first table's.
func TestDB2FilterSync(t *testing.T) {
	t.Parallel()
	cfg := db2SyncConfig(t)
	base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
	cfg.TestFilterTablesSync(t, integration.FilterTables(base, db2FilterCases, db2FilterRowCount))
}
