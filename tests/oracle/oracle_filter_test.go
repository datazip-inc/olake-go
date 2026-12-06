package oracle

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// oracleFilterRowCount is the rows a destination holds per source operation when a filter keeps what the seed makes pass:
// 5 seeded rows, the incremental insert of row 6, and the update of row 1. A case that says otherwise sets its own ExpectedRowCount.
var oracleFilterRowCount = map[string]int{"": 5, "insert": 1, "update": 1}

// oracleFilterCases lists the filter tables of the Oracle suite (it has no boolean column).
// A filter holds at most 2 conditions, so each table filters on two columns. Every table is a clone of the first table
// (same schema, same rows, same default operations), so each filter keeps the seeded rows and the updated row and
// drops the row the first table's seed filters out. Together the tables use one operator on each datatype.
var oracleFilterCases = []integration.FilterCase{
	{
		// int >= and double <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_INT", "operator": ">=", "value": 10},
				{"column": "COL_DOUBLE_PRECISION", "operator": "<", "value": 1000}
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
				{"column": "COL_BIGINT", "operator": "=", "value": 123456789012345},
				{"column": "COL_VARCHAR2", "operator": "=", "value": "varchar_val"}
			]
		}`,
	},
	{
		// decimal >= and float <; the filtered rows fail the float (seeded 500234.0 or 50.0) or the decimal (seeded 50.123)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DECIMAL", "operator": ">=", "value": 100},
				{"column": "COL_FLOAT", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// integer >= and char(1) =
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_INTEGER", "operator": ">=", "value": 100},
				{"column": "COL_CHAR", "operator": "=", "value": "c"}
			]
		}`,
	},
	{
		// number >= and char !=
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_NUMBER_ROUNDED", "operator": ">=", "value": 100},
				{"column": "COL_CHARACTER", "operator": "!=", "value": "filtered"}
			]
		}`,
	},
	{
		// date >= and timestamp with time zone >
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_DATE", "operator": ">=", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "COL_TIMESTAMPTZ", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"}
			]
		}`,
	},
	{
		// IS NULL on a column that stays null
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_NULL_STAY", "operator": "=", "value": null},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// IS NOT NULL on a column the filtered row also fills; the int drops it
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_VARCHAR2", "operator": "!=", "value": null},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_VARCHAR2", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "COL_INT", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t11",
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
		Key: "t12",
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
		Key: "t13",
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
		Key: "t14",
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
		Key: "t15",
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

// TestOracleFilterSync runs the common sync over the first table and every filter table. The partition regex and
// excluded column are the first table's.
func TestOracleFilterSync(t *testing.T) {
	t.Parallel()
	cfg := oracleSyncConfig(t)
	base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
	cfg.TestFilterTablesSync(t, integration.FilterTables(base, oracleFilterCases, oracleFilterRowCount))
}
