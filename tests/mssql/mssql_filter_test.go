package mssql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// mssqlFilterRowCount is the rows a destination holds per source operation when a filter keeps what the seed makes pass:
// 5 seeded rows, the insert of row 6, and the update of row 1. A case that says otherwise sets its own ExpectedRowCount.
var mssqlFilterRowCount = map[string]int{"": 5, "insert": 1, "update": 1}

// mssqlFilterCases lists the filter tables of the MSSQL suite. The seed's filtered row differs from the seeded rows in
// col_decimal only, so every filter bounds col_decimal and joins it with the column under test by And.
// A filter holds at most 2 conditions, so each table filters on two columns. Every table is a clone of the first table
// (same schema, same rows, same default operations), so each filter keeps the seeded rows and the updated row and
// drops the row the first table's seed filters out. Together the tables use one operator on each datatype.
var mssqlFilterCases = []integration.FilterCase{
	{
		// bigint >=
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_bigint", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// timestamp <= (offset)
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_datetime2", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// string !=
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_varchar", "operator": "!=", "value": "filtered_val"}
			]
		}`,
	},
	{
		// double <
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_float", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// smallint >=
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_smallint", "operator": ">=", "value": 1}
			]
		}`,
	},
	{
		// numeric >=
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_numeric", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// real <
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_real", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// nvarchar !=
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_nvarchar", "operator": "!=", "value": "filtered_val"}
			]
		}`,
	},
	{
		// datetimeoffset >
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_datetimeoffset", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"}
			]
		}`,
	},
	{
		// IS NULL on a column that stays null
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_null_stay", "operator": "=", "value": null}
			]
		}`,
	},
	{
		// IS NOT NULL
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_varchar", "operator": "!=", "value": null}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_varchar", "operator": "!=", "value": "it's \"q\" 世界🎉"}
			]
		}`,
	},
	{
		// an empty-string bound (!= keeps every seeded row)
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_varchar", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t14",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_bigint", "operator": "!=", "value": 9007199254740993}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t15",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "col_datetime2", "operator": ">", "value": "2023-01-01T12:00:00.573+00:00"}
			]
		}`,
	},
	{
		// the seeded rows pass; the update moves row 1 out of the filter, so the update sync writes no row
		Key: "t16",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_decimal", "operator": "<", "value": 500},
				{"column": "col_bigint", "operator": ">=", "value": 10}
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
				{"column": "col_decimal", "operator": ">=", "value": 500},
				{"column": "col_decimal", "operator": "<", "value": 1000}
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
				{"column": "col_decimal", "operator": "<", "value": 1000},
				{"column": "id_cursor", "operator": ">=", "value": 3}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 3, "insert": 1},
	},
}

// TestMSSQLFilterSync runs the common sync over the first table and every filter table. The partition regex and
// excluded column are the first table's.
func TestMSSQLFilterSync(t *testing.T) {
	t.Parallel()
	cfg := mssqlSyncConfig(t)
	base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
	cfg.TestFilterTablesSync(t, integration.FilterTables(base, mssqlFilterCases, mssqlFilterRowCount))
}
