package mysql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// mysqlFilterRowCount is the rows a destination holds per source operation when a filter keeps what the seed makes pass:
// 5 seeded rows, the insert of row 6, and the update of row 1. A case that says otherwise sets its own ExpectedRowCount.
var mysqlFilterRowCount = map[string]int{"": 5, "insert": 1, "update": 1}

// mysqlFilterCases lists the filter tables of the MySQL suite.
// A filter holds at most 2 conditions, so each table filters on two columns. Every table is a clone of the first table
// (same schema, same rows, same default operations), so each filter keeps the seeded rows and the updated row and
// drops the row the first table's seed filters out. Together the tables use one operator on each datatype.
var mysqlFilterCases = []integration.FilterCase{
	{
		// int >= and double <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_integer", "operator": ">=", "value": 10},
				{"column": "price_double", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// timestamp > (UTC) and <= (offset)
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "created_timestamp", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "created_timestamp", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// bigint = or string =; the update moves the row from the first to the second
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "id_bigint", "operator": "=", "value": 123456789012345},
				{"column": "name_varchar", "operator": "=", "value": "updated varchar"}
			]
		}`,
	},
	{
		// bool = or int >=; the update moves the row from the first to the second (a TINYINT(1) is an integer)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "name_bool", "operator": "=", "value": 1},
				{"column": "id_integer", "operator": ">=", "value": 202}
			]
		}`,
	},
	{
		// smallint >= and tinyint >=
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_smallint", "operator": ">=", "value": 100},
				{"column": "id_tinyint", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// decimal >= and float <; the filtered rows fail the float (seeded 50.0) or the decimal (seeded 50.123)
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "price_decimal", "operator": ">=", "value": 100},
				{"column": "price_float", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// text != and mediumint >=
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "name_text", "operator": "!=", "value": "filtered text"},
				{"column": "id_mediumint", "operator": ">=", "value": 1000}
			]
		}`,
	},
	{
		// datetime(6) > and <= (offset)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "created_date", "operator": ">", "value": "2023-01-01T00:00:00.000+00:00"},
				{"column": "created_date", "operator": "<=", "value": "2025-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// IS NULL on a column that stays null
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_null_stay", "operator": "=", "value": null},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// IS NOT NULL on a column the filtered row also fills; the int drops it
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "name_text", "operator": "!=", "value": null},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "name_text", "operator": "!=", "value": "it's \"q\" café ñ"},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// an empty-string bound (!= keeps every seeded row)
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "name_text", "operator": "!=", "value": ""},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_bigint", "operator": "!=", "value": 9007199254740993},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t14",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "created_timestamp", "operator": ">", "value": "2023-01-01T12:00:00.573+00:00"},
				{"column": "id_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// the seeded rows pass; the update moves row 1 out of the filter, so the update sync writes no row
		Key: "t15",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_integer", "operator": ">=", "value": 10},
				{"column": "price_double", "operator": "<", "value": 500}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// no seeded row passes; the update moves row 1 into the filter, so only the update sync writes a row
		Key: "t16",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_integer", "operator": ">=", "value": 200},
				{"column": "price_double", "operator": ">=", "value": 500}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "insert": 0, "update": 1},
	},
}

// TestMySQLFilterSync runs the common sync over the first table and every filter table. The partition regex and
// excluded column are the first table's.
func TestMySQLFilterSync(t *testing.T) {
	t.Parallel()
	cfg := mysqlSyncConfig(t)
	base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
	cfg.TestFilterTablesSync(t, integration.FilterTables(base, mysqlFilterCases, mysqlFilterRowCount))
}
