package s3

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The s3 filter tables, by source format. A filter holds at most 2 conditions, so each table filters on two columns.
// Every table is a clone of the first stream (same schema, same files, same default operations), and S3 seeds no row to
// drop, so each filter only has to keep the seeded rows and the updated row. Those two sit at opposite ends of every
// column's range (see seedValues and updatedValues), so a bound that keeps both is an inequality that excludes only the
// middle. S3 is filtered in memory only.
//
// Parquet has typed columns. CSV and JSON infer numbers as double. XML leaves every value but a timestamp as a string.
const s3TimestampRange = `{"column": "ts_col", "operator": ">", "value": "2024-01-01T00:00:00Z"},
				{"column": "ts_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}`

var s3ParquetFilterCases = []integration.FilterCase{
	{
		// int != and float <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int32_col", "operator": "!=", "value": 0},
				{"column": "float_col", "operator": "<", "value": 123.457}
			]
		}`,
	},
	{
		// timestamp > (UTC) and <= (offset)
		Key:          "t2",
		FilterConfig: `{"logical_operator": "And", "conditions": [` + s3TimestampRange + `]}`,
	},
	{
		// string = or string =; the update moves the row from the first to the second
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "str_col", "operator": "=", "value": "test_string"},
				{"column": "str_col", "operator": "=", "value": "updated_string"}
			]
		}`,
	},
	{
		// tinyint != and smallint != (the seed holds the minimum and the update the maximum)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int8_col", "operator": "!=", "value": 0},
				{"column": "int16_col", "operator": "!=", "value": 0}
			]
		}`,
	},
	{
		// unsigned >= (the seed holds the maximum and the update 0)
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "uint8_col", "operator": ">=", "value": 0},
				{"column": "uint32_col", "operator": ">=", "value": 0}
			]
		}`,
	},
	{
		// float != and double != (the seed and the update hold opposite signs)
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "float32_col", "operator": "!=", "value": 0},
				{"column": "float_max_col", "operator": "!=", "value": 0}
			]
		}`,
	},
	{
		// date > and <= (offset)
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "date_col", "operator": ">", "value": "2024-01-01T00:00:00.000+00:00"},
				{"column": "date_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// decimal < or > (the seed holds 123.45 and the update -67.89)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "dec32_col", "operator": "<", "value": 0},
				{"column": "dec32_col", "operator": ">", "value": 0}
			]
		}`,
	},
	{
		// IS NULL on either column (the seed leaves int_null_col null, the update leaves val_to_null_col null)
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "int_null_col", "operator": "=", "value": null},
				{"column": "val_to_null_col", "operator": "=", "value": null}
			]
		}`,
	},
	{
		// IS NOT NULL on either column (the update fills int_null_col, the seed fills val_to_null_col)
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "int_null_col", "operator": "!=", "value": null},
				{"column": "val_to_null_col", "operator": "!=", "value": null}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters, and an empty-string bound
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "str_col", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int64_col", "operator": "!=", "value": 9007199254740993},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "ts_col", "operator": ">", "value": "2024-06-15T10:29:59.999+00:00"},
				{"column": "ts_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// the seeded rows hold true and the update false: the update leaves the filter
		Key: "t14",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": true},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// no seeded row passes; the update file does (as many rows as the first table reads)
		Key: "t15",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": false},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "insert": 0},
	},
}

var s3TextFilterCases = []integration.FilterCase{
	{
		// number != and float <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_col", "operator": "!=", "value": 0},
				{"column": "float_col", "operator": "<", "value": 123.457}
			]
		}`,
	},
	{
		// timestamp > (UTC) and <= (offset)
		Key:          "t2",
		FilterConfig: `{"logical_operator": "And", "conditions": [` + s3TimestampRange + `]}`,
	},
	{
		// string = or string =; the update moves the row from the first to the second
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "str_col", "operator": "=", "value": "test_string"},
				{"column": "str_col", "operator": "=", "value": "updated_string"}
			]
		}`,
	},
	{
		// large number != and double != (the seed and the update hold opposite signs)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_big_col", "operator": "!=", "value": 0},
				{"column": "float_max_col", "operator": "!=", "value": 0}
			]
		}`,
	},
	{
		// tiny double != and timestamp >
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "float_tiny_col", "operator": "!=", "value": 0},
				{"column": "ts_milli_col", "operator": ">", "value": "2024-01-01T00:00:00Z"}
			]
		}`,
	},
	{
		// date > and <= (offset)
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "date_col", "operator": ">", "value": "2024-01-01T00:00:00.000+00:00"},
				{"column": "date_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters, and an empty-string bound
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "str_col", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_col", "operator": "!=", "value": 9007199254740993},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "ts_col", "operator": ">", "value": "2024-06-15T10:29:59.999+00:00"},
				{"column": "ts_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// the seeded rows hold true and the update false: the update leaves the filter
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": true},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// no seeded row passes; the update file does (as many rows as the first table reads)
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": false},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "insert": 0},
	},
}

var s3XMLFilterCases = []integration.FilterCase{
	{
		// string != and timestamp range
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "str_col", "operator": "!=", "value": ""},
				{"column": "ts_col", "operator": ">", "value": "2024-01-01T00:00:00Z"}
			]
		}`,
	},
	{
		// timestamp <= (offset)
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "str_col", "operator": "!=", "value": ""},
				{"column": "ts_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// string = or string =; the update moves the row from the first to the second
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "str_col", "operator": "=", "value": "test_string"},
				{"column": "str_col", "operator": "=", "value": "updated_string"}
			]
		}`,
	},
	{
		// string = or string = (the seed holds true and the update false)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": "true"},
				{"column": "bool_col", "operator": "=", "value": "false"}
			]
		}`,
	},
	{
		// string != and string !=
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_col", "operator": "!=", "value": "0"},
				{"column": "int_big_col", "operator": "!=", "value": "0"}
			]
		}`,
	},
	{
		// string != and string !=
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "float_max_col", "operator": "!=", "value": "0"},
				{"column": "float_tiny_col", "operator": "!=", "value": "0"}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters, and an empty-string bound
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "str_col", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "ts_col", "operator": ">", "value": "2024-06-15T10:29:59.999+00:00"},
				{"column": "ts_col", "operator": "<=", "value": "2026-01-01T05:30:00+05:30"}
			]
		}`,
	},
	{
		// the seeded rows hold "true" and the update "false": the update leaves the filter
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": "true"},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// no seeded row passes; the update file does
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bool_col", "operator": "=", "value": "false"},
				{"column": "str_col", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "insert": 0},
	},
}

// s3FilterRowCount is the rows a stream holds per source operation when a filter keeps what the seed makes pass. Every
// file holds rowsPerFile rows: the seed is 2 files, the insert and the update 1 each, and the update sync also reads
// the evolved-schema file the variant uploads before it.
func s3FilterRowCount(variant S3TestVariant) map[string]int {
	update := rowsPerFile
	if variant.BuildEvolvedFile != nil {
		update += rowsPerFile
	}
	return map[string]int{"": 2 * rowsPerFile, "insert": rowsPerFile, "update": update}
}

// s3FilterCases is the filter tables of the variant's source format.
func s3FilterCases(variant S3TestVariant) []integration.FilterCase {
	switch variant.DataFormat {
	case "csv", "json":
		return s3TextFilterCases
	case "xml":
		return s3XMLFilterCases
	default:
		return s3ParquetFilterCases
	}
}

// TestS3FilterSync runs the common sync over the first stream and every filter stream, once per variant. The partition
// regex and excluded column are the first stream's.
func TestS3FilterSync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			base := integration.TableSettings{IcebergPartitionRegex: S3PartitionRegex, ParquetPartitionRegex: S3ParquetPartitionRegex, ColumnToExclude: excludedColumn}
			s3SyncConfig(t, variant).TestFilterTablesSync(t, integration.FilterTables(base, s3FilterCases(variant), s3FilterRowCount(variant)))
		})
	}
}
