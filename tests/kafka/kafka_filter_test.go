package kafka

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The rows a topic holds per source operation when a filter keeps what the seed makes pass. Kafka has no insert step: the
// first sync reads the seed and the second the updated message. JSON seeds one message on each of the 5 partitions
// (and one the filter drops); Avro seeds one message (and one the filter drops). The update step writes one message.
var (
	kafkaJSONFilterRowCount = map[string]int{"": partitionCount, "update": 1}
	kafkaAvroFilterRowCount = map[string]int{"": 1, "update": 1}
)

// kafkaJSONFilterCases lists the filter topics of the JSON suite. A filter holds at most 2 conditions, so each topic
// filters on two fields. Every topic is a clone of the first topic (same schema, same messages, same default
// operations), so each filter keeps the seeded and the updated message and drops the standard filtered message (one with
// no int, boolean or timestamp field). Kafka is filtered in memory only.
//
// The JSON suite has no equality filter on a timestamp (the AVRO suite does): the Iceberg writer filters the raw JSON
// string against a parsed timestamp, so such a filter drops every row there, while the Parquet writer, which converts
// the values first, keeps them. Add one back once the two writers agree.
var kafkaJSONFilterCases = []integration.FilterCase{
	{
		// int >= and float <
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_value", "operator": ">=", "value": 10},
				{"column": "float_value", "operator": "<", "value": 123.457}
			]
		}`,
	},
	{
		// string = or int =
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "string_value", "operator": "=", "value": "test_string"},
				{"column": "int_value", "operator": "=", "value": 100}
			]
		}`,
	},
	{
		// int < or > (the seed holds the largest and the update the smallest int64)
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "int_edge", "operator": ">", "value": 0},
				{"column": "int_edge", "operator": "<", "value": 0}
			]
		}`,
	},
	{
		// float < or > (the seed holds the largest and the update the smallest double)
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "float_max", "operator": ">", "value": 0},
				{"column": "float_max", "operator": "<", "value": 0}
			]
		}`,
	},
	{
		// int = or < (the seed holds 0 and the update -1)
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "int_zero", "operator": "=", "value": 0},
				{"column": "int_zero", "operator": "<", "value": 0}
			]
		}`,
	},
	{
		// timestamp < or >= (the seed holds year 9999 and the update 1969)
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "ts_far", "operator": ">=", "value": "2000-01-01T00:00:00.000+00:00"},
				{"column": "ts_far", "operator": "<", "value": "2000-01-01T00:00:00.000+00:00"}
			]
		}`,
	},
	{
		// IS NOT NULL (the filtered message has no int_value)
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_value", "operator": "!=", "value": null},
				{"column": "string_value", "operator": "!=", "value": ""}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": "it's \"q\" 世界🎉"},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_edge", "operator": "!=", "value": 9007199254740993},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "timestamp_micro_value", "operator": ">", "value": "2026-03-22T14:30:00.573+00:00"},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// the seed holds 0 and the update -1: the update leaves the filter, so no updated message is written
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_zero", "operator": ">=", "value": 0},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// the update enters the filter, so no seeded message is written and only the update is
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_zero", "operator": "<", "value": 0},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "update": 1},
	},
	{
		// != 34 on a field that is 5 in the seed and null after the update: the in-memory filter keeps a null, so the update stays in
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_val_to_null", "operator": "!=", "value": 34},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
	},
}

// kafkaAvroFilterCases lists the filter topics of the Avro suite. The standard filtered message differs from the seeded
// one in string_value only, so every filter joins string_value != "" with the field under test by And.
var kafkaAvroFilterCases = []integration.FilterCase{
	{
		// int >=
		Key: "t1",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "int32_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// double <
		Key: "t2",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "float64_value", "operator": "<", "value": 123.457}
			]
		}`,
	},
	{
		// timestamp = (offset)
		Key: "t3",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "timestamp_value", "operator": "=", "value": "2026-03-22T20:00:00+05:30"}
			]
		}`,
	},
	{
		// boolean =
		Key: "t4",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "boolean", "operator": "=", "value": true}
			]
		}`,
	},
	{
		// long >=
		Key: "t5",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "int64_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// float <
		Key: "t6",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "float32_value", "operator": "<", "value": 1000}
			]
		}`,
	},
	{
		// int (a long after the update) >=
		Key: "t7",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "int_value", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// IS NOT NULL on an enum
		Key: "t8",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "enum_value", "operator": "!=", "value": null}
			]
		}`,
	},
	{
		// a string bound with a quote and non-ASCII characters (!= keeps every seeded row)
		Key: "t9",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "string_special", "operator": "!=", "value": "it's \"q\" 世界🎉"}
			]
		}`,
	},
	{
		// a number above 2^53 as the bound (JSON decodes it as a float64)
		Key: "t10",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "int64_value", "operator": "!=", "value": 9007199254740993}
			]
		}`,
	},
	{
		// a bound with milliseconds, below the seeded value's microseconds
		Key: "t11",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "timestamp_value", "operator": ">", "value": "2026-03-22T14:29:59.999+00:00"}
			]
		}`,
	},
	{
		// the seed holds an empty string and the update "x": the update leaves the filter
		Key: "t12",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "string_empty", "operator": "=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"update": 0},
	},
	{
		// the update enters the filter: no seeded message is written and only the update is
		Key: "t13",
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "string_value", "operator": "!=", "value": ""},
				{"column": "string_empty", "operator": "!=", "value": ""}
			]
		}`,
		ExpectedRowCount: map[string]int{"": 0, "update": 1},
	},
}

// TestKafkaFilterSync runs the common sync over the first topic and every filter topic, once per message format. The
// partition regex and excluded column are the first topic's.
func TestKafkaFilterSync(t *testing.T) {
	t.Parallel()
	t.Run("JSON-Format", func(t *testing.T) {
		t.Parallel()
		cfg := kafkaJSONBaseConfig(t)
		base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
		cfg.TestFilterTablesSync(t, integration.FilterTables(base, kafkaJSONFilterCases, kafkaJSONFilterRowCount))
	})
	t.Run("AVRO-Format", func(t *testing.T) {
		t.Parallel()
		cfg := kafkaAvroBaseConfig(t)
		base := integration.TableSettings{IcebergPartitionRegex: cfg.IcebergPartitionRegex, ParquetPartitionRegex: cfg.ParquetPartitionRegex, ColumnToExclude: cfg.ColumnToExclude}
		cfg.TestFilterTablesSync(t, integration.FilterTables(base, kafkaAvroFilterCases, kafkaAvroFilterRowCount))
	})
}
