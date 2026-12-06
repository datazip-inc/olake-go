package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// kafkaRowKeyColumn is the destination column the seeded rows are told apart by: the message key. A Kafka message has
// no id of its own, and an offset repeats from one partition to the next, so each seeded message carries a key of its
// own, {"id":N}, which the driver stores as that same JSON text.
const kafkaRowKeyColumn = "_kafka_key"

// kafkaKeyOf is the message key of the seeded row with the given id (integration.SeedID plus its index).
func kafkaKeyOf(id int64) string {
	return fmt.Sprintf(`{"id":%d}`, id)
}

// kafkaRowKey is kafkaKeyOf as the value the expected rows are keyed by (integration.PartitionIDKey).
func kafkaRowKey(id int64) any {
	return kafkaKeyOf(id)
}

// kafkaTimestamp is a timestamp field value of a seeded message and the value the destination returns for it.
func kafkaTimestamp(year int, month time.Month, day, hour, minute, second int) (string, arrow.Timestamp) {
	ts := time.Date(year, month, day, hour, minute, second, 0, time.UTC)
	return ts.Format(time.RFC3339), arrow.Timestamp(ts.UnixMicro())
}

// v is a seeded field value: what the message carries and the value the destination returns.
func v(source, expected any) integration.PartitionValue {
	return integration.PartitionValue{Source: source, Expected: expected}
}

// kafkaJSONSeed holds, for each column a JSON partition regex names, the value of a seeded row that sets it: a value
// other than the base message's, so the row lands in another partition. Every value keeps the message inside the
// tables' filter (string_value not empty, float_value under 150).
var kafkaJSONSeed = func() map[string]integration.PartitionValue {
	seed := map[string]integration.PartitionValue{
		"int_value":      v(7, int64(7)),
		"float_value":    v(1.5, 1.5),
		"boolean":        v(false, false),
		"string_value":   v("abc", "abc"),
		"int_edge":       v(-1, int64(-1)),
		"int_zero":       v(1, int64(1)),
		"float_max":      v(-math.MaxFloat64, -math.MaxFloat64),
		"float_tiny":     v(2.2250738585072014e-308, 2.2250738585072014e-308),
		"float_negzero":  v(1.5, 1.5),
		"string_empty":   v("x", "x"),
		"string_special": v("plain", "plain"),
	}
	for column, ts := range map[string][6]int{
		"timestamp_value": {2024, 2, 29, 23, 59, 59},
		"ts_far":          {2024, 12, 31, 23, 59, 59},
	} {
		source, expected := kafkaTimestamp(ts[0], time.Month(ts[1]), ts[2], ts[3], ts[4], ts[5])
		seed[column] = v(source, expected)
	}
	// the offset column is spelled with a zone, like the base message's
	seed["ts_offset"] = v("2025-01-01T00:00:00+00:00", arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()))
	return seed
}()

// kafkaAvroSeed is kafkaJSONSeed for the Avro schema: the values are the Go types the codec encodes.
var kafkaAvroSeed = func() map[string]integration.PartitionValue {
	micros := time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC).UnixMicro()
	return map[string]integration.PartitionValue{
		"int32_value":     v(int32(7), int32(7)),
		"int64_value":     v(int64(7), int64(7)),
		"float32_value":   v(float32(1.5), float32(1.5)),
		"float64_value":   v(1.5, 1.5),
		"boolean":         v(false, false),
		"timestamp_value": v(micros, arrow.Timestamp(micros)),
		"string_value":    v("abc", "abc"),
		"int32_edge":      v(int32(-1), int32(-1)),
		"int64_edge":      v(int64(-1), int64(-1)),
		"float32_max":     v(float32(-math.MaxFloat32), float32(-math.MaxFloat32)),
		"float32_tiny":    v(float32(1.17549435e-38), float32(1.17549435e-38)),
		"float64_max":     v(-math.MaxFloat64, -math.MaxFloat64),
		"float64_tiny":    v(2.2250738585072014e-308, 2.2250738585072014e-308),
		"float64_negzero": v(1.5, 1.5),
		"string_empty":    v("x", "x"),
		"string_special":  v("plain", "plain"),
	}
}()

// seeded gives every case one row per column of its regex, each setting that column to its value in seed, so the topic
// has a message in another partition for every field of every table. integration.PartitionCase.Rows are these.
func seeded(seed map[string]integration.PartitionValue, cases []integration.PartitionCase) []integration.PartitionCase {
	for i, partitionCase := range cases {
		for _, column := range partitionCase.Columns() {
			value, ok := seed[column]
			if !ok {
				panic(fmt.Sprintf("kafka partition case %q partitions on %s, which has no seeded value", partitionCase.Key, column))
			}
			cases[i].Rows = append(cases[i].Rows, integration.PartitionRow{column: value})
		}
	}
	return cases
}

// kafkaJSONPartitionCases and kafkaAvroPartitionCases list the partition topics of each message format.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same default operations), so only its partition regex and its rows differ. A topic holds the
// first table's messages and one more message for each column of its regex (see seeded), each with a key of its own
// and in the partition i % 5, so every Kafka partition holds messages. Kafka cannot update or delete a message, so the
// topics are seeded once, in the full load.
var kafkaJSONPartitionCases = seeded(kafkaJSONSeed, []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{int_value,identity}/{float_value,identity}/{boolean,identity}" +
			"/{timestamp_value,identity}/{string_value,identity}" +
			"/{int_edge,identity}/{int_zero,identity}/{float_max,identity}" +
			"/{float_tiny,identity}/{float_negzero,identity}" +
			"/{string_empty,identity}/{string_special,identity}" +
			"/{ts_far,identity}/{ts_offset,day}",
		IcebergPartitions: map[int]int{1: 15},
		ParquetRegex: "/{int_value,null_int_value,}/{float_value,null_float_value,}" +
			"/{boolean,null_boolean,}/{timestamp_value,null_timestamp_value,}" +
			"/{string_value,null_string_value,}/{int_edge,null_int_edge,}" +
			"/{int_zero,null_int_zero,}/{float_max,null_float_max,}" +
			"/{float_tiny,null_float_tiny,}/{float_negzero,null_float_negzero,}" +
			"/{string_empty,null_string_empty,}/{string_special,null_string_special,}" +
			"/{ts_far,null_ts_far,}/{ts_offset,null_ts_offset,DD}",
		ParquetFolders: map[int]int{1: 15},
	},
	{
		Key: "t2",
		IcebergRegex: "/{int_value,bucket[4]}/{timestamp_value,bucket[4]}" +
			"/{string_value,bucket[8]}/{int_edge,bucket[8]}" +
			"/{int_zero,bucket[8]}/{string_empty,bucket[8]}" +
			"/{string_special,bucket[8]}/{ts_far,bucket[4]}/{ts_offset,hour}",
		IcebergPartitions: map[int]int{1: 9},
		ParquetRegex: "/{int_value,null_int_value,}/{timestamp_value,null_timestamp_value,}" +
			"/{string_value,null_string_value,}/{int_edge,null_int_edge,}" +
			"/{int_zero,null_int_zero,}/{string_empty,null_string_empty,}" +
			"/{string_special,null_string_special,}/{ts_far,null_ts_far,}" +
			"/{ts_offset,null_ts_offset,HH}",
		ParquetFolders: map[int]int{1: 10},
	},
	{
		Key: "t3",
		IcebergRegex: "/{int_value,bucket[8]}/{timestamp_value,year}" +
			"/{string_value,truncate[3]}/{int_edge,truncate[100]}" +
			"/{int_zero,truncate[100]}/{string_empty,truncate[3]}" +
			"/{string_special,truncate[3]}/{ts_far,year}",
		IcebergPartitions: map[int]int{1: 8},
		ParquetRegex: "/{int_value,null_int_value,}/{timestamp_value,null_timestamp_value,YYYY}" +
			"/{string_value,null_string_value,}/{int_edge,null_int_edge,}" +
			"/{int_zero,null_int_zero,}/{string_empty,null_string_empty,}" +
			"/{string_special,null_string_special,}/{ts_far,null_ts_far,YYYY}",
		ParquetFolders: map[int]int{1: 9},
	},
	{
		Key: "t4",
		IcebergRegex: "/{int_value,truncate[100]}/{timestamp_value,month}" +
			"/{ts_far,month}",
		IcebergPartitions: map[int]int{1: 4},
		ParquetRegex: "/{int_value,null_int_value,}/{timestamp_value,null_timestamp_value,MM}" +
			"/{ts_far,null_ts_far,MM}",
		ParquetFolders: map[int]int{1: 3},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{timestamp_value,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{timestamp_value,null_timestamp_value,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{timestamp_value,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{timestamp_value,null_timestamp_value,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
})

var kafkaAvroPartitionCases = seeded(kafkaAvroSeed, []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{int32_value,identity}/{int64_value,identity}" +
			"/{float32_value,identity}/{float64_value,identity}" +
			"/{boolean,identity}/{timestamp_value,identity}" +
			"/{string_value,identity}/{int32_edge,identity}" +
			"/{int64_edge,identity}/{float32_max,identity}" +
			"/{float32_tiny,identity}/{float64_max,identity}" +
			"/{float64_tiny,identity}/{float64_negzero,identity}" +
			"/{string_empty,identity}/{string_special,identity}",
		IcebergPartitions: map[int]int{1: 17},
		ParquetRegex: "/{int32_value,null_int32_value,}/{int64_value,null_int64_value,}" +
			"/{float32_value,null_float32_value,}/{float64_value,null_float64_value,}" +
			"/{boolean,null_boolean,}/{timestamp_value,null_timestamp_value,}" +
			"/{string_value,null_string_value,}/{int32_edge,null_int32_edge,}" +
			"/{int64_edge,null_int64_edge,}/{float32_max,null_float32_max,}" +
			"/{float32_tiny,null_float32_tiny,}/{float64_max,null_float64_max,}" +
			"/{float64_tiny,null_float64_tiny,}/{float64_negzero,null_float64_negzero,}" +
			"/{string_empty,null_string_empty,}/{string_special,null_string_special,}",
		ParquetFolders: map[int]int{1: 17},
	},
	{
		Key: "t2",
		IcebergRegex: "/{int32_value,bucket[4]}/{int64_value,bucket[4]}" +
			"/{timestamp_value,bucket[4]}/{string_value,bucket[8]}" +
			"/{int32_edge,bucket[4]}/{int64_edge,bucket[8]}" +
			"/{string_empty,bucket[8]}/{string_special,bucket[8]}",
		IcebergPartitions: map[int]int{1: 8},
		ParquetRegex: "/{int32_value,null_int32_value,}/{int64_value,null_int64_value,}" +
			"/{timestamp_value,null_timestamp_value,}/{string_value,null_string_value,}" +
			"/{int32_edge,null_int32_edge,}/{int64_edge,null_int64_edge,}" +
			"/{string_empty,null_string_empty,}/{string_special,null_string_special,}",
		ParquetFolders: map[int]int{1: 9},
	},
	{
		Key: "t3",
		IcebergRegex: "/{int32_value,truncate[10]}/{int64_value,bucket[8]}" +
			"/{timestamp_value,year}/{string_value,truncate[3]}" +
			"/{int32_edge,truncate[10]}/{int64_edge,truncate[100]}" +
			"/{string_empty,truncate[3]}/{string_special,truncate[3]}",
		IcebergPartitions: map[int]int{1: 9},
		ParquetRegex: "/{int32_value,null_int32_value,}/{int64_value,null_int64_value,}" +
			"/{timestamp_value,null_timestamp_value,YYYY}/{string_value,null_string_value,}" +
			"/{int32_edge,null_int32_edge,}/{int64_edge,null_int64_edge,}" +
			"/{string_empty,null_string_empty,}/{string_special,null_string_special,}",
		ParquetFolders: map[int]int{1: 9},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{int64_value,truncate[100]}/{timestamp_value,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{int64_value,null_int64_value,}/{timestamp_value,null_timestamp_value,MM}",
		ParquetFolders:    map[int]int{1: 3},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{timestamp_value,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{timestamp_value,null_timestamp_value,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{timestamp_value,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{timestamp_value,null_timestamp_value,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
})

// seedPartition is the Kafka partition of the i-th seeded message: they go round the topic's partitions.
func seedPartition(i int) int32 {
	//nolint:gosec // G115: the remainder is below partitionCount, a handful
	return int32(i % partitionCount)
}

// kafkaPartitionCaseOf finds the partition case of a topic by its table key.
func kafkaPartitionCaseOf(t *testing.T, cases []integration.PartitionCase, key string) integration.PartitionCase {
	t.Helper()
	for _, partitionCase := range cases {
		if partitionCase.Key == key {
			return partitionCase
		}
	}
	require.Truef(t, false, "no partition table has the key %q", key)
	return integration.PartitionCase{}
}

// seedJSONMessages writes the messages integration.SeedAddOp seeds: for each seeded row (the case's rows and a twin of
// the first) the base message with that row's fields, under the row's key, to the Kafka partition i % partitionCount.
func seedJSONMessages(ctx context.Context, t *testing.T, client *kgo.Client, topic string, partitionCase integration.PartitionCase, base []byte) {
	t.Helper()
	rows := partitionCase.SeedRows()
	for i, row := range rows {
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{
			Key:       []byte(kafkaKeyOf(integration.SeedID + int64(i))),
			Value:     jsonSeedMessage(t, base, row),
			Partition: seedPartition(i),
		})
	}
	t.Logf("Added %d seeded messages to topic '%s', one per row of the partition case", len(rows), topic)
}

// jsonSeedMessage is base with the fields row sets. Numbers keep the digits they have in base, so a value past int64
// does not round.
func jsonSeedMessage(t *testing.T, base []byte, row integration.PartitionRow) []byte {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(base))
	decoder.UseNumber()
	fields := map[string]any{}
	require.NoError(t, decoder.Decode(&fields), "failed to decode the base message")
	for column, value := range row {
		fields[column] = value.Source
	}
	message, err := json.Marshal(fields)
	require.NoError(t, err, "failed to encode the seeded message")
	return message
}

// seedAvroMessages is seedJSONMessages for the Avro topics: the messages are encoded with the base schema, which the
// topic's add has already registered.
func seedAvroMessages(ctx context.Context, t *testing.T, client *kgo.Client, topic string, partitionCase integration.PartitionCase, base map[string]any) {
	t.Helper()
	codec, err := goavro.NewCodec(avroSchema)
	require.NoError(t, err)
	schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, avroSchema)
	rows := partitionCase.SeedRows()
	for i, row := range rows {
		value := map[string]any{}
		maps.Copy(value, base)
		for column, field := range row {
			value[column] = field.Source
		}
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{
			Key:       []byte(kafkaKeyOf(integration.SeedID + int64(i))),
			Value:     avroWireMessage(t, codec, schemaID, value, topic),
			Partition: seedPartition(i),
		})
	}
	t.Logf("Added %d seeded messages to topic '%s', one per row of the partition case", len(rows), topic)
}
