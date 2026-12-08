package driver

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/drivers/kafka/internal/kafkatest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestKafkaProduceSampledSchema(t *testing.T) {
	// The broker keeps the time a message was produced at, whose milliseconds make the kafka timestamp a millisecond one.
	producedAt := time.Date(2024, 1, 1, 0, 0, 0, int(123*time.Millisecond), time.UTC)
	// sampled adds the columns every sampled message brings to columns.
	sampled := func(columns map[string][]types.DataType) map[string][]types.DataType {
		columns[Partition] = []types.DataType{types.Int32}
		columns[Offset] = []types.DataType{types.Int64}
		columns[KafkaTimestamp] = []types.DataType{types.TimestampMilli}
		return columns
	}
	testCases := []struct {
		name string
		// messages go to the test's topic in this order.
		messages [][]byte
		// key, when set, keys every message.
		key []byte
		// avro, when set, are Avro JSON values that follow messages, encoded with userAvroSchema registered for the topic.
		avro     [][]byte
		limit    int
		canceled bool
		// missingTopic samples a topic that does not exist.
		missingTopic bool
		wantColumns  map[string][]types.DataType
		wantErr      string
	}{
		{
			name:     "infers each field's type from the JSON messages",
			messages: [][]byte{[]byte(`{"id":1,"name":"alice","score":1.5,"active":true,"tags":["a"],"address":{"city":"x"},"note":null}`)},
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"id":      {types.Int64},
				"name":    {types.String},
				"score":   {types.Float64},
				"active":  {types.Bool},
				"tags":    {types.Array},
				"address": {types.Object},
				"note":    {types.Null},
			}),
		},
		{
			name:     "a field seen with two types holds both",
			messages: [][]byte{[]byte(`{"n":1}`), []byte(`{"n":1.5}`)},
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"n": {types.Int64, types.Float64},
			}),
		},
		{
			name:     "a keyed message adds the key column",
			messages: [][]byte{[]byte(`{"id":1}`)},
			key:      []byte("user-1"),
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"id": {types.Int64},
				Key:  {types.String},
			}),
		},
		{
			name:     "samples only the first limit messages of a partition",
			messages: [][]byte{[]byte(`{"a":1}`), []byte(`{"b":"x"}`)},
			limit:    1,
			wantColumns: sampled(map[string][]types.DataType{
				"a": {types.Int64},
			}),
		},
		{
			name:        "an empty topic has no columns",
			limit:       10,
			wantColumns: map[string][]types.DataType{},
		},
		{
			name: "decodes Avro messages by their registered schema",
			avro: [][]byte{
				[]byte(`{"id":1,"name":"alice","score":{"double":1.5}}`),
				[]byte(`{"id":2,"name":"bob","score":null}`),
			},
			limit: 10,
			wantColumns: sampled(map[string][]types.DataType{
				"id":    {types.Int64},
				"name":  {types.String},
				"score": {types.Float64, types.Null},
			}),
		},
		{
			name:         "a topic that does not exist fails",
			limit:        10,
			missingTopic: true,
			wantErr:      "UNKNOWN_TOPIC_OR_PARTITION",
		},
		{
			name:     "a canceled discovery fails",
			limit:    10,
			canceled: true,
			wantErr:  "failed to fetch topic metadata",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testhandler.New(t)
			config := testConfig(h)
			topic := h.Database(kafkatest.Source)
			messages := tc.messages
			if tc.avro != nil {
				messages = append(slices.Clone(messages), registeredMessages(t, h, config, "AVRO", userAvroSchema, tc.avro)...)
			}
			k := &Kafka{config: config}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			for _, message := range messages {
				record := &kgo.Record{Topic: topic, Key: tc.key, Value: message, Timestamp: producedAt}
				require.NoError(t, k.client.ProduceSync(t.Context(), record).FirstErr())
			}
			if tc.missingTopic {
				topic += "_missing"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := k.ProduceSampledSchema(ctx, types.StreamID{Namespace: "topics", Name: topic}, tc.limit)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, []string{Offset, Partition}, stream.SourceDefinedPrimaryKey.Array())
			require.Equal(t, []types.SyncMode{types.STRICTCDC}, stream.SupportedSyncModes.Array())
		})
	}
}
