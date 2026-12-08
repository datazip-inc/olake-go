package driver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/kafka/internal/kafkatest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestParseKafkaData(t *testing.T) {
	k := Kafka{} // schemaRegistryClient is nil
	tests := []struct {
		name          string
		record        *kgo.Record
		wantValue     map[string]interface{}
		wantKey       string
		wantKeyFields map[string]interface{}
		wantErr       bool
	}{
		{
			name: "json value and object key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte(`{"id":"k1"}`),
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "tombstone nil value keeps key",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte(`{"id":"k1"}`),
			},
			wantValue:     nil,
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "nil key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   nil,
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: "",
		},
		{
			name: "empty-bytes key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte{},
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: "",
		},
		{
			name: "unparseable key falls back to canonicalize",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte(`not-json`),
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: k.canonicalizeKafkaKey([]byte(`not-json`)),
		},
		{
			name: "invalid json value errors",
			record: &kgo.Record{
				Value: []byte("not-json"),
			},
			wantErr: true,
		},
		{
			name: "json object key with spaces is canonicalized",
			record: &kgo.Record{
				Value: []byte(`{"a":1}`),
				Key:   []byte(`{"id":   "k1"}`),
			},
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
			wantValue:     map[string]interface{}{"a": json.Number("1")},
		},
		{
			name: "json object key field order is canonicalized",
			record: &kgo.Record{
				Value: []byte(`{"a":1}`),
				Key:   []byte(`{"b":1,"a":2}`),
			},
			wantKey: `{"a":2,"b":1}`,
			wantKeyFields: map[string]interface{}{
				"a": json.Number("2"),
				"b": json.Number("1"),
			},
			wantValue: map[string]interface{}{"a": json.Number("1")},
		},
		{
			name: "tombstone spaced object key matches create",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte(`{"id": "k1"}`),
			},
			wantValue:     nil,
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "8-byte binary key is not treated as confluent payload",
			record: &kgo.Record{
				Value: []byte(`{"v":1}`),
				Key:   []byte{0, 0, 0, 0, 0, 0, 0, 5},
			},
			wantValue: map[string]interface{}{"v": json.Number("1")},
			wantKey:   "AAAAAAAAAAU=",
		},
		{
			name: "tombstone 8-byte binary key matches live",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte{0, 0, 0, 0, 0, 0, 0, 5},
			},
			wantValue: nil,
			wantKey:   "AAAAAAAAAAU=",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value, key, keyFields, err := k.parseKafkaData(tt.record)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, value)
			assert.Equal(t, tt.wantKey, key)
			assert.Equal(t, tt.wantKeyFields, keyFields)
		})
	}
}

func TestKafkaStreamChanges(t *testing.T) {
	testutils.UseStateFile(t)
	alice, bob := []byte(`{"id":1,"name":"alice"}`), []byte(`{"id":2,"name":"bob"}`)
	// A key that is not JSON is kept base64 encoded, and a _kafka_key upsert uses it as the row's olake id.
	userKey := []byte("user-1")
	storedUserKey := base64.StdEncoding.EncodeToString(userKey)
	testCases := []struct {
		name string
		// messages go to the test's topic in this order; a nil value is a tombstone.
		messages [][]byte
		// keys are the keys of the messages at the same index; a missing key leaves the message unkeyed.
		keys [][]byte
		// dedupKeys, when set, make the stream upsert on them.
		dedupKeys []string
		// schemaType and schema, when set, are registered for the topic, and framed values follow messages in the
		// Confluent wire format of the schema's id; an Avro value is given in Avro's JSON encoding.
		schemaType string
		schema     string
		framed     [][]byte
		// metadata is what the destination committed for the stream, handed to StreamChanges.
		metadata any
		want     []abstract.CDCChange
		// wantCommitted is the offset the consumer group has committed once the sync ends.
		wantCommitted int64
		wantErr       string
	}{
		{
			name:     "streams a message",
			messages: [][]byte{alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:     "streams messages in offset order",
			messages: [][]byte{alice, bob},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": json.Number("2"), "name": "bob", Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:     "skips a tombstone",
			messages: [][]byte{nil, alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:      "a keyed message upserts on its key",
			messages:  [][]byte{alice},
			keys:      [][]byte{userKey},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a tombstone deletes the row of its key",
			messages:  [][]byte{alice, nil},
			keys:      [][]byte{userKey, userKey},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
				{
					Kind:         "delete",
					Data:         map[string]any{Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 2,
		},
		{
			name:      "an unkeyed message of a key upsert appends by its partition and offset",
			messages:  [][]byte{alice},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "create",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)},
					ExtraColumns: map[string]any{constants.OlakeID: utils.GetKeysHash(map[string]any{Partition: int32(0), Offset: int64(0)}, Offset, Partition)},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a field dedup key upserts on that field",
			messages:  [][]byte{alice},
			dedupKeys: []string{"id"},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)},
					ExtraColumns: map[string]any{constants.OlakeID: utils.GetKeysHash(map[string]any{"id": json.Number("1")}, "id")},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a message whose dedup keys are all null fails",
			messages:  [][]byte{[]byte(`{"id":null,"name":"alice"}`)},
			dedupKeys: []string{"id"},
			wantErr:   "encountered null values for the dedup keys",
		},
		{
			name:          "a destination ahead of the broker moves the broker to its offset and reads nothing",
			messages:      [][]byte{alice, bob},
			metadata:      `{"partition_0": 1}`,
			wantCommitted: 1,
		},
		{
			name:     "a destination offset past the end of the partition fails",
			messages: [][]byte{alice},
			metadata: `{"partition_0": 5}`,
			wantErr:  "exceeds partition end offset",
		},
		{
			name:     "destination metadata of another consumer group fails",
			messages: [][]byte{alice},
			metadata: `{"consumer_group_id": "another-group", "partition_0": 1}`,
			wantErr:  "consumer_group_id mismatch",
		},
		{
			name:     "destination metadata that is not text fails",
			messages: [][]byte{alice},
			metadata: 5,
			wantErr:  "failed to typecast metadata state",
		},
		{
			name:       "decodes Avro messages by their registered schema",
			schemaType: "AVRO",
			schema:     userAvroSchema,
			framed: [][]byte{
				[]byte(`{"id":1,"name":"alice","score":{"double":1.5}}`),
				[]byte(`{"id":2,"name":"bob","score":null}`),
			},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": int64(1), "name": "alice", "score": 1.5, Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": int64(2), "name": "bob", "score": nil, Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:       "reads a message of a registered JSON schema as JSON",
			schemaType: "JSON",
			schema:     `{"type":"object","properties":{"id":{"type":"integer"}}}`,
			framed:     [][]byte{alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:     "reads a framed message without a schema registry as the JSON after its header",
			messages: [][]byte{append([]byte{0, 0, 0, 0, 1}, alice...)},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Every case reads its own topic with its own consumer group, so a message leaking between them shows in got.
			t.Parallel()
			h := testhandler.New(t)
			config := testConfig(h)
			messages := tc.messages
			if tc.framed != nil {
				messages = append(slices.Clone(messages), registeredMessages(t, h, config, tc.schemaType, tc.schema, tc.framed)...)
			}
			k := &Kafka{config: config}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			topic := h.Database(kafkatest.Source)
			for i, message := range messages {
				record := &kgo.Record{Topic: topic, Value: message}
				if i < len(tc.keys) {
					record.Key = tc.keys[i]
				}
				require.NoError(t, k.client.ProduceSync(t.Context(), record).FirstErr())
			}
			stream := types.NewStream(topic, "topics", nil).Wrap(0)
			stream.StreamMetadata.DedupKeys = tc.dedupKeys
			k.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
			require.NoError(t, k.PreCDC(t.Context(), []types.StreamInterface{stream}))
			var metadataStates map[string]any
			if tc.metadata != nil {
				metadataStates = map[string]any{stream.ID(): tc.metadata}
			}

			var got []abstract.CDCChange
			_, err := k.StreamChanges(t.Context(), 0, metadataStates, func(_ context.Context, change abstract.CDCChange) error {
				// the broker stamps the time it appended the message
				delete(change.Data, KafkaTimestamp)
				got = append(got, abstract.CDCChange{Kind: change.Kind, Data: change.Data, ExtraColumns: change.ExtraColumns})
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, k.PostCDC(t.Context(), 0))
			require.Equal(t, tc.want, got)
			offsets, err := kadm.NewClient(k.client).FetchOffsets(t.Context(), k.config.ConsumerGroupID)
			require.NoError(t, err)
			committed, _ := offsets.Lookup(topic, 0)
			require.Equal(t, tc.wantCommitted, committed.At)
		})
	}
}
