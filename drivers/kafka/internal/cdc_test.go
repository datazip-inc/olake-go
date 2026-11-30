package driver

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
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

func TestResolveConsumerGroupIDAfterClearState(t *testing.T) {
	roundTripState := func(t *testing.T, state *types.State) *types.State {
		t.Helper()
		raw, err := json.Marshal(state)
		require.NoError(t, err)

		var loaded types.State
		require.NoError(t, json.Unmarshal(raw, &loaded))
		loaded.RWMutex = &sync.RWMutex{}
		return &loaded
	}

	t.Run("clearing all streams removes saved consumer_group_id so next sync generates a fresh group", func(t *testing.T) {
		k := &Kafka{config: &Config{}}
		driver := abstract.NewAbstractDriver(context.Background(), k)

		initialState := &types.State{
			RWMutex: &sync.RWMutex{},
			Type:    types.GlobalType,
			Global: &types.GlobalState{
				State:   map[string]any{"consumer_group_id": "olake-consumer-group-100"},
				Streams: types.NewSet("topics.orders"),
			},
		}
		driver.SetupState(initialState)
		assert.Equal(t, "olake-consumer-group-100", k.resolveConsumerGroupID())

		clearedState, err := driver.ClearState([]types.StreamInterface{
			types.NewStream("orders", "topics", nil).Wrap(0),
		})
		require.NoError(t, err)

		driver.SetupState(roundTripState(t, clearedState))
		nextGroupID := k.resolveConsumerGroupID()
		assert.NotEqual(t, "olake-consumer-group-100", nextGroupID)
		assert.Contains(t, nextGroupID, "olake-consumer-group-")
	})

	t.Run("clearing subset of streams preserves saved consumer_group_id", func(t *testing.T) {
		k := &Kafka{config: &Config{}}
		driver := abstract.NewAbstractDriver(context.Background(), k)

		initialState := &types.State{
			RWMutex: &sync.RWMutex{},
			Type:    types.GlobalType,
			Global: &types.GlobalState{
				State:   map[string]any{"consumer_group_id": "olake-consumer-group-100"},
				Streams: types.NewSet("topics.orders", "topics.users"),
			},
		}
		driver.SetupState(initialState)

		clearedState, err := driver.ClearState([]types.StreamInterface{
			types.NewStream("orders", "topics", nil).Wrap(0),
		})
		require.NoError(t, err)

		driver.SetupState(roundTripState(t, clearedState))
		assert.Equal(t, "olake-consumer-group-100", k.resolveConsumerGroupID())
	})
}
