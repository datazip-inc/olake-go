package types

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/goccy/go-json"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
)

// newTestState returns an empty State whose state file is written to a temp dir,
// as every mutating State method persists the state on exit.
func newTestState(t *testing.T, typ StateType) *State {
	t.Helper()

	statePath := filepath.Join(t.TempDir(), "state.json")
	previous := viper.GetString(constants.StatePath)
	viper.Set(constants.StatePath, statePath)
	t.Cleanup(func() { viper.Set(constants.StatePath, previous) })

	return &State{RWMutex: &sync.RWMutex{}, Type: typ}
}

func newTestStream(name, namespace string, mode SyncMode, cursorField string) *ConfiguredStream {
	stream := NewStream(name, namespace, nil)
	stream.SyncMode = mode
	stream.CursorField = cursorField
	return &ConfiguredStream{Stream: stream}
}

func TestState_isZero(t *testing.T) {
	tests := []struct {
		name     string
		state    State
		expected bool
	}{
		{name: "empty state", state: State{}, expected: true},
		{name: "empty streams slice", state: State{Streams: []*StreamState{}}, expected: true},
		{name: "with global", state: State{Global: &GlobalState{}}, expected: false},
		{name: "with streams", state: State{Streams: []*StreamState{{Stream: "a"}}}, expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.state.isZero())
		})
	}
}

func TestState_SetType(t *testing.T) {
	state := newTestState(t, "")

	for _, typ := range []StateType{GlobalType, StreamType, MixedType} {
		state.SetType(typ)
		assert.Equal(t, typ, state.Type)
	}
}

func TestState_Global(t *testing.T) {
	t.Run("get on empty state returns nil", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		assert.Nil(t, state.GetGlobal())
	})

	t.Run("set creates global state with streams", func(t *testing.T) {
		state := newTestState(t, GlobalType)

		state.SetGlobal(map[string]any{"pos": 1}, "ns.a", "ns.b")

		global := state.GetGlobal()
		require.NotNil(t, global)
		assert.Equal(t, map[string]any{"pos": 1}, global.State)
		assert.True(t, global.Streams.Exists("ns.a"))
		assert.True(t, global.Streams.Exists("ns.b"))
		assert.Equal(t, 2, global.Streams.Len())
	})

	t.Run("set with nil state keeps previous state and adds streams", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		state.SetGlobal("first", "ns.a")

		state.SetGlobal(nil, "ns.b")

		global := state.GetGlobal()
		assert.Equal(t, "first", global.State)
		assert.Equal(t, 2, global.Streams.Len())
	})

	t.Run("set with new state and no streams keeps streams", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		state.SetGlobal("first", "ns.a")

		state.SetGlobal("second")

		global := state.GetGlobal()
		assert.Equal(t, "second", global.State)
		assert.True(t, global.Streams.Exists("ns.a"))
		assert.Equal(t, 1, global.Streams.Len())
	})

	t.Run("set adds streams when global has none", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		state.Global = &GlobalState{State: "existing"}

		state.SetGlobal(nil, "ns.a")

		require.NotNil(t, state.Global.Streams)
		assert.True(t, state.Global.Streams.Exists("ns.a"))
		assert.Equal(t, "existing", state.Global.State)
	})

	t.Run("duplicate streams are not counted twice", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		state.SetGlobal("s", "ns.a")

		state.SetGlobal("s", "ns.a")

		assert.Equal(t, 1, state.GetGlobal().Streams.Len())
	})
}

func TestState_Cursor(t *testing.T) {
	stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
	other := newTestStream("users", "public", INCREMENTAL, "updated_at")

	t.Run("get on unknown stream returns nil", func(t *testing.T) {
		state := newTestState(t, StreamType)
		assert.Nil(t, state.GetCursor(stream, "updated_at"))
	})

	t.Run("set creates stream state", func(t *testing.T) {
		state := newTestState(t, StreamType)

		state.SetCursor(stream, "updated_at", "2024-01-01")

		assert.Equal(t, "2024-01-01", state.GetCursor(stream, "updated_at"))
		require.Len(t, state.Streams, 1)
		assert.Equal(t, "orders", state.Streams[0].Stream)
		assert.Equal(t, "public", state.Streams[0].Namespace)
		assert.True(t, state.Streams[0].HoldsValue.Load())
	})

	t.Run("set overwrites existing value without duplicating stream", func(t *testing.T) {
		state := newTestState(t, StreamType)
		state.SetCursor(stream, "updated_at", "old")

		state.SetCursor(stream, "updated_at", "new")

		assert.Equal(t, "new", state.GetCursor(stream, "updated_at"))
		assert.Len(t, state.Streams, 1)
	})

	t.Run("cursors are isolated per stream", func(t *testing.T) {
		state := newTestState(t, StreamType)

		state.SetCursor(stream, "updated_at", "a")
		state.SetCursor(other, "updated_at", "b")

		assert.Equal(t, "a", state.GetCursor(stream, "updated_at"))
		assert.Equal(t, "b", state.GetCursor(other, "updated_at"))
		assert.Len(t, state.Streams, 2)
	})

	t.Run("same name in a different namespace is a different stream", func(t *testing.T) {
		state := newTestState(t, StreamType)
		sameNameOtherNS := newTestStream("orders", "archive", INCREMENTAL, "updated_at")

		state.SetCursor(stream, "updated_at", "a")

		assert.Nil(t, state.GetCursor(sameNameOtherNS, "updated_at"))
	})

	t.Run("empty key is ignored", func(t *testing.T) {
		state := newTestState(t, StreamType)

		state.SetCursor(stream, "", "value")

		assert.Empty(t, state.Streams)
		assert.Nil(t, state.GetCursor(stream, ""))
	})

	t.Run("missing key returns nil", func(t *testing.T) {
		state := newTestState(t, StreamType)
		state.SetCursor(stream, "updated_at", "a")

		assert.Nil(t, state.GetCursor(stream, "other_key"))
	})

	t.Run("nil value is stored as a nil cursor", func(t *testing.T) {
		state := newTestState(t, StreamType)

		state.SetCursor(stream, "updated_at", nil)

		assert.Nil(t, state.GetCursor(stream, "updated_at"))
		assert.Len(t, state.Streams, 1)
	})
}

func TestState_ResetCursor(t *testing.T) {
	t.Run("removes primary and secondary cursors only", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "updated_at:id")
		state := newTestState(t, StreamType)
		state.SetCursor(stream, "updated_at", "t")
		state.SetCursor(stream, "id", 7)
		state.SetCursor(stream, "unrelated", "keep")

		state.ResetCursor(stream)

		assert.Nil(t, state.GetCursor(stream, "updated_at"))
		assert.Nil(t, state.GetCursor(stream, "id"))
		assert.Equal(t, "keep", state.GetCursor(stream, "unrelated"))
	})

	t.Run("does not touch other streams", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
		other := newTestStream("users", "public", INCREMENTAL, "updated_at")
		state := newTestState(t, StreamType)
		state.SetCursor(stream, "updated_at", "a")
		state.SetCursor(other, "updated_at", "b")

		state.ResetCursor(stream)

		assert.Nil(t, state.GetCursor(stream, "updated_at"))
		assert.Equal(t, "b", state.GetCursor(other, "updated_at"))
	})

	t.Run("unknown stream is a no-op", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
		state := newTestState(t, StreamType)

		assert.NotPanics(t, func() { state.ResetCursor(stream) })
		assert.Empty(t, state.Streams)
	})
}

func TestState_ResetStreams(t *testing.T) {
	stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
	state := newTestState(t, StreamType)
	state.SetCursor(stream, "updated_at", "a")
	state.SetGlobal("g", "public.orders")

	state.ResetStreams()

	assert.NotNil(t, state.Streams)
	assert.Empty(t, state.Streams)
	assert.Nil(t, state.GetCursor(stream, "updated_at"))
	assert.NotNil(t, state.Global, "global state must survive a stream reset")
}

func TestState_Chunks(t *testing.T) {
	chunk1 := Chunk{Min: 1, Max: 10}
	chunk2 := Chunk{Min: 11, Max: 20}
	chunk3 := Chunk{Min: 21, Max: 30}

	t.Run("get on unknown stream returns nil", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)

		assert.Nil(t, state.GetChunks(stream))
	})

	t.Run("get returns nil when stored value is not a chunk set", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)
		state.SetCursor(stream, ChunksKey, "not a set")

		assert.Nil(t, state.GetChunks(stream))
	})

	t.Run("set then get", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)

		state.SetChunks(stream, NewSet(chunk1, chunk2))

		chunks := state.GetChunks(stream)
		require.NotNil(t, chunks)
		assert.Equal(t, 2, chunks.Len())
		assert.True(t, chunks.Exists(chunk1))
		assert.True(t, chunks.Exists(chunk2))
		assert.True(t, state.Streams[0].HoldsValue.Load())
	})

	t.Run("set replaces chunks of an existing stream", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)
		state.SetChunks(stream, NewSet(chunk1, chunk2))

		state.SetChunks(stream, NewSet(chunk3))

		assert.Len(t, state.Streams, 1)
		chunks := state.GetChunks(stream)
		assert.Equal(t, 1, chunks.Len())
		assert.True(t, chunks.Exists(chunk3))
	})

	t.Run("set is skipped for full refresh streams", func(t *testing.T) {
		stream := newTestStream("orders", "public", FULLREFRESH, "")
		state := newTestState(t, StreamType)

		state.SetChunks(stream, NewSet(chunk1))

		assert.Empty(t, state.Streams)
		assert.Nil(t, state.GetChunks(stream))
	})

	t.Run("remove returns remaining count", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)
		state.SetChunks(stream, NewSet(chunk1, chunk2, chunk3))

		assert.Equal(t, 2, state.RemoveChunk(stream, chunk1))
		assert.Equal(t, 1, state.RemoveChunk(stream, chunk2))
		assert.Equal(t, 0, state.RemoveChunk(stream, chunk3))

		chunks := state.GetChunks(stream)
		require.NotNil(t, chunks, "an exhausted chunk set must stay in state")
		assert.Equal(t, 0, chunks.Len())
	})

	t.Run("remove of a chunk that is not in the set leaves the count unchanged", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)
		state.SetChunks(stream, NewSet(chunk1))

		assert.Equal(t, 1, state.RemoveChunk(stream, chunk3))
	})

	t.Run("remove returns -1 for unknown stream", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "")
		state := newTestState(t, StreamType)

		assert.Equal(t, -1, state.RemoveChunk(stream, chunk1))
	})

	t.Run("remove returns -1 when stream has no chunks", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
		state := newTestState(t, StreamType)
		state.SetCursor(stream, "updated_at", "a")

		assert.Equal(t, -1, state.RemoveChunk(stream, chunk1))
		assert.Equal(t, "a", state.GetCursor(stream, "updated_at"), "other state must be untouched")
	})
}

func TestState_HasCompletedBackfill(t *testing.T) {
	stream := newTestStream("orders", "public", INCREMENTAL, "")
	chunk := Chunk{Min: 1, Max: 10}

	t.Run("global type", func(t *testing.T) {
		t.Run("no global state", func(t *testing.T) {
			state := newTestState(t, GlobalType)
			assert.False(t, state.HasCompletedBackfill(stream))
		})

		t.Run("global state without streams", func(t *testing.T) {
			state := newTestState(t, GlobalType)
			state.SetGlobal("g")
			assert.False(t, state.HasCompletedBackfill(stream))
		})

		t.Run("stream not tracked in global state", func(t *testing.T) {
			state := newTestState(t, GlobalType)
			state.SetGlobal("g", "public.users")
			assert.False(t, state.HasCompletedBackfill(stream))
		})

		t.Run("stream tracked in global state", func(t *testing.T) {
			state := newTestState(t, GlobalType)
			state.SetGlobal("g", stream.ID())
			assert.True(t, state.HasCompletedBackfill(stream))
		})
	})

	t.Run("stream type", func(t *testing.T) {
		t.Run("no chunks recorded", func(t *testing.T) {
			state := newTestState(t, StreamType)
			assert.False(t, state.HasCompletedBackfill(stream))
		})

		t.Run("chunks remaining", func(t *testing.T) {
			state := newTestState(t, StreamType)
			state.SetChunks(stream, NewSet(chunk))
			assert.False(t, state.HasCompletedBackfill(stream))
		})

		t.Run("all chunks removed", func(t *testing.T) {
			state := newTestState(t, StreamType)
			state.SetChunks(stream, NewSet(chunk))
			state.RemoveChunk(stream, chunk)
			assert.True(t, state.HasCompletedBackfill(stream))
		})
	})
}

func TestState_MarshalJSON(t *testing.T) {
	t.Run("empty state", func(t *testing.T) {
		state := newTestState(t, StreamType)

		data, err := json.Marshal(state)
		require.NoError(t, err)

		assert.JSONEq(t, `{"type":"STREAM"}`, string(data))
	})

	t.Run("version and global are included", func(t *testing.T) {
		state := newTestState(t, GlobalType)
		state.Version = 2
		state.SetGlobal("pos", "public.orders")

		data, err := json.Marshal(state)
		require.NoError(t, err)

		assert.JSONEq(t, `{
			"type": "GLOBAL",
			"version": 2,
			"global": {"state": "pos", "streams": ["public.orders"]}
		}`, string(data))
	})

	t.Run("streams without a value are excluded", func(t *testing.T) {
		stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
		state := newTestState(t, StreamType)
		state.Streams = []*StreamState{
			{Stream: "empty", Namespace: "public"},
		}
		state.SetCursor(stream, "updated_at", "t")

		data, err := json.Marshal(state)
		require.NoError(t, err)

		var decoded struct {
			Streams []struct {
				Stream string `json:"stream"`
			} `json:"streams"`
		}
		require.NoError(t, json.Unmarshal(data, &decoded))
		require.Len(t, decoded.Streams, 1)
		assert.Equal(t, "orders", decoded.Streams[0].Stream)
	})
}

func TestState_LogState_WritesStateFile(t *testing.T) {
	stream := newTestStream("orders", "public", INCREMENTAL, "updated_at")
	state := newTestState(t, StreamType)

	state.SetCursor(stream, "updated_at", "2024-01-01")

	data, err := os.ReadFile(viper.GetString(constants.StatePath))
	require.NoError(t, err)

	var written State
	require.NoError(t, json.Unmarshal(data, &written))
	assert.Equal(t, StreamType, written.Type)
	require.Len(t, written.Streams, 1)
	assert.Equal(t, "orders", written.Streams[0].Stream)
	v, ok := written.Streams[0].State.Load("updated_at")
	require.True(t, ok)
	assert.Equal(t, "2024-01-01", v)
}

func TestStreamState_JSONRoundTrip(t *testing.T) {
	t.Run("marshal and unmarshal preserve values", func(t *testing.T) {
		original := &StreamState{Stream: "orders", Namespace: "public", SyncMode: "incremental"}
		original.State.Store("updated_at", "2024-01-01")
		original.State.Store("count", float64(3))

		data, err := json.Marshal(original)
		require.NoError(t, err)

		restored := &StreamState{}
		require.NoError(t, json.Unmarshal(data, restored))

		assert.Equal(t, "orders", restored.Stream)
		assert.Equal(t, "public", restored.Namespace)
		assert.Equal(t, "incremental", restored.SyncMode)
		assert.True(t, restored.HoldsValue.Load())
		v, _ := restored.State.Load("updated_at")
		assert.Equal(t, "2024-01-01", v)
		c, _ := restored.State.Load("count")
		assert.Equal(t, float64(3), c)
	})

	t.Run("unmarshal of empty state does not hold a value", func(t *testing.T) {
		restored := &StreamState{}
		require.NoError(t, json.Unmarshal([]byte(`{"stream":"orders","namespace":"public","state":{}}`), restored))

		assert.False(t, restored.HoldsValue.Load())
	})

	t.Run("chunks are restored as a chunk set", func(t *testing.T) {
		restored := &StreamState{}
		raw := `{"stream":"orders","namespace":"public","state":{"chunks":[{"min":1,"max":10},{"min":11,"max":20}]}}`
		require.NoError(t, json.Unmarshal([]byte(raw), restored))

		v, ok := restored.State.Load(ChunksKey)
		require.True(t, ok)
		chunks, ok := v.(*Set[Chunk])
		require.True(t, ok, "chunks must be rebuilt as *Set[Chunk]")
		assert.Equal(t, 2, chunks.Len())
	})

	t.Run("chunk set survives a marshal/unmarshal round trip", func(t *testing.T) {
		original := &StreamState{Stream: "orders", Namespace: "public"}
		original.State.Store(ChunksKey, NewSet(Chunk{Min: "a", Max: "b"}))

		data, err := json.Marshal(original)
		require.NoError(t, err)

		restored := &StreamState{}
		require.NoError(t, json.Unmarshal(data, restored))

		v, _ := restored.State.Load(ChunksKey)
		chunks, ok := v.(*Set[Chunk])
		require.True(t, ok)
		assert.Equal(t, 1, chunks.Len())
		assert.True(t, chunks.Exists(Chunk{Min: "a", Max: "b"}))
	})

	t.Run("invalid json returns an error", func(t *testing.T) {
		restored := &StreamState{}
		assert.Error(t, json.Unmarshal([]byte(`{"stream": 5}`), restored))
	})

	t.Run("invalid chunk shape returns an error", func(t *testing.T) {
		restored := &StreamState{}
		raw := `{"stream":"orders","state":{"chunks":["not-a-chunk"]}}`
		assert.Error(t, json.Unmarshal([]byte(raw), restored))
	})
}

func TestState_ConcurrentAccess(t *testing.T) {
	state := newTestState(t, StreamType)
	streams := []*ConfiguredStream{
		newTestStream("a", "public", INCREMENTAL, "id"),
		newTestStream("b", "public", INCREMENTAL, "id"),
		newTestStream("c", "public", INCREMENTAL, "id"),
	}

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		for _, stream := range streams {
			wg.Add(2)
			go func(i int, stream *ConfiguredStream) {
				defer wg.Done()
				state.SetCursor(stream, "id", i)
			}(i, stream)
			go func(stream *ConfiguredStream) {
				defer wg.Done()
				_ = state.GetCursor(stream, "id")
				_ = state.HasCompletedBackfill(stream)
			}(stream)
		}
	}
	wg.Wait()

	// each stream must have been registered exactly once
	assert.Len(t, state.Streams, len(streams))
	for _, stream := range streams {
		assert.NotNil(t, state.GetCursor(stream, "id"))
	}
}
