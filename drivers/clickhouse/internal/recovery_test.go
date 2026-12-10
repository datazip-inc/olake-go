package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/viper"
)

func TestClickHouseStateRecovery(t *testing.T) {
	ctx := context.Background()

	c := &ClickHouse{
		config: &Config{
			Host:       "127.0.0.1",
			Port:       19000,
			Database:   "testdb",
			Username:   "olake",
			Password:   "olake_test",
			MaxThreads: 3,
			RetryCount: 3,
		},
	}

	if err := c.Setup(ctx); err != nil {
		t.Fatalf("Connection failed: %v", err)
	}
	defer c.Close()

	stream, err := c.ProduceSchema(ctx, types.StreamID{
		Namespace: "testdb",
		Name:      "users",
	})
	if err != nil {
		t.Fatalf("Schema discovery failed: %v", err)
	}

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
		StreamMetadata: types.StreamMetadata{
			SyncMode:    types.INCREMENTAL,
			CursorField: "id",
		},
	}

	state := &types.State{
		RWMutex: &sync.RWMutex{},
	}

	c.SetupState(state)

	previousStatePath := viper.GetString(constants.StatePath)

	viper.Set(constants.StatePath,
		filepath.Join(t.TempDir(), "state.json"))

	t.Cleanup(func() {
		viper.Set(constants.StatePath, previousStatePath)
	})

	state.SetCursor(configuredStream, "id", int64(3))

	chunks, err := c.GetOrSplitChunks(
		ctx, nil, configuredStream,
	)
	if err != nil {
		t.Fatalf("Chunk generation failed: %v", err)
	}

	if chunks.Len() != 3 {
		t.Fatalf("Expected 3 chunks, got %d", chunks.Len())
	}

	state.SetChunks(configuredStream, chunks)

	t.Log("Saved 3 chunks")

	firstChunk := types.Chunk{
		Min: nil,
		Max: "2",
	}

	seen := make(map[string]int)

	readRecord := func(ctx context.Context,
		record map[string]any,
		sourceBytes int64) error {

		id := fmt.Sprint(record["id"])
		seen[id]++
		t.Logf("Record: %+v", record)
		return nil
	}

	err = c.ChunkIterator(
		ctx, configuredStream, firstChunk, readRecord,
	)
	if err != nil {
		t.Fatalf("First chunk failed: %v", err)
	}

	if len(seen) != 1 || seen["1"] != 1 {
		t.Fatalf("Unexpected first chunk records: %v", seen)
	}

	remaining := state.RemoveChunk(
		configuredStream, firstChunk,
	)

	if remaining != 2 {
		t.Fatalf("Expected 2 remaining chunks, got %d",
			remaining)
	}

	t.Log("First chunk completed")
	t.Log("Simulating restart")

	savedState, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("State serialization failed: %v", err)
	}

	restoredState := &types.State{
		RWMutex: &sync.RWMutex{},
	}

	if err := json.Unmarshal(savedState, restoredState); err != nil {
		t.Fatalf("State restoration failed: %v", err)
	}

	c.SetupState(restoredState)

	restoredChunks := restoredState.GetChunks(
		configuredStream,
	)

	if restoredChunks == nil || restoredChunks.Len() != 2 {
		t.Fatal("Expected 2 restored chunks")
	}

	t.Log("Restored 2 remaining chunks")

	for _, chunk := range restoredChunks.Array() {
		err := c.ChunkIterator(
			ctx, configuredStream, chunk, readRecord,
		)
		if err != nil {
			t.Fatalf("Recovered chunk failed: %v", err)
		}

		restoredState.RemoveChunk(configuredStream, chunk)
	}

	if len(seen) != 3 {
		t.Fatalf("Expected 3 unique records, got %v", seen)
	}

	for _, id := range []string{"1", "2", "3"} {
		if seen[id] != 1 {
			t.Fatalf("Expected ID %s exactly once, got %d",
				id, seen[id])
		}
	}

	if restoredState.GetChunks(configuredStream).Len() != 0 {
		t.Fatal("Expected no remaining chunks")
	}

	t.Log("State recovery successful")
}
