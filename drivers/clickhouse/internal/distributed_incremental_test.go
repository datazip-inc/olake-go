package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/viper"
)

func TestClickHouseDistributedIncremental(t *testing.T) {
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
		Name:      "distributed_users",
	})
	if err != nil {
		t.Fatalf("Schema discovery failed: %v", err)
	}

	stream.CursorField = "id"

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
	}

	state := &types.State{
		RWMutex: &sync.RWMutex{},
	}
	c.SetupState(state)

	previousStatePath := viper.GetString(constants.StatePath)

	viper.Set(constants.StatePath, filepath.Join(t.TempDir(), "state.json"))

	t.Cleanup(func() {
		viper.Set(constants.StatePath, previousStatePath)
	})

	state.SetCursor(configuredStream, "id", int64(1))

	maxCursor, _, err := c.FetchMaxCursorValues(
		ctx,
		configuredStream,
	)
	if err != nil {
		t.Fatalf("Maximum cursor fetch failed: %v", err)
	}

	t.Logf("Maximum cursor: %v", maxCursor)

	if fmt.Sprint(maxCursor) != "3" {
		t.Fatalf("Expected maximum cursor 3, got %v", maxCursor)
	}

	count := 0
	seen := make(map[string]bool)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any, sourceBytes int64) error {
			count++
			id := fmt.Sprint(record["id"])
			seen[id] = true
			t.Logf("Incremental record: %+v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Incremental sync failed: %v", err)
	}

	if count != 2 || !seen["2"] || !seen["3"] {
		t.Fatalf("Expected IDs 2 and 3, got %v", seen)
	}

	t.Log("Incremental sync successful")
}
