package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"encoding/json"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/viper"
)

func TestClickHouseTimestampIncremental(t *testing.T) {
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
		Name:      "timestamp_users",
	})
	if err != nil {
		t.Fatalf("Schema discovery failed: %v", err)
	}

	stream.CursorField = "updated_at"

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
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

	cursor := time.Date(
		2026, time.December, 1,
		10, 0, 0, 0, time.UTC,
	)

	state.SetCursor(configuredStream, "updated_at", cursor)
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

	t.Log("Timestamp cursor state restored successfully")

	maxCursor, _, err := c.FetchMaxCursorValues(
		ctx,
		configuredStream,
	)
	if err != nil {
		t.Fatalf("Maximum cursor fetch failed: %v", err)
	}

	t.Logf("Maximum timestamp: %v", maxCursor)

	expectedMax := time.Date(
		2026, time.December, 3,
		10, 0, 0, 0, time.UTC,
	)

	maxTime, ok := maxCursor.(time.Time)
	if !ok || !maxTime.Equal(expectedMax) {
		t.Fatalf("Unexpected maximum timestamp: %v", maxCursor)
	}

	count := 0
	seen := make(map[string]bool)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any, sourceBytes int64) error {
			count++
			seen[fmt.Sprint(record["id"])] = true
			t.Logf("Timestamp record: %+v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Timestamp incremental sync failed: %v", err)
	}

	if count != 2 || !seen["2"] || !seen["3"] {
		t.Fatalf("Expected IDs 2 and 3, got %v", seen)
	}

	t.Log("Timestamp incremental sync successful")
}
