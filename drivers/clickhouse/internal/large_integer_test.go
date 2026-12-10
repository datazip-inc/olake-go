package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"encoding/json"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/viper"
)

func TestClickHouseLargeIntegerRecovery(t *testing.T) {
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
		Name:      "large_integer_users",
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

	abstractDriver := abstract.NewAbstractDriver(ctx, c)

	formattedCursor := abstractDriver.FormatCursorValue(
		int64(9007199254740993),
	)

	t.Logf("Formatted cursor: %v (type: %T)",
		formattedCursor, formattedCursor)

	state.SetCursor(
		configuredStream,
		"id",
		formattedCursor,
	)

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

	restoredCursor := restoredState.GetCursor(
		configuredStream, "id",
	)

	t.Logf("Restored cursor: %v (type: %T)",
		restoredCursor, restoredCursor)

	maxCursor, _, err := c.FetchMaxCursorValues(
		ctx,
		configuredStream,
	)
	if err != nil {
		t.Fatalf("Maximum cursor fetch failed: %v", err)
	}

	t.Logf("Maximum cursor: %v", maxCursor)

	if fmt.Sprint(maxCursor) != "9007199254740994" {
		t.Fatalf("Unexpected maximum cursor: %v", maxCursor)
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

	if count != 1 || !seen["9007199254740994"] {
		t.Fatalf("Expected only Charlie's record, got %v", seen)
	}

	t.Log("Incremental sync successful")
}
