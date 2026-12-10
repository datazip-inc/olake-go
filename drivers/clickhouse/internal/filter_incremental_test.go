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

func TestClickHouseFilteredIncremental(t *testing.T) {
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
		t.Fatal(err)
	}
	defer c.Close()

	stream, err := c.ProduceSchema(
		ctx,
		types.StreamID{
			Namespace: "testdb",
			Name:      "users",
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
		StreamMetadata: types.StreamMetadata{
			SyncMode:    types.INCREMENTAL,
			CursorField: "id",
			Filter:      "age > 28",
		},
	}

	state := &types.State{
		RWMutex: &sync.RWMutex{},
	}

	c.SetupState(state)

	previousStatePath := viper.GetString(
		constants.StatePath,
	)

	viper.Set(
		constants.StatePath,
		filepath.Join(t.TempDir(), "state.json"),
	)

	t.Cleanup(func() {
		viper.Set(
			constants.StatePath,
			previousStatePath,
		)
	})

	state.SetCursor(
		configuredStream,
		"id",
		int64(1),
	)

	seen := make(map[string]int)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(
			ctx context.Context,
			record map[string]any,
			sourceBytes int64,
		) error {
			id := fmt.Sprint(record["id"])
			seen[id]++

			t.Logf("Filtered incremental record: %v", record)

			return nil
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(seen) != 1 || seen["2"] != 1 {
		t.Fatalf("unexpected records: %v", seen)
	}

	t.Log("Filtered incremental sync successful")
}
