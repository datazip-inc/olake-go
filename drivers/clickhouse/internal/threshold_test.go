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

func TestClickHouseThreshold(t *testing.T) {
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

	state.SetCursor(configuredStream, "id", int64(2))

	chunks, err := c.GetOrSplitChunks(
		ctx, nil, configuredStream,
	)
	if err != nil {
		t.Fatalf("Chunk generation failed: %v", err)
	}

	backfillSeen := make(map[string]int)

	for _, chunk := range chunks.Array() {
		err := c.ChunkIterator(
			ctx,
			configuredStream,
			chunk,
			func(ctx context.Context, record map[string]any,
				sourceBytes int64) error {

				id := fmt.Sprint(record["id"])
				backfillSeen[id]++

				t.Logf("Backfill record: %+v", record)
				return nil
			},
		)

		if err != nil {
			t.Fatalf("Backfill failed: %v", err)
		}
	}

	if len(backfillSeen) != 2 ||
		backfillSeen["1"] != 1 ||
		backfillSeen["2"] != 1 {

		t.Fatalf("Unexpected backfill records: %v",
			backfillSeen)
	}

	incrementalSeen := make(map[string]int)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any,
			sourceBytes int64) error {

			id := fmt.Sprint(record["id"])
			incrementalSeen[id]++

			t.Logf("Incremental record: %+v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Incremental sync failed: %v", err)
	}

	if len(incrementalSeen) != 1 ||
		incrementalSeen["3"] != 1 {

		t.Fatalf("Unexpected incremental records: %v",
			incrementalSeen)
	}

	t.Log("Threshold filtering successful")
}
