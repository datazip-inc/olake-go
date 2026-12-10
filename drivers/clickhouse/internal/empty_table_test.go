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

func TestClickHouseEmptyTableRecovery(t *testing.T) {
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

	// Ensure the dedicated test table is empty.
	if _, err := c.client.ExecContext(ctx,
		"TRUNCATE TABLE testdb.empty_users"); err != nil {
		t.Fatalf("Table cleanup failed: %v", err)
	}

	defer c.client.ExecContext(ctx,
		"TRUNCATE TABLE testdb.empty_users")

	stream, err := c.ProduceSchema(ctx, types.StreamID{
		Namespace: "testdb",
		Name:      "empty_users",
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

	maxCursor, _, err := c.FetchMaxCursorValues(
		ctx, configuredStream,
	)
	if err != nil {
		t.Fatalf("Maximum cursor fetch failed: %v", err)
	}

	if maxCursor != nil {
		t.Fatalf("Expected nil cursor, got %v", maxCursor)
	}

	t.Log("Empty table maximum cursor is nil")

	state.SetCursor(configuredStream, "id", maxCursor)

	// Simulate records arriving after the initial sync.
	_, err = c.client.ExecContext(ctx,
		"INSERT INTO testdb.empty_users VALUES "+
			"(1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
	if err != nil {
		t.Fatalf("Record insertion failed: %v", err)
	}

	chunks, err := c.GetOrSplitChunks(
		ctx, nil, configuredStream,
	)
	if err != nil {
		t.Fatalf("Chunk generation failed: %v", err)
	}

	backfillCount := 0

	for _, chunk := range chunks.Array() {
		err := c.ChunkIterator(
			ctx,
			configuredStream,
			chunk,
			func(ctx context.Context, record map[string]any,
				sourceBytes int64) error {

				backfillCount++

				t.Logf("Backfill record: %+v", record)
				return nil
			},
		)

		if err != nil {
			t.Fatalf("Backfill failed: %v", err)
		}
	}

	if backfillCount != 0 {
		t.Fatalf("Expected zero backfill records, got %d",
			backfillCount)
	}

	t.Log("Empty-table backfill boundary successful")
	seen := make(map[string]int)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any,
			sourceBytes int64) error {

			id := fmt.Sprint(record["id"])
			seen[id]++

			t.Logf("Incremental record: %+v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Incremental sync failed: %v", err)
	}

	if len(seen) != 3 ||
		seen["1"] != 1 ||
		seen["2"] != 1 ||
		seen["3"] != 1 {

		t.Fatalf("Expected all three records, got %v", seen)
	}

	t.Log("Empty table recovery successful")

	// Simulate saving the cursor after the first sync.
	state.SetCursor(configuredStream, "id", "3")

	secondSyncCount := 0

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any,
			sourceBytes int64) error {

			secondSyncCount++
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Second incremental sync failed: %v", err)
	}

	if secondSyncCount != 0 {
		t.Fatalf("Expected zero new records, got %d",
			secondSyncCount)
	}

	t.Log("Second sync: no duplicate records")

	// Insert additional records.
	_, err = c.client.ExecContext(ctx,
		"INSERT INTO testdb.empty_users VALUES "+
			"(4, 'David'), (5, 'Emma')")

	if err != nil {
		t.Fatalf("New record insertion failed: %v", err)
	}

	newRecords := make(map[string]int)

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any,
			sourceBytes int64) error {

			id := fmt.Sprint(record["id"])
			newRecords[id]++

			t.Logf("New incremental record: %+v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Third incremental sync failed: %v", err)
	}

	if len(newRecords) != 2 ||
		newRecords["4"] != 1 ||
		newRecords["5"] != 1 {

		t.Fatalf("Expected only IDs 4 and 5, got %v",
			newRecords)
	}

	t.Log("Repeated incremental synchronization successful")
}
