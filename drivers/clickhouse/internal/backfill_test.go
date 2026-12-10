package driver

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseBackfill(t *testing.T) {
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
	}

	count := 0

	chunk := types.Chunk{
		Min: nil,
		Max: nil,
	}

	err = c.ChunkIterator(
		ctx,
		configuredStream,
		chunk,
		func(ctx context.Context, record map[string]any, sourceBytes int64) error {
			count++
			t.Logf("Record %d: %+v", count, record)
			return nil
		},
	)

	if err != nil {
		t.Fatalf("Backfill failed: %v", err)
	}

	if count != 3 {
		t.Fatalf("Expected 3 records, got %d", count)
	}

	t.Logf("Full refresh successful: %d records", count)
}
