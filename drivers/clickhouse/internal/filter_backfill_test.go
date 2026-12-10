package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseFilteredBackfill(t *testing.T) {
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
			Filter: "age > 25",
		},
	}

	chunk := types.Chunk{
		Min: nil,
		Max: nil,
	}

	seen := make(map[string]int)

	err = c.ChunkIterator(
		ctx,
		configuredStream,
		chunk,
		func(
			ctx context.Context,
			record map[string]any,
			sourceBytes int64,
		) error {
			id := fmt.Sprint(record["id"])
			seen[id]++

			t.Logf("Filtered record: %v", record)

			return nil
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(seen) != 2 ||
		seen["2"] != 1 ||
		seen["3"] != 1 {
		t.Fatalf("unexpected filtered records: %v", seen)
	}

	t.Log("Filtered backfill successful")
}
