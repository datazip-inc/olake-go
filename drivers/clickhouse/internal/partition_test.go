package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHousePartitioning(t *testing.T) {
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

	chunks, err := c.GetOrSplitChunks(
		ctx, nil, configuredStream,
	)
	if err != nil {
		t.Fatalf("Chunk generation failed: %v", err)
	}

	chunkList := chunks.Array()

	t.Logf("Generated %d chunks", len(chunkList))

	if len(chunkList) != 3 {
		t.Fatalf("Expected 3 chunks, got %d", len(chunkList))
	}

	seen := make(map[string]int)
	total := 0

	for _, chunk := range chunkList {
		t.Logf("Reading chunk: Min=%v Max=%v",
			chunk.Min, chunk.Max)

		err := c.ChunkIterator(
			ctx,
			configuredStream,
			chunk,
			func(ctx context.Context, record map[string]any,
				sourceBytes int64) error {

				id := fmt.Sprint(record["id"])
				seen[id]++
				total++

				t.Logf("Record: %+v", record)
				return nil
			},
		)

		if err != nil {
			t.Fatalf("Chunk reading failed: %v", err)
		}
	}

	if total != 3 {
		t.Fatalf("Expected 3 records, got %d", total)
	}

	for _, id := range []string{"1", "2", "3"} {
		if seen[id] != 1 {
			t.Fatalf("Expected ID %s exactly once, got %d",
				id, seen[id])
		}
	}

	t.Log("Partitioned reading successful")
}
