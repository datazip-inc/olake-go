package driver

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseComplexBackfill(t *testing.T) {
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
		Name:      "complex_types",
	})

	if err != nil {
		t.Fatalf("Schema discovery failed: %v", err)
	}

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
	}

	chunk := types.Chunk{
		Min: nil,
		Max: nil,
	}

	expected := map[string]string{
		"numbers":          `[10,20,30]`,
		"tags":             `["Go","ClickHouse"]`,
		"attributes":       `{"city":"Kolkata","country":"India"}`,
		"details":          `{"age":25,"name":"Alice"}`,
		"nested_numbers":   `[[1,2],[3,4]]`,
		"nullable_numbers": `[10,null,30]`,
	}

	count := 0

	err = c.ChunkIterator(
		ctx,
		configuredStream,
		chunk,
		func(ctx context.Context, record map[string]any, sourceBytes int64) error {
			count++

			for column, expectedValue := range expected {
				actual, ok := record[column].(string)

				if !ok {
					t.Errorf(
						"%s: expected string, got %T",
						column,
						record[column],
					)
					continue
				}

				if actual != expectedValue {
					t.Errorf(
						"%s: expected %s, got %s",
						column,
						expectedValue,
						actual,
					)
				} else {
					t.Logf("%s = %s", column, actual)
				}
			}

			return nil
		},
	)

	if err != nil {
		t.Fatalf("Backfill failed: %v", err)
	}

	if count != 1 {
		t.Fatalf("Expected 1 record, got %d", count)
	}

	t.Log("Complex datatype backfill successful")
}
