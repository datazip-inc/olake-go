package driver

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseDistributedTable(t *testing.T) {
	ctx := context.Background()

	driver := &ClickHouse{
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

	defer driver.Close()

	if err := driver.Setup(ctx); err != nil {
		t.Fatal(err)
	}

	streams, err := driver.GetStreamNames(ctx)
	if err != nil {
		t.Fatal(err)
	}

	found := false

	for _, stream := range streams {
		if stream.Name == "distributed_users" &&
			stream.Namespace == "testdb" {
			found = true
			break
		}
	}

	if !found {
		t.Fatal("distributed table not discovered")
	}

	t.Log("Distributed table discovered successfully")

	stream, err := driver.ProduceSchema(
		ctx,
		types.StreamID{
			Namespace: "testdb",
			Name:      "distributed_users",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Log("Distributed table schema discovered successfully")

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
	}

	records := make(map[string]string)

	err = driver.ChunkIterator(
		ctx,
		configuredStream,
		types.Chunk{Min: nil, Max: nil},
		func(
			ctx context.Context,
			record map[string]any,
			sourceBytes int64,
		) error {
			name, ok := record["name"].(string)
			if !ok {
				t.Fatalf("unexpected name: %v", record["name"])
			}

			records[name] = name
			t.Logf("Distributed record: %v", record)
			return nil
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 3 {
		t.Fatalf("expected 3 distinct names, got %d", len(records))
	}

	for _, name := range []string{"Alice", "Bob", "Charlie"} {
		if _, ok := records[name]; !ok {
			t.Fatalf("missing record: %s", name)
		}
	}

	t.Log("Distributed table read successful")
}
