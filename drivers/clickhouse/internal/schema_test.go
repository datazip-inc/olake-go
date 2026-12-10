package driver

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseSchema(t *testing.T) {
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

	if stream == nil {
		t.Fatal("Schema is nil")
	}

	t.Log("Schema discovery successful")
	t.Logf("Discovered schema: %+v", stream)
}
