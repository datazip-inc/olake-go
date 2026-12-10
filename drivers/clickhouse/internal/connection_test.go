package driver

import (
	"context"
	"testing"
)

func TestClickHouseConnection(t *testing.T) {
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

	t.Log("ClickHouse connection successful")

	streams, err := c.GetStreamNames(ctx)
	if err != nil {
		t.Fatalf("Table discovery failed: %v", err)
	}

	for _, stream := range streams {
		t.Logf("Discovered table: %s.%s",
			stream.Namespace, stream.Name)

		if stream.Namespace == "testdb" &&
			stream.Name == "users" {
			return
		}
	}

	t.Fatal("Expected testdb.users table was not found")
}
