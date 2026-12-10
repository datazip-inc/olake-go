package driver

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/viper"
)

func TestClickHouseComplexIncremental(t *testing.T) {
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

	stream, err := c.ProduceSchema(ctx, types.StreamID{
		Namespace: "testdb",
		Name:      "complex_types",
	})

	if err != nil {
		t.Fatal(err)
	}

	stream.CursorField = "id"

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
	}

	state := &types.State{
		RWMutex: &sync.RWMutex{},
	}

	c.SetupState(state)

	previousStatePath := viper.GetString(constants.StatePath)

	viper.Set(
		constants.StatePath,
		filepath.Join(t.TempDir(), "state.json"),
	)

	t.Cleanup(func() {
		viper.Set(constants.StatePath, previousStatePath)
	})

	state.SetCursor(configuredStream, "id", int64(0))

	expected := map[string]string{
		"numbers":          `[10,20,30]`,
		"tags":             `["Go","ClickHouse"]`,
		"attributes":       `{"city":"Kolkata","country":"India"}`,
		"details":          `{"age":25,"name":"Alice"}`,
		"nested_numbers":   `[[1,2],[3,4]]`,
		"nullable_numbers": `[10,null,30]`,
	}

	count := 0

	err = c.StreamIncrementalChanges(
		ctx,
		configuredStream,
		func(ctx context.Context, record map[string]any, sourceBytes int64) error {
			count++

			for column, expectedValue := range expected {
				actual, ok := record[column].(string)

				if !ok || actual != expectedValue {
					t.Errorf(
						"%s: expected %s, got %v",
						column,
						expectedValue,
						record[column],
					)
				} else {
					t.Logf("%s = %s", column, actual)
				}
			}

			return nil
		},
	)

	if err != nil {
		t.Fatalf("Incremental sync failed: %v", err)
	}

	if count != 1 {
		t.Fatalf("Expected 1 record, got %d", count)
	}

	t.Log("Complex datatype incremental sync successful")
}
