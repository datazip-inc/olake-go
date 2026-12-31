package driver

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/utils/logger"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRackReporter(t *testing.T) {
	// the logger writes to the os.Stdout it finds in Init, so point it at a file for this test
	logFile, err := os.Create(filepath.Join(t.TempDir(), "log.json"))
	require.NoError(t, err)
	stdout := os.Stdout
	os.Stdout = logFile
	logger.Init(true)
	t.Cleanup(func() {
		os.Stdout = stdout
		logger.Init(true)
		logFile.Close()
	})

	az1, az2 := "az1", "az2"
	// typed as the franz-go hook: kgo.WithHooks accepts any type and never calls a method that does not match
	var hook kgo.HookFetchBatchRead = &rackReporter{clientRack: az2}

	// the steps share one hook: each depends on the broker the partition was read from before
	steps := []struct {
		name        string
		broker      kgo.BrokerMetadata
		partition   int32
		wantLevel   string // empty: nothing is logged
		wantMessage string
	}{
		{
			name:        "first read, from client_rack",
			broker:      kgo.BrokerMetadata{NodeID: 2, Rack: &az2},
			wantLevel:   "info",
			wantMessage: "partition 0 from client_rack [az2]",
		},
		{
			name:   "next batch from the same broker",
			broker: kgo.BrokerMetadata{NodeID: 2, Rack: &az2},
		},
		{
			name:        "another partition, from another rack",
			broker:      kgo.BrokerMetadata{NodeID: 1, Rack: &az1},
			partition:   1,
			wantLevel:   "warn",
			wantMessage: "partition 1 from rack [az1], not client_rack [az2]",
		},
		{
			name:        "moves to another rack",
			broker:      kgo.BrokerMetadata{NodeID: 1, Rack: &az1},
			wantLevel:   "warn",
			wantMessage: "partition 0 from rack [az1], not client_rack [az2]",
		},
		{
			name:        "moves to a broker without a rack",
			broker:      kgo.BrokerMetadata{NodeID: 3},
			wantLevel:   "warn",
			wantMessage: "partition 0 from broker 3, which has no broker.rack set: it cannot match client_rack [az2]",
		},
	}
	for _, step := range steps {
		before, err := os.ReadFile(logFile.Name())
		require.NoError(t, err, step.name)
		hook.OnFetchBatchRead(step.broker, "orders", step.partition, kgo.FetchBatchMetrics{})
		after, err := os.ReadFile(logFile.Name())
		require.NoError(t, err, step.name)

		logged := after[len(before):]
		if step.wantLevel == "" {
			require.Empty(t, string(logged), step.name)
			continue
		}
		var line struct {
			Level   string `json:"level"`
			Message string `json:"message"`
		}
		require.NoError(t, json.Unmarshal(logged, &line), step.name) // fails on more than one line
		require.Equal(t, step.wantLevel, line.Level, step.name)
		require.Contains(t, line.Message, step.wantMessage, step.name)
	}
}
