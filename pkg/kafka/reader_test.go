package kafka

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// newIdleClient returns a client without reachable brokers. It never talks to a
// broker; the test only observes its lifecycle, since Close cancels Context.
func newIdleClient(t *testing.T) *kgo.Client {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatalf("create kafka client: %v", err)
	}
	t.Cleanup(client.Close)

	return client
}

func TestRemoveExistingConsumersClosesReaders(t *testing.T) {
	// A cancelled context fails the group describe, which is one of the returns
	// that used to leave the readers open. The other three (describe error,
	// failed LeaveGroup request, non-zero LeaveGroup code) need a live broker.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name    string
		readers int
		wantErr string
	}{
		{name: "readers are closed when the group cannot be described", readers: 2, wantErr: "describe groups failed"},
		{name: "no readers yet", readers: 0, wantErr: "describe groups failed"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			adminClient := newIdleClient(t)
			manager := NewReaderManager(ReaderConfig{
				ConsumerGroupID: "olake-test-group",
				AdminClient:     kadm.NewClient(adminClient),
			})

			readerClients := make([]*kgo.Client, tc.readers)
			for i := range readerClients {
				readerClients[i] = newIdleClient(t)
				manager.readers = append(manager.readers, &kafkaReader{
					id:       fmt.Sprintf("reader-%d", i),
					clientID: fmt.Sprintf("olake-olake-test-group-reader-%d", i),
					reader:   readerClients[i],
				})
			}

			err := manager.RemoveExistingConsumers(cancelled, adminClient)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)

			for i, readerClient := range readerClients {
				select {
				case <-readerClient.Context().Done():
				default:
					t.Errorf("reader %d was left open after RemoveExistingConsumers returned an error", i)
				}
			}
		})
	}
}
