package kafka

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReaderInstanceID(t *testing.T) {
	t.Run("default id when no InstanceID is set", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{})
		id, err := manager.readerInstanceID(0, map[string]struct{}{})
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(id, "group_"), "got %q", id)
	})

	t.Run("static id from InstanceID", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(readerIndex int) string { return fmt.Sprintf("run-task-%d", readerIndex) },
		}})
		seen := map[string]struct{}{}
		first, err := manager.readerInstanceID(0, seen)
		require.NoError(t, err)
		second, err := manager.readerInstanceID(1, seen)
		require.NoError(t, err)
		assert.Equal(t, "run-task-0", first)
		assert.Equal(t, "run-task-1", second)
	})

	t.Run("empty id is rejected", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(int) string { return "" },
		}})
		_, err := manager.readerInstanceID(0, map[string]struct{}{})
		assert.ErrorContains(t, err, "empty instance id")
	})

	t.Run("duplicate id is rejected", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(int) string { return "same" },
		}})
		seen := map[string]struct{}{}
		_, err := manager.readerInstanceID(0, seen)
		require.NoError(t, err)
		_, err = manager.readerInstanceID(1, seen)
		assert.ErrorContains(t, err, "duplicate instance id")
	})
}

func TestCreateReadersKeepMembersRequiresInstanceID(t *testing.T) {
	// returns before any Kafka call, so no broker is needed
	manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{KeepMembers: true}})
	err := manager.CreateReaders(context.Background(), nil)
	assert.ErrorContains(t, err, "KeepMembers requires InstanceID")
}
