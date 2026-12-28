package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// committedIndex answers Lookup from a map; the embedded interface supplies the calls the
// thread never makes here.
type committedIndex struct {
	StreamIndex
	rows map[string]RowLocation
}

func (c committedIndex) Lookup(key string) (RowLocation, bool, error) {
	loc, ok := c.rows[key]
	return loc, ok, nil
}

// Pending answers from the thread's own changes only; Lookup falls back to the committed index.
func TestStreamIndexThreadPending(t *testing.T) {
	committed := RowLocation{FilePath: "old.parquet", Position: 1}
	thread := NewStreamIndexThread(committedIndex{rows: map[string]RowLocation{"a": committed, "b": committed}})

	_, ok := thread.Pending("a")
	assert.False(t, ok, "a committed row is not this thread's")
	loc, ok, err := thread.Lookup("a")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, committed, loc)

	mine := RowLocation{FilePath: "new.parquet", Position: 7}
	thread.Put("b", mine)
	loc, ok = thread.Pending("b")
	assert.True(t, ok)
	assert.Equal(t, mine, loc)
	loc, ok, err = thread.Lookup("b")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, mine, loc, "this thread's change wins over the committed row")

	assert.Nil(t, NewStreamIndexThread(nil), "no index, no thread")
}
