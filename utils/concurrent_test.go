package utils

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConcurrentNRunsEveryIndexOnce(t *testing.T) {
	const n = 16
	var calls [n]atomic.Int32
	require.NoError(t, ConcurrentN(n, func(i int) error {
		calls[i].Add(1)
		return nil
	}))
	for i := range calls {
		assert.Equal(t, int32(1), calls[i].Load(), "index %d", i)
	}
}

func TestConcurrentNZeroOrLessRunsNothing(t *testing.T) {
	for _, n := range []int{0, -1} {
		require.NoError(t, ConcurrentN(n, func(int) error {
			t.Fatalf("fn called for n=%d", n)
			return nil
		}))
	}
}

// The error returned is the lowest index's, whichever finishes first.
func TestConcurrentNReturnsFirstErrorInIndexOrder(t *testing.T) {
	errLow, errHigh := errors.New("low"), errors.New("high")
	highDone := make(chan struct{})
	err := ConcurrentN(4, func(i int) error {
		switch i {
		case 1:
			<-highDone // index 3 fails first in time
			return errLow
		case 3:
			defer close(highDone)
			return errHigh
		}
		return nil
	})
	assert.ErrorIs(t, err, errLow)
}

// Every index runs to the end even when another fails, so callers can release what each built.
func TestConcurrentNWaitsForEveryIndexAfterAnError(t *testing.T) {
	var finished atomic.Int32
	err := ConcurrentN(8, func(i int) error {
		defer finished.Add(1)
		if i == 0 {
			return errors.New("boom")
		}
		time.Sleep(10 * time.Millisecond)
		return nil
	})
	require.Error(t, err)
	assert.Equal(t, int32(8), finished.Load())
}
