package destination

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
)

// prefixWriter writes what it is given and logs each call flush makes, with the ids it was given.
// Flattening drops the records whose id is in filter. The embedded interface supplies the calls
// flush never makes.
type prefixWriter struct {
	Writer
	filter   map[int]bool
	writeErr error
	calls    []string
}

func (w *prefixWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	kept := make([]types.RawRecord, 0, len(records))
	for _, record := range records {
		if !w.filter[record.Data["id"].(int)] {
			kept = append(kept, record)
		}
	}
	return false, kept, nil, nil
}

func (w *prefixWriter) Write(_ context.Context, records []types.RawRecord) error {
	w.calls = append(w.calls, fmt.Sprintf("write %v", ids(records)))
	return w.writeErr
}

// FlattenOnPush returns nil: the thread flattens at flush.
func (w *prefixWriter) FlattenOnPush() func(types.RawRecord) (types.Record, error) { return nil }

// Close logs the close, so a test can check that no flush runs after it.
func (w *prefixWriter) Close(context.Context, any) error {
	w.calls = append(w.calls, "close")
	return nil
}

// recoveringWriter hands the batch over prefix records at a time, as a writer that recovers
// values does.
type recoveringWriter struct {
	*prefixWriter
	prefix int
	err    error
}

func (w *recoveringWriter) RecoverUnavailableValues(_ context.Context, records []types.RawRecord) (int, error) {
	w.calls = append(w.calls, fmt.Sprintf("recover %v", ids(records)))
	return min(w.prefix, len(records)), w.err
}

func ids(records []types.RawRecord) []int {
	list := []int{}
	for _, record := range records {
		list = append(list, record.Data["id"].(int))
	}
	return list
}

func TestFlushWritesRecoveredPrefixesInOrder(t *testing.T) {
	testCases := []struct {
		name             string
		prefix           int // records each RecoverUnavailableValues hands over; 0 for a writer that recovers nothing
		recoverErr       error
		writeErr         error
		filter           map[int]bool
		expectedCalls    []string
		expectedFiltered int64
		expectedReleased int // the first records cleared once written
		expectedErr      string
	}{
		{
			name:             "a writer that recovers nothing writes the batch in one call",
			expectedCalls:    []string{"write [0 1 2 3 4]"},
			expectedReleased: 5,
		},
		{
			name:   "a recovering writer writes each prefix before recovering the rest",
			prefix: 2,
			expectedCalls: []string{
				"recover [0 1 2 3 4]", "write [0 1]",
				"recover [2 3 4]", "write [2 3]",
				"recover [4]", "write [4]",
			},
			expectedReleased: 5,
		},
		{
			name:   "records filtered out of every prefix are counted once",
			prefix: 2,
			filter: map[int]bool{1: true, 4: true},
			expectedCalls: []string{
				"recover [0 1 2 3 4]", "write [0]",
				"recover [2 3 4]", "write [2 3]",
				"recover [4]", "write []",
			},
			expectedFiltered: 2,
			expectedReleased: 5,
		},
		{
			name:          "a failed recovery fails the flush before its prefix is written",
			prefix:        2,
			recoverErr:    errors.New("index unavailable"),
			expectedCalls: []string{"recover [0 1 2 3 4]"},
			expectedErr:   "failed to recover unavailable values: index unavailable",
		},
		{
			name:          "a failed write fails the flush before the rest is recovered",
			prefix:        2,
			writeErr:      errors.New("upload failed"),
			expectedCalls: []string{"recover [0 1 2 3 4]", "write [0 1]"},
			expectedErr:   "failed to write records: upload failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{filter: tc.filter, writeErr: tc.writeErr}
			var writer Writer = base
			if tc.prefix > 0 {
				writer = &recoveringWriter{prefixWriter: base, prefix: tc.prefix, err: tc.recoverErr}
			}
			thread := &WriterThread{writer: writer, stats: &Stats{}, threadID: "test-thread"}
			var buf []types.RawRecord
			for id := range 5 {
				buf = append(buf, types.RawRecord{Data: map[string]any{"id": id}})
			}

			err := thread.flush(context.Background(), buf)

			assert.Equal(t, tc.expectedCalls, base.calls)
			for idx, record := range buf {
				assert.Equal(t, idx < tc.expectedReleased, record.Data == nil, "record %d is released once written", idx)
			}
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedFiltered, thread.stats.RecordsFiltered.Load())
		})
	}
}

// flatteningWriter flattens on push by multiplying each record's id by 10, and fails on the record
// whose id is failID with err.
type flatteningWriter struct {
	*prefixWriter
	failID int
	err    error
	panics bool // the flatten of the record whose id is failID panics
	// writeDelay holds each write back, so a close that does not wait for its flushes runs first
	writeDelay time.Duration
}

func (w *flatteningWriter) Write(ctx context.Context, records []types.RawRecord) error {
	time.Sleep(w.writeDelay)
	return w.prefixWriter.Write(ctx, records)
}

func (w *flatteningWriter) FlattenOnPush() func(record types.RawRecord) (types.Record, error) {
	return func(record types.RawRecord) (types.Record, error) {
		if w.panics && record.Data["id"] == w.failID {
			panic("bad value")
		}
		if w.err != nil && record.Data["id"] == w.failID {
			return nil, w.err
		}
		return map[string]any{"id": record.Data["id"].(int) * 10}, nil
	}
}

func newTestThread(ctx context.Context, writer Writer, batchSize int64) *WriterThread {
	thread := &WriterThread{writer: writer, stats: &Stats{}, batchSize: batchSize, streamArtifact: &writerSchema{}, group: utils.NewCGroupWithLimit(ctx, 1)}
	thread.startFlattening(ctx)
	return thread
}

func TestWriterThreadPush(t *testing.T) {
	testCases := []struct {
		name          string
		flattens      bool  // the writer flattens on push
		sourceBytes   int64 // each record's source size
		expectedCalls []string
	}{
		{
			name:          "writes records unchanged when the writer flattens at flush",
			expectedCalls: []string{"write [0 1]", "write [2 3]", "write [4]", "close"},
		},
		{
			name:          "writes every record a writer flattened on push, in push order",
			flattens:      true,
			expectedCalls: []string{"write [0 10]", "write [20 30]", "write [40]", "close"},
		},
		{
			name:          "flushes each flattened record that fills the batch bytes on its own",
			flattens:      true,
			sourceBytes:   constants.MaxDestinationBatchBytes,
			expectedCalls: []string{"write [0]", "write [10]", "write [20]", "write [30]", "write [40]", "close"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{}
			var writer Writer = base
			if tc.flattens {
				writer = &flatteningWriter{prefixWriter: base}
			}
			thread := newTestThread(t.Context(), writer, 2)

			for id := range 5 {
				require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: map[string]any{"id": id}}, tc.sourceBytes))
			}
			require.NoError(t, thread.Close(t.Context(), nil))

			assert.Equal(t, tc.expectedCalls, base.calls)
			assert.Equal(t, int64(5), thread.stats.ReadCount.Load())
			assert.Equal(t, 5*tc.sourceBytes, thread.stats.BytesRead.Load())
		})
	}
}

func TestWriterThreadPushErrors(t *testing.T) {
	testCases := []struct {
		name          string
		flattenErr    error // the flatten of record 2 fails with it
		flattenPanics bool  // the flatten of record 2 panics
		writeErr      error
		expectedErr   string // returned by the push that fails, and wrapped by Close
		expectedClose string
	}{
		{
			name:          "a failed flatten fails a later push and the close",
			flattenErr:    errors.New("bad value"),
			expectedErr:   "bad value",
			expectedClose: "failed to finish pushed records while closing: bad value",
		},
		{
			name:          "a panicking flatten fails a later push and the close",
			flattenPanics: true,
			expectedErr:   "panic recovered in flattenPushed: bad value",
			expectedClose: "failed to finish pushed records while closing: panic recovered in flattenPushed: bad value",
		},
		{
			name:          "a failed flush fails a later push and the close",
			writeErr:      errors.New("upload failed"),
			expectedErr:   "failed to write records: upload failed",
			expectedClose: "failed to flush data while closing: failed to write records: upload failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{writeErr: tc.writeErr}
			thread := newTestThread(t.Context(), &flatteningWriter{prefixWriter: base, failID: 2, err: tc.flattenErr, panics: tc.flattenPanics, writeDelay: 10 * time.Millisecond}, 1)

			var err error
			for id := 0; err == nil && id < 1000; id++ {
				err = thread.Push(t.Context(), types.RawRecord{Data: map[string]any{"id": id}}, 0)
			}
			require.EqualError(t, err, tc.expectedErr)
			require.EqualError(t, thread.Close(t.Context(), nil), tc.expectedClose)
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

			assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
			assert.Zero(t, thread.stats.ReadCount.Load(), "a failed thread's stats are rolled back")
		})
	}
}

func TestWriterThreadCloseOnAbort(t *testing.T) {
	testCases := []struct {
		name          string
		cancelsThread bool // the thread's context is canceled, as a backfill abort does; else only Close's
	}{
		{name: "the thread's context is canceled", cancelsThread: true},
		{name: "only the close context is canceled"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{}
			threadCtx, cancelThread := context.WithCancel(t.Context())
			defer cancelThread()
			thread := newTestThread(threadCtx, &flatteningWriter{prefixWriter: base, writeDelay: time.Millisecond}, 1)
			for id := range 50 {
				require.NoError(t, thread.Push(threadCtx, types.RawRecord{Data: map[string]any{"id": id}}, 0))
			}

			closeCtx, cancelClose := context.WithCancel(threadCtx)
			if tc.cancelsThread {
				cancelThread()
			}
			cancelClose()
			require.NoError(t, thread.Close(closeCtx, nil))
			assert.Error(t, thread.flattenGroup.Ctx().Err(), "Close waits for the flatten goroutine")
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

			assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
			assert.Zero(t, thread.stats.ReadCount.Load(), "an aborted thread's stats are rolled back")
		})
	}
}

// TestFlattenPushedFailsWhenFlushesStop checks that the flatten goroutine does not return nil when the
// thread's flushes stop without an error (an abort), or Close would commit records it never buffered.
func TestFlattenPushedFailsWhenFlushesStop(t *testing.T) {
	groupCtx, cancel := context.WithCancel(t.Context())
	cancel()
	thread := &WriterThread{group: utils.NewCGroupWithLimit(groupCtx, 1), flattenQueue: make(chan pushedRecord)}

	require.ErrorIs(t, thread.flattenPushed(nil), context.Canceled)
}
