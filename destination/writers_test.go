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
	"github.com/datazip-inc/olake/utils/typeutils"
)

// prefixWriter writes what it is given and logs each call flush makes, with the ids it was given.
// FilterAndDetectSchemaChange drops the records whose id is in filter. The embedded interface supplies the calls
// flush never makes.
type prefixWriter struct {
	Writer
	filter     map[int]bool
	writeErr   error
	writeDelay time.Duration // holds each write back, so a close that does not wait for its flushes runs first
	calls      []string
}

func (w *prefixWriter) FilterAndDetectSchemaChange(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	kept := make([]types.RawRecord, 0, len(records))
	for _, record := range records {
		if !w.filter[record.Data["id"].(int)] {
			kept = append(kept, record)
		}
	}
	return false, kept, nil, nil
}

func (w *prefixWriter) Write(_ context.Context, records []types.RawRecord) error {
	time.Sleep(w.writeDelay)
	w.calls = append(w.calls, fmt.Sprintf("write %v", ids(records)))
	return w.writeErr
}

// Setup gives NewWriter no schema and no state.
func (w *prefixWriter) Setup(context.Context, types.StreamInterface, any, *Options) (any, *types.MetadataState, error) {
	return nil, nil, nil
}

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

// failingValue is a value the flattener JSON-encodes, as it does every type it does not know: encoding it
// panics when panics is set, and fails otherwise.
type failingValue struct{ panics bool }

func (v failingValue) MarshalJSON() ([]byte, error) {
	if v.panics {
		panic("bad value")
	}
	return nil, errors.New("bad value")
}

// newTestThread is a writer thread of a stream with default column names, normalized or not, as NewWriter starts it.
func newTestThread(ctx context.Context, writer Writer, batchSize int64, normalized bool) *WriterThread {
	thread := &WriterThread{writer: writer, stats: &Stats{}, threadID: "test-thread", batchSize: batchSize, streamArtifact: &writerSchema{}, group: utils.NewCGroupWithLimit(ctx, 1)}
	stream := types.NewStream("users", "public", nil).Wrap(0)
	stream.StreamMetadata.Normalization = &normalized
	thread.startFlattening(ctx, stream)
	return thread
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

func TestWriterThreadPush(t *testing.T) {
	testCases := []struct {
		name          string
		normalized    bool   // the thread flattens on push
		key           string // each record's id is pushed under it
		sourceBytes   int64  // each record's source size
		expectedCalls []string
	}{
		{
			name:          "writes records as pushed when the stream is not normalized",
			key:           "id",
			expectedCalls: []string{"write [0 1]", "write [2 3]", "write [4]", "close"},
		},
		{
			name:          "flushes each flattened record that fills the batch bytes on its own",
			normalized:    true,
			key:           "ID", // flattening names it id
			sourceBytes:   constants.MaxDestinationBatchBytes,
			expectedCalls: []string{"write [0]", "write [1]", "write [2]", "write [3]", "write [4]", "close"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{}
			thread := newTestThread(t.Context(), base, 2, tc.normalized)

			for id := range 5 {
				require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: map[string]any{tc.key: id}}, tc.sourceBytes))
			}
			require.NoError(t, thread.Close(t.Context(), nil))

			assert.Equal(t, tc.expectedCalls, base.calls)
			assert.Equal(t, int64(5), thread.stats.ReadCount.Load())
			assert.Equal(t, 5*tc.sourceBytes, thread.stats.BytesRead.Load())
		})
	}
}

// TestNewWriterFlattensNormalizedStreams checks that NewWriter gives a thread the flatten goroutine only when its
// stream is normalized, and that the thread flattens the record's keys on push.
func TestNewWriterFlattensNormalizedStreams(t *testing.T) {
	for _, normalized := range []bool{false, true} {
		t.Run(fmt.Sprintf("normalized=%v", normalized), func(t *testing.T) {
			base := &prefixWriter{}
			pool := &WriterPool{stats: &Stats{}, batchSize: 10, initWriter: func(any) (Writer, func(context.Context), error) { return base, nil, nil }}
			stream := types.NewStream("users", "public", nil).Wrap(0)
			stream.StreamMetadata.Normalization = &normalized
			pool.writerSchema.Store(stream.ID(), &writerSchema{})

			thread, _, err := pool.NewWriter(t.Context(), stream)
			require.NoError(t, err)
			assert.Equal(t, normalized, thread.flattenQueue != nil)

			require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: map[string]any{"id": 1, "Name": "ada"}}, 0))
			require.NoError(t, thread.closeFlattening()) // every pushed record is buffered once it returns
			want := map[string]any{"id": 1, "Name": "ada"}
			if normalized {
				want = map[string]any{"id": 1, "name": "ada"}
			}
			require.Len(t, thread.buffer, 1)
			assert.Equal(t, want, map[string]any(thread.buffer[0].Data))
		})
	}
}

func TestWriterThreadPushErrors(t *testing.T) {
	// the flattener's own error for the bad value, so the test does not pin the JSON encoder's message
	_, flattenErr := typeutils.NewFlattener(func(key string) string { return key }).Flatten(types.Record{"value": failingValue{}})
	require.Error(t, flattenErr)

	testCases := []struct {
		name             string
		value            any // record 2 carries it
		writeErr         error
		expectedErr      string // returned by the push that fails, and wrapped by Close
		expectedCloseErr string
	}{
		{
			name:             "a failed flatten fails a later push and the close",
			value:            failingValue{},
			expectedErr:      "failed to flatten record: " + flattenErr.Error(),
			expectedCloseErr: "failed to finish pushed records while closing: failed to flatten record: " + flattenErr.Error(),
		},
		{
			name:             "a panicking flatten fails a later push and the close",
			value:            failingValue{panics: true},
			expectedErr:      "panic recovered in flattenPushed: bad value",
			expectedCloseErr: "failed to finish pushed records while closing: panic recovered in flattenPushed: bad value",
		},
		{
			name:             "a failed flush fails a later push and the close",
			writeErr:         errors.New("upload failed"),
			expectedErr:      "failed to write records: upload failed",
			expectedCloseErr: "failed to flush data while closing: failed to write records: upload failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{writeErr: tc.writeErr, writeDelay: 10 * time.Millisecond}
			thread := newTestThread(t.Context(), base, 1, true)

			var err error
			for id := 0; err == nil && id < 1000; id++ {
				data := map[string]any{"id": id}
				if id == 2 && tc.value != nil {
					data["value"] = tc.value
				}
				err = thread.Push(t.Context(), types.RawRecord{Data: data}, 0)
			}
			require.EqualError(t, err, tc.expectedErr)
			require.EqualError(t, thread.Close(t.Context(), nil), tc.expectedCloseErr)
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

			assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
			assert.Zero(t, thread.stats.ReadCount.Load(), "a failed thread's stats are rolled back")
		})
	}
}

// TestWriterThreadCloseOnAbort checks that a Close whose context is canceled waits for the flatten goroutine,
// runs no flush after closing the writer, and rolls back the thread's stats.
func TestWriterThreadCloseOnAbort(t *testing.T) {
	base := &prefixWriter{writeDelay: time.Millisecond}
	thread := newTestThread(t.Context(), base, 1, true)
	for id := range 50 {
		require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: map[string]any{"id": id}}, 0))
	}

	closeCtx, cancelClose := context.WithCancel(t.Context())
	cancelClose()
	require.NoError(t, thread.Close(closeCtx, nil))
	assert.Error(t, thread.flattenGroup.Ctx().Err(), "Close waits for the flatten goroutine")
	_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

	assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
	assert.Zero(t, thread.stats.ReadCount.Load(), "an aborted thread's stats are rolled back")
}

// TestFlattenPushedFailsWhenFlushesStop checks that the flatten goroutine does not return nil when the
// thread's flushes stop without an error (an abort), or Close would commit records it never buffered.
func TestFlattenPushedFailsWhenFlushesStop(t *testing.T) {
	groupCtx, cancel := context.WithCancel(t.Context())
	cancel()
	thread := &WriterThread{group: utils.NewCGroupWithLimit(groupCtx, 1), flattenQueue: make(chan pushedRecord)}

	require.ErrorIs(t, thread.flattenPushed(nil), context.Canceled)
}
