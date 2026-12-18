package destination

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// prefixWriter logs each Write, with the ids it was given, and Close. FilterAndDetectSchemaChange drops the records
// whose id is in filter. The embedded interface supplies the calls these tests never make.
type prefixWriter struct {
	Writer
	filter      map[int]bool
	writeErr    error
	writeDelay  time.Duration // slows each Write, so a Close that does not wait for its flushes is caught
	calls       []string
	written     []types.RawRecord // every record Write got
	closeCtxErr error             // the error of the context Close got; a canceled one tells the writer not to commit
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
	w.written = append(w.written, records...)
	return w.writeErr
}

// Setup gives NewWriter no schema and no state.
func (w *prefixWriter) Setup(context.Context, types.StreamInterface, any, *Options) (any, *types.MetadataState, error) {
	return nil, nil, nil
}

// Close logs the close, so a test can check that no flush runs after it, and keeps its context's error.
func (w *prefixWriter) Close(ctx context.Context, _ any) error {
	w.calls = append(w.calls, "close")
	w.closeCtxErr = ctx.Err()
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

// newTestThread is a writer thread NewWriter starts for a stream, normalized or not.
func newTestThread(t *testing.T, writer Writer, batchSize int64, normalized, sourceColumnNames bool) *WriterThread {
	t.Helper()
	pool := &WriterPool{stats: &Stats{}, batchSize: batchSize, initWriter: func(any) (Writer, func(context.Context), error) { return writer, nil, nil }}
	stream := types.NewStream("users", "public", nil).Wrap(0)
	stream.StreamMetadata.Normalization = &normalized
	stream.StreamMetadata.UseSourceColumnNames = sourceColumnNames
	pool.writerSchema.Store(stream.ID(), &writerSchema{})
	thread, _, err := pool.NewWriter(t.Context(), stream, WithThreadID("test-thread"))
	require.NoError(t, err)
	return thread
}

func TestFlushWritesRecoveredPrefixesInOrder(t *testing.T) {
	testCases := []struct {
		name             string
		canceled         bool // an earlier flush of the thread failed
		prefix           int  // records each RecoverUnavailableValues hands over; 0 for a writer that recovers nothing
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
		{
			name:        "a flush queued behind a failed one writes nothing",
			canceled:    true,
			expectedErr: "context canceled",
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

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			err := thread.flush(ctx, buf)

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
	batches := []string{"write [0 1]", "write [2 3]", "write [4]", "close"} // the last part batch is written at close
	testCases := []struct {
		name              string
		normalized        bool // the thread flattens
		sourceColumnNames bool
		batchSize         int64
		sourceBytes       int64          // each record's source size
		data              map[string]any // each record's columns beside its id
		expectedData      map[string]any
	}{
		{
			name:         "writes records as pushed when the stream is not normalized",
			batchSize:    2,
			data:         map[string]any{"Doc": map[string]any{"a": 1}},
			expectedData: map[string]any{"Doc": map[string]any{"a": 1}},
		},
		{
			name:         "writes records flattened under destination names when the stream is normalized",
			normalized:   true,
			batchSize:    2,
			data:         map[string]any{"Doc": map[string]any{"a": 1}},
			expectedData: map[string]any{"doc": `{"a":1}`},
		},
		{
			name:              "keeps source names when a normalized stream uses them",
			normalized:        true,
			sourceColumnNames: true,
			batchSize:         2,
			data:              map[string]any{"Doc": map[string]any{"a": 1}},
			expectedData:      map[string]any{"Doc": `{"a":1}`},
		},
		{
			name:        "flushes flattened records whose source bytes fill a batch",
			normalized:  true,
			batchSize:   10,
			sourceBytes: constants.MaxDestinationBatchBytes / 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{}
			thread := newTestThread(t, base, tc.batchSize, tc.normalized, tc.sourceColumnNames)

			var expected []types.RawRecord
			for id := range 5 {
				data, expectedData := map[string]any{"id": id}, map[string]any{"id": id}
				maps.Copy(data, tc.data)
				maps.Copy(expectedData, tc.expectedData)
				olakeColumns := map[string]any{constants.OlakeID: fmt.Sprint(id)}
				require.NoError(t, thread.Push(t.Context(), types.CreateRawRecord(data, olakeColumns, []string{"Body"}), tc.sourceBytes))
				// olake and unavailable columns reach the writer as pushed: the resolver names unavailable columns
				expected = append(expected, types.CreateRawRecord(expectedData, olakeColumns, []string{"Body"}))
			}
			require.NoError(t, thread.Close(t.Context(), nil))

			assert.Equal(t, batches, base.calls)
			assert.Equal(t, expected, base.written)
			assert.Equal(t, int64(5), thread.stats.ReadCount.Load())
			assert.Equal(t, 5*tc.sourceBytes, thread.stats.BytesRead.Load())
		})
	}
}

// TestWriterThreadPushCanceledWhileQueueFull checks that canceling a read releases a Push that waits for a slow write.
func TestWriterThreadPushCanceledWhileQueueFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		thread := newTestThread(t, &prefixWriter{writeDelay: time.Hour}, 1, true, false)
		ctx, cancel := context.WithCancel(t.Context())
		pushed, pushErr := 0, error(nil)
		go func() {
			for ; pushErr == nil; pushed++ {
				pushErr = thread.Push(ctx, types.RawRecord{Data: map[string]any{"id": pushed}}, 0)
			}
		}()
		synctest.Wait() // the writer holds the first record, so the queue is full and Push waits
		require.NoError(t, pushErr)
		cancel()
		synctest.Wait()

		require.ErrorIs(t, pushErr, context.Canceled)
		require.NoError(t, thread.Close(ctx, nil))
		assert.Zero(t, thread.stats.ReadCount.Load(), "an aborted thread's stats are rolled back")
	})
}

func TestWriterThreadPushErrors(t *testing.T) {
	// the flattener's own error for the bad value, so the test does not pin the JSON encoder's message
	_, flattenErr := typeutils.NewFlattener(func(key string) string { return key }).Flatten(types.Record{"value": failingValue{}})
	require.Error(t, flattenErr)

	testCases := []struct {
		name             string
		value            any // record 2 carries it
		records          int // pushed until a push fails, or this many (1000 if 0)
		writeErr         error
		expectedErr      string // returned by the push that fails (none if empty), and wrapped by Close
		expectedCloseErr string
	}{
		{
			name:             "a failed flatten fails a later push and the close",
			value:            failingValue{},
			expectedErr:      "failed to flatten record: " + flattenErr.Error(),
			expectedCloseErr: "failed to flush data while closing: failed to flatten record: " + flattenErr.Error(),
		},
		{
			name:             "a panicking flatten fails a later push and the close",
			value:            failingValue{panics: true},
			expectedErr:      "panic recovered in flatten: bad value",
			expectedCloseErr: "failed to flush data while closing: panic recovered in flatten: bad value",
		},
		{
			name:             "a failed flatten of the last record fails the close",
			value:            failingValue{},
			records:          3,
			expectedCloseErr: "failed to flush data while closing: failed to flatten record: " + flattenErr.Error(),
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
			thread := newTestThread(t, base, 1, true, false)

			var err error
			for id := 0; err == nil && id < cmp.Or(tc.records, 1000); id++ {
				data := map[string]any{"id": id}
				if id == 2 && tc.value != nil {
					data["value"] = tc.value
				}
				err = thread.Push(t.Context(), types.RawRecord{Data: data}, 0)
			}
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
			} else {
				require.NoError(t, err)
			}
			require.EqualError(t, thread.Close(t.Context(), nil), tc.expectedCloseErr)
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

			assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
			assert.ErrorIs(t, base.closeCtxErr, context.Canceled, "a failed thread's writer closes without committing")
			assert.Zero(t, thread.stats.ReadCount.Load(), "a failed thread's stats are rolled back")
		})
	}
}

// TestWriterThreadClose checks that Close reports a flush that fails after the last push returned and a last part batch
// that fails, that an idle thread closes without writing, and that an aborted Close waits for the flatten goroutine. No
// flush runs after the writer is closed, and a failed or aborted thread's stats are rolled back.
func TestWriterThreadClose(t *testing.T) {
	testCases := []struct {
		name          string
		normalized    bool
		batchSize     int64 // 1 if 0: every push fills a batch
		pushes        int
		writeErr      error
		abort         bool // Close gets a canceled context
		expectedErr   string
		expectedCalls []string // when set, every call the writer gets
	}{
		{
			name:          "a flush failing after the last push fails the close",
			pushes:        1,
			writeErr:      errors.New("upload failed"),
			expectedErr:   "failed to flush data while closing: failed to write records: upload failed",
			expectedCalls: []string{"write [0]", "close"},
		},
		{
			name:          "a flush failing after the last push to a normalized thread fails the close",
			normalized:    true,
			pushes:        1,
			writeErr:      errors.New("upload failed"),
			expectedErr:   "failed to flush data while closing: failed to write records: upload failed",
			expectedCalls: []string{"write [0]", "close"},
		},
		{
			name:          "a failing last part batch fails the close",
			batchSize:     10,
			pushes:        1,
			writeErr:      errors.New("upload failed"),
			expectedErr:   "failed to flush data while closing: failed to write records: upload failed",
			expectedCalls: []string{"write [0]", "close"},
		},
		{
			name:          "a failing last part batch of a normalized thread fails the close",
			normalized:    true,
			batchSize:     10,
			pushes:        1,
			writeErr:      errors.New("upload failed"),
			expectedErr:   "failed to flush data while closing: failed to write records: upload failed",
			expectedCalls: []string{"write [0]", "close"},
		},
		{
			name:          "an idle normalized thread closes without writing",
			normalized:    true,
			expectedCalls: []string{"close"},
		},
		{
			name:       "an aborted close waits for the flatten goroutine",
			normalized: true,
			pushes:     50,
			abort:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{writeErr: tc.writeErr, writeDelay: time.Millisecond}
			thread := newTestThread(t, base, cmp.Or(tc.batchSize, 1), tc.normalized, false)
			for id := range tc.pushes {
				require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: map[string]any{"id": id}}, 0))
			}

			closeCtx, cancelClose := context.WithCancel(t.Context())
			defer cancelClose()
			if tc.abort {
				cancelClose()
			}
			err := thread.Close(closeCtx, nil)
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
			} else {
				require.NoError(t, err)
			}
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below

			assert.Equal(t, "close", base.calls[len(base.calls)-1], "no flush runs after the writer is closed")
			if tc.expectedCalls != nil {
				assert.Equal(t, tc.expectedCalls, base.calls)
			}
			assert.Zero(t, thread.stats.ReadCount.Load(), "a failed or aborted thread's stats are rolled back")
			assert.Equal(t, tc.abort || tc.expectedErr != "", base.closeCtxErr != nil, "the writer commits only when Close succeeds")
		})
	}
}
