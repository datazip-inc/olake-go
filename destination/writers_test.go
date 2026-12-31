package destination

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/indexdb"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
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

// dropTestDestination is the destination type TestDropStreams registers.
const dropTestDestination types.DestinationType = "destination-drop-test"

// droppingWriter logs each stream it drops into events, then fails the drop with dropErr.
type droppingWriter struct {
	Writer
	dropErr error
	events  *[]string
}

func (w droppingWriter) DropStreams(_ context.Context, streams []types.StreamInterface) error {
	for _, stream := range streams {
		*w.events = append(*w.events, "drop "+stream.ID())
	}
	return w.dropErr
}

func TestDropStreams(t *testing.T) {
	t.Setenv(constants.IndexDBDir, t.TempDir())
	tableLocked := errors.New("table is locked")
	catalogDown := errors.New("catalog unreachable")
	streams := []types.StreamInterface{
		types.NewStream("a", "db", nil).Wrap(0),
		types.NewStream("b", "db", nil).Wrap(0),
	}

	testCases := []struct {
		name        string
		destination types.DestinationType
		streams     []types.StreamInterface
		startErr    error
		dropErr     error
		// wantEvents are the destination's starts, drops and shutdowns, in order
		wantEvents []string
		wantErr    string
		wantCode   string
	}{
		{
			name:        "no stream to drop leaves the destination untouched",
			destination: dropTestDestination,
		},
		{
			name:        "the streams are dropped, then the destination shuts down",
			destination: dropTestDestination,
			streams:     streams,
			wantEvents:  []string{"start", "drop db.a", "drop db.b", "shutdown"},
		},
		{
			name:        "a failed drop is reported, and the destination still shuts down",
			destination: dropTestDestination,
			streams:     streams,
			dropErr:     tableLocked,
			wantEvents:  []string{"start", "drop db.a", "drop db.b", "shutdown"},
			wantErr:     "failed to drop streams: table is locked",
		},
		{
			name:        "a destination that fails to start drops nothing",
			destination: dropTestDestination,
			streams:     streams,
			startErr:    catalogDown,
			wantEvents:  []string{"start"},
			wantErr:     "failed to initialize destination: catalog unreachable",
		},
		{
			name:        "a destination type no writer serves is refused",
			destination: "no-such-destination",
			streams:     streams,
			wantErr:     "invalid destination type has been passed [no-such-destination]",
			wantCode:    "destination.type_invalid",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			RegisteredWriters[dropTestDestination] = func(any) (Writer, func(context.Context), error) {
				events = append(events, "start")
				if tc.startErr != nil {
					return nil, nil, tc.startErr
				}
				return droppingWriter{dropErr: tc.dropErr, events: &events}, func(context.Context) { events = append(events, "shutdown") }, nil
			}
			t.Cleanup(func() { delete(RegisteredWriters, dropTestDestination) })

			err := DropStreams(t.Context(), &types.WriterConfig{Type: tc.destination}, tc.streams)

			assert.Equal(t, tc.wantEvents, events)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantCode != "" {
					assert.Equal(t, tc.wantCode, errs.From(err).Code)
				}
				return
			}
			require.NoError(t, err)
		})
	}
}

// poolTestDestination is the destination type the pool tests serve with poolTestWriter.
const poolTestDestination types.DestinationType = "destination-pool-test"

// poolTestEvents logs what the pool tests' destination was asked to do, in order.
type poolTestEvents struct {
	mu     sync.Mutex
	events []string
}

func (e *poolTestEvents) add(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, fmt.Sprintf(format, args...))
}

func (e *poolTestEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

// poolTestWriter is the destination behind the pool tests: a call whose error field is set fails
// with it. Schemas are strings, so a test can tell which call produced the one a thread is handed.
type poolTestWriter struct {
	Writer
	events     *poolTestEvents
	setupErr   error
	filterErr  error
	evolve     bool
	evolveErr  error
	writeDelay time.Duration // slows each Write, so a Close that does not wait for its flushes is caught
	writeErr   error
	panicWrite bool
	closeErr   error
}

func (w *poolTestWriter) Check(context.Context) error { return nil }

func (w *poolTestWriter) Setup(_ context.Context, stream types.StreamInterface, schema any, opts *Options) (any, *types.MetadataState, error) {
	w.events.add("setup %s schema=%v indexed=%t", stream.ID(), schema, opts.TableIndex != nil)
	if w.setupErr != nil {
		return nil, nil, w.setupErr
	}
	return "table schema", &types.MetadataState{ID: "thread-1"}, nil
}

func (w *poolTestWriter) FilterAndDetectSchemaChange(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	return w.evolve, records, "record schema", w.filterErr
}

func (w *poolTestWriter) EvolveSchema(_ context.Context, tableSchema, recordSchema any) (any, error) {
	w.events.add("evolve %v with %v", tableSchema, recordSchema)
	if w.evolveErr != nil {
		return nil, w.evolveErr
	}
	return "evolved schema", nil
}

func (w *poolTestWriter) Write(_ context.Context, records []types.RawRecord) error {
	if w.panicWrite {
		panic("encoder bug")
	}
	time.Sleep(w.writeDelay)
	w.events.add("write %v", ids(records))
	return w.writeErr
}

func (w *poolTestWriter) Close(ctx context.Context, _ any) error {
	w.events.add("close canceled=%t", ctx.Err() != nil)
	return w.closeErr
}

// servePoolTestWriter serves destinationType with writer for the rest of t, logging its shutdown.
// The pool's own start fails with poolStartErr, and each thread's start with threadStartErr.
func servePoolTestWriter(t *testing.T, destinationType types.DestinationType, writer *poolTestWriter, poolStartErr, threadStartErr error) {
	t.Helper()
	previous, registered := RegisteredWriters[destinationType]
	RegisteredWriters[destinationType] = func(config any) (Writer, func(context.Context), error) {
		if config == nil {
			return writer, nil, threadStartErr
		}
		if poolStartErr != nil {
			return nil, nil, poolStartErr
		}
		return writer, func(context.Context) { writer.events.add("shutdown") }, nil
	}
	t.Cleanup(func() {
		delete(RegisteredWriters, destinationType)
		if registered {
			RegisteredWriters[destinationType] = previous
		}
	})
}

// poolTestStreams returns shop.orders set to write positional deletes, which on Iceberg need a table index.
func poolTestStreams() *types.ConfiguredStream {
	orders := types.NewStream("orders", "shop", nil).Wrap(0)
	position, appendMode := string(types.UpdateTypePosition), false
	orders.StreamMetadata.UpdateType = &position
	orders.StreamMetadata.AppendMode = &appendMode
	return orders
}

func poolTestRecord(id int) types.RawRecord {
	return types.RawRecord{Data: map[string]any{"id": id}}
}

func TestNewWriterPool(t *testing.T) {
	catalogDown := errors.New("catalog unreachable")
	testCases := []struct {
		name        string
		destination types.DestinationType
		startErr    error
		// indexDirIsFile points the index folder at a file, so no index can open
		indexDirIsFile bool
		wantErr        string
		wantEvents     []string
	}{
		{
			name:        "a positional-delete stream on Iceberg gets a table index its threads share",
			destination: types.Iceberg,
			wantEvents:  []string{"setup shop.orders schema=<nil> indexed=true"},
		},
		{
			name:        "a stream on another destination gets no index",
			destination: poolTestDestination,
			wantEvents:  []string{"setup shop.orders schema=<nil> indexed=false"},
		},
		{
			name:        "a destination that fails to start",
			destination: poolTestDestination,
			startErr:    catalogDown,
			wantErr:     "failed to initialize destination: catalog unreachable",
		},
		{
			name:           "an index that cannot open fails the pool and shuts the destination down",
			destination:    types.Iceberg,
			indexDirIsFile: true,
			wantErr:        "failed to create stream index directory",
			wantEvents:     []string{"shutdown"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			indexDir := t.TempDir()
			if tc.indexDirIsFile {
				indexDir = filepath.Join(indexDir, "index-file")
				require.NoError(t, os.WriteFile(indexDir, nil, 0o600))
			}
			t.Setenv(constants.IndexDBDir, indexDir)
			writer := &poolTestWriter{events: &poolTestEvents{}}
			servePoolTestWriter(t, tc.destination, writer, tc.startErr, nil)
			orders := poolTestStreams()

			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: tc.destination, WriterConfig: map[string]any{}}, []types.StreamInterface{orders}, 10)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, pool)
				assert.Equal(t, tc.wantEvents, writer.events.list())
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { pool.Shutdown(context.Background()) })
			_, _, err = pool.NewWriter(t.Context(), orders)
			require.NoError(t, err)
			assert.Equal(t, tc.wantEvents, writer.events.list())
		})
	}
}

func TestWriterPoolShutdown(t *testing.T) {
	testCases := []struct {
		name        string
		destination types.DestinationType
		wantEvents  []string
	}{
		{
			name:        "closes the stream's table index and shuts the destination down",
			destination: types.Iceberg,
			wantEvents:  []string{"shutdown"},
		},
		{
			name:        "a destination without an index only shuts down",
			destination: poolTestDestination,
			wantEvents:  []string{"shutdown"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(constants.IndexDBDir, t.TempDir())
			writer := &poolTestWriter{events: &poolTestEvents{}}
			servePoolTestWriter(t, tc.destination, writer, nil, nil)
			orders := poolTestStreams()
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: tc.destination, WriterConfig: map[string]any{}}, []types.StreamInterface{orders}, 10)
			require.NoError(t, err)

			pool.Shutdown(context.Background())

			assert.Equal(t, tc.wantEvents, writer.events.list())
			// pebble refuses to open an index this process still holds, so this proves it was closed
			index, err := indexdb.Open(orders)
			require.NoError(t, err)
			require.NoError(t, index.Close())
		})
	}
}

func TestWriterPoolNewWriter(t *testing.T) {
	notReady := errors.New("JVM not ready")
	tableLocked := errors.New("table is locked")
	testCases := []struct {
		name           string
		stream         types.StreamInterface
		threads        int
		threadStartErr error
		setupErr       error
		wantState      *types.MetadataState
		wantEvents     []string
		wantErr        string
	}{
		{
			name:      "each thread gets the 2PC state, and later threads the first thread's table schema",
			stream:    poolTestStreams(),
			threads:   2,
			wantState: &types.MetadataState{ID: "thread-1"},
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a stream the pool was not built for",
			stream:  types.NewStream("refunds", "shop", nil).Wrap(0),
			threads: 1,
			wantErr: "failed to get stream artifacts for stream[shop.refunds]",
		},
		{
			name:           "a thread whose writer cannot start",
			stream:         poolTestStreams(),
			threads:        1,
			threadStartErr: notReady,
			wantErr:        "failed to setup writer thread: failed to initialize writer: JVM not ready",
		},
		{
			name:       "a table the writer cannot set up",
			stream:     poolTestStreams(),
			threads:    1,
			setupErr:   tableLocked,
			wantEvents: []string{"setup shop.orders schema=<nil> indexed=false"},
			wantErr:    "failed to setup writer thread: failed to create writer thread: table is locked",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			writer := &poolTestWriter{events: &poolTestEvents{}, setupErr: tc.setupErr}
			servePoolTestWriter(t, poolTestDestination, writer, nil, tc.threadStartErr)
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: poolTestDestination, WriterConfig: map[string]any{}}, []types.StreamInterface{poolTestStreams()}, 10)
			require.NoError(t, err)

			var state *types.MetadataState
			for range tc.threads {
				if _, state, err = pool.NewWriter(t.Context(), tc.stream); err != nil {
					break
				}
			}

			assert.Equal(t, tc.wantEvents, writer.events.list())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, state)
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

// TestWriterThreadPushCanceled checks that a canceled read pushes nothing, also when Push waits for a slow write to
// free the flatten queue.
func TestWriterThreadPushCanceled(t *testing.T) {
	testCases := []struct {
		name          string
		normalized    bool
		canceledFirst bool // the read is canceled before the first push
	}{
		{
			name:          "a canceled read pushes nothing",
			canceledFirst: true,
		},
		{
			name:       "canceling a read releases a Push that waits for a slow write",
			normalized: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				thread := newTestThread(t, &prefixWriter{writeDelay: time.Hour}, 1, tc.normalized, false)
				ctx, cancel := context.WithCancel(t.Context())
				if tc.canceledFirst {
					cancel()
				}
				var pushErr error
				go func() {
					for id := 0; pushErr == nil; id++ {
						pushErr = thread.Push(ctx, types.RawRecord{Data: map[string]any{"id": id}}, 0)
					}
				}()
				synctest.Wait() // the writer holds the first record, so the queue fills and Push waits
				cancel()
				synctest.Wait()

				require.ErrorIs(t, pushErr, context.Canceled)
				require.NoError(t, thread.Close(ctx, nil))
				assert.Zero(t, thread.stats.ReadCount.Load(), "an aborted thread's stats are rolled back")
			})
		})
	}
}

func TestWriterThreadPushErrors(t *testing.T) {
	// the flattener's own error for the bad value, so the test does not pin the JSON encoder's message
	_, flattenErr := typeutils.NewFlattener(func(key string) string { return key }).Flatten(types.Record{"value": failingValue{}})
	require.Error(t, flattenErr)

	testCases := []struct {
		name             string
		normalized       bool // the thread flattens
		value            any  // record 2 carries it
		records          int  // pushed until a push fails, or this many (1000 if 0)
		writeErr         error
		expectedErr      string // returned by the push that fails (none if empty), and wrapped by Close
		expectedCloseErr string
	}{
		{
			name:             "a failed flatten fails a later push and the close",
			normalized:       true,
			value:            failingValue{},
			expectedErr:      "failed to flatten record: " + flattenErr.Error(),
			expectedCloseErr: "failed to flush data while closing: failed to flatten record: " + flattenErr.Error(),
		},
		{
			name:             "a panicking flatten fails a later push and the close",
			normalized:       true,
			value:            failingValue{panics: true},
			expectedErr:      "panic recovered in flatten: bad value",
			expectedCloseErr: "failed to flush data while closing: panic recovered in flatten: bad value",
		},
		{
			name:             "a failed flatten of the last record fails the close",
			normalized:       true,
			value:            failingValue{},
			records:          3,
			expectedCloseErr: "failed to flush data while closing: failed to flatten record: " + flattenErr.Error(),
		},
		{
			name:             "a failed flush fails a later push and the close",
			normalized:       true,
			writeErr:         errors.New("upload failed"),
			expectedErr:      "failed to write records: upload failed",
			expectedCloseErr: "failed to flush data while closing: failed to write records: upload failed",
		},
		{
			name:             "a failed flush of a thread that does not flatten fails a later push and the close",
			writeErr:         errors.New("upload failed"),
			expectedErr:      "failed to write records: upload failed",
			expectedCloseErr: "failed to flush data while closing: failed to write records: upload failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{writeErr: tc.writeErr, writeDelay: 10 * time.Millisecond}
			thread := newTestThread(t, base, 1, tc.normalized, false)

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

// TestWriterThreadClose checks what a thread writes and commits when it closes, which schema the stream keeps for its
// next thread, and that a failed or aborted thread commits nothing, waits for its flushes and the flatten goroutine,
// and rolls its stats back.
func TestWriterThreadClose(t *testing.T) {
	badRecord := errors.New("bad record")
	columnClash := errors.New("column type clash")
	commitRefused := errors.New("commit refused")
	uploadFailed := errors.New("upload failed")
	testCases := []struct {
		name       string
		writer     *poolTestWriter
		normalized bool  // the thread flattens
		batchSize  int64 // 10 if 0
		pushes     int
		aborted    bool
		wantErr    string
		// wantEvents are every call the destination gets, the next thread's setup last; unchecked when nil
		wantEvents []string
		// wantRead is the read count left once the thread closed: it drops what never committed
		wantRead int64
	}{
		{
			name:   "writes what is left, then commits",
			writer: &poolTestWriter{},
			pushes: 2,
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1 2]", "close canceled=false",
				"setup shop.orders schema=table schema indexed=false",
			},
			wantRead: 2,
		},
		{
			name:   "a schema change is evolved into the stream's schema before the write",
			writer: &poolTestWriter{evolve: true},
			pushes: 2,
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "evolve table schema with record schema", "write [1 2]", "close canceled=false",
				"setup shop.orders schema=evolved schema indexed=false",
			},
			wantRead: 2,
		},
		{
			name:    "records the writer cannot filter fail the close and are not counted",
			writer:  &poolTestWriter{filterErr: badRecord},
			pushes:  2,
			wantErr: "failed to flush data while closing: failed to filter records and detect schema change: bad record",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a schema change that cannot be evolved fails the close",
			writer:  &poolTestWriter{evolve: true, evolveErr: columnClash},
			pushes:  2,
			wantErr: "failed to flush data while closing: failed to evolve schema: column type clash",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "evolve table schema with record schema", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a writer that panics fails the close instead of the process",
			writer:  &poolTestWriter{panicWrite: true},
			pushes:  2,
			wantErr: "failed to flush data while closing: panic recovered in flush: encoder bug",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a failing last part batch fails the close",
			writer:  &poolTestWriter{writeErr: uploadFailed},
			pushes:  1,
			wantErr: "failed to flush data while closing: failed to write records: upload failed",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1]", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:       "a failing last part batch of a normalized thread fails the close",
			writer:     &poolTestWriter{writeErr: uploadFailed},
			normalized: true,
			pushes:     1,
			wantErr:    "failed to flush data while closing: failed to write records: upload failed",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1]", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:      "a flush failing after the last push fails the close",
			writer:    &poolTestWriter{writeErr: uploadFailed, writeDelay: time.Millisecond},
			batchSize: 1,
			pushes:    1,
			wantErr:   "failed to flush data while closing: failed to write records: upload failed",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1]", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:       "a flush failing after the last push to a normalized thread fails the close",
			writer:     &poolTestWriter{writeErr: uploadFailed, writeDelay: time.Millisecond},
			normalized: true,
			batchSize:  1,
			pushes:     1,
			wantErr:    "failed to flush data while closing: failed to write records: upload failed",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1]", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:       "an idle normalized thread closes without writing",
			writer:     &poolTestWriter{},
			normalized: true,
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=false",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "an aborted close releases the writer without writing or committing",
			writer:  &poolTestWriter{closeErr: commitRefused},
			pushes:  2,
			aborted: true,
			wantErr: "failed to close writer: commit refused",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:       "an aborted close waits for the flatten goroutine",
			writer:     &poolTestWriter{writeDelay: time.Millisecond},
			normalized: true,
			batchSize:  1,
			pushes:     50,
			aborted:    true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.writer.events = &poolTestEvents{}
			servePoolTestWriter(t, poolTestDestination, tc.writer, nil, nil)
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: poolTestDestination, WriterConfig: map[string]any{}}, []types.StreamInterface{poolTestStreams()}, cmp.Or(tc.batchSize, 10))
			require.NoError(t, err)
			stream := poolTestStreams()
			stream.StreamMetadata.Normalization = &tc.normalized
			thread, _, err := pool.NewWriter(t.Context(), stream)
			require.NoError(t, err)
			for id := 1; id <= tc.pushes; id++ {
				require.NoError(t, thread.Push(t.Context(), poolTestRecord(id), 0))
			}
			closeCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.aborted {
				cancel()
			}

			err = thread.Close(closeCtx, nil)
			_ = thread.group.Block() // lets a flush Close left running finish, to be caught below
			// the next thread shows which schema the stream kept
			_, _, nextErr := pool.NewWriter(t.Context(), poolTestStreams())
			require.NoError(t, nextErr)

			events := tc.writer.events.list()
			assert.True(t, strings.HasPrefix(events[len(events)-2], "close"), "no flush runs after the writer is closed: %v", events)
			if tc.wantEvents != nil {
				assert.Equal(t, tc.wantEvents, events)
			}
			assert.Equal(t, tc.wantRead, pool.GetStats().ReadCount.Load())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// Columns with one destination name must fail the sync even when no single thread sees both.
func TestWriterThreadsShareColumnNames(t *testing.T) {
	testCases := []struct {
		name        string
		knownColumn string           // in the stream's schema before the sync
		records     []map[string]any // one per thread
		expectedErr string
	}{
		{
			name:        "two new columns in different threads",
			records:     []map[string]any{{"userId": 1}, {"UserId": 2}},
			expectedErr: `columns "userId" and "UserId" both resolve to [userid]`,
		},
		{
			name:        "a new column clashes with a known one no thread sees",
			knownColumn: "userId",
			records:     []map[string]any{{"UserId": 2}},
			expectedErr: `columns "userId" and "UserId" both resolve to [userid]`,
		},
		{
			name:        "the same column in different threads",
			knownColumn: "userId",
			records:     []map[string]any{{"userId": 1}, {"userId": 2}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			normalized := true
			pool := &WriterPool{stats: &Stats{}, batchSize: 10, initWriter: func(any) (Writer, func(context.Context), error) { return &prefixWriter{}, nil, nil }}
			stream := types.NewStream("users", "public", nil)
			if tc.knownColumn != "" {
				stream.UpsertField(tc.knownColumn, types.Int64, true, false)
			}
			configured := stream.Wrap(0)
			configured.StreamMetadata.Normalization = &normalized
			pool.writerSchema.Store(configured.ID(), &writerSchema{})

			var err error
			for _, data := range tc.records {
				thread, _, newErr := pool.NewWriter(t.Context(), configured)
				require.NoError(t, newErr)
				data["id"] = 0
				require.NoError(t, thread.Push(t.Context(), types.RawRecord{Data: data}, 0))
				err = errors.Join(err, thread.Close(t.Context(), nil))
			}
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.expectedErr)
		})
	}
}
