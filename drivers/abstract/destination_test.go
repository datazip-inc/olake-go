package abstract

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pipeline"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeEngine is the destination the driver tests run the real pipeline against. It records what
// reaches it: one fakeWriter per unit of work.
type fakeEngine struct {
	prev      *types.MetadataState // the committed state every NewWriter returns
	failOn    string               // NewWriter fails for this stream ID
	commitErr error                // returned by every Commit

	mu      sync.Mutex
	writers []*fakeWriter
}

func (e *fakeEngine) ValidateTable(destination.TableSettings) error { return nil }
func (e *fakeEngine) Check(context.Context) error                   { return nil }

func (e *fakeEngine) OpenTable(_ context.Context, settings destination.TableSettings) (destination.Table, error) {
	return &fakeTable{engine: e, key: settings.Ref.Key, schema: settings.Schema}, nil
}

func (e *fakeEngine) DropTables(context.Context, []destination.TableRef) error { return nil }

func (e *fakeEngine) Close(context.Context) error { return nil }

func (e *fakeEngine) writerList() []*fakeWriter {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]*fakeWriter(nil), e.writers...)
}

type fakeTable struct {
	engine *fakeEngine
	key    string

	mu     sync.Mutex
	schema *arrow.Schema
}

func (t *fakeTable) Schema() *arrow.Schema {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.schema
}

func (t *fakeTable) NewWriter(_ context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	if t.key == t.engine.failOn {
		return nil, nil, errors.New("table unavailable")
	}
	w := &fakeWriter{table: t, opts: opts}
	t.engine.mu.Lock()
	t.engine.writers = append(t.engine.writers, w)
	t.engine.mu.Unlock()
	return w, t.engine.prev, nil
}

func (t *fakeTable) Close(context.Context) error { return nil }

// fakeWriter keeps the _op_type of every row written, and how the unit ended.
type fakeWriter struct {
	destination.NoUnavailableValues

	table *fakeTable
	opts  destination.WriterOptions

	ops          []string
	commits      int
	commitState  *types.MetadataState
	commitCtxErr error
	aborted      bool
}

func (w *fakeWriter) Write(_ context.Context, rec arrow.RecordBatch) error {
	defer rec.Release()
	idx := rec.Schema().FieldIndices(constants.OpType)
	if len(idx) == 0 {
		return errors.New("record has no _op_type column")
	}
	ops := rec.Column(idx[0]).(*array.String)
	for i := range ops.Len() {
		w.ops = append(w.ops, ops.Value(i))
	}
	return nil
}

func (w *fakeWriter) EvolveSchema(_ context.Context, proposed *arrow.Schema) (*arrow.Schema, error) {
	w.table.mu.Lock()
	defer w.table.mu.Unlock()
	w.table.schema = proposed
	return proposed, nil
}

func (w *fakeWriter) Commit(ctx context.Context, state *types.MetadataState) error {
	w.commits++
	w.commitState = state
	w.commitCtxErr = ctx.Err()
	return w.table.engine.commitErr
}

func (w *fakeWriter) Abort(context.Context) error {
	w.aborted = true
	return nil
}

// poolStream is a normalized stream "public.<name>" with an int id column and the OLake columns.
func poolStream(name string, mode types.SyncMode) *types.ConfiguredStream {
	s := types.NewStream(name, "public", nil)
	s.SyncMode = mode
	s.UpsertField("id", types.Int64, true, false)
	s.UpsertField(constants.OlakeID, types.String, false, true)
	s.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	s.UpsertField(constants.OpType, types.String, false, true)
	s.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
	cs := s.Wrap(0)
	normalization := true
	cs.StreamMetadata.Normalization = &normalization
	return cs
}

// newFakePool starts a pipeline.Pool on e with the given streams.
func newFakePool(t *testing.T, e *fakeEngine, streams ...types.StreamInterface) *pipeline.Pool {
	t.Helper()
	pool, err := pipeline.NewPool(context.Background(), e, streams, 10000)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close(context.Background())) })
	return pool
}

func TestMapChangeKindToOperationType(t *testing.T) {
	plain := poolStream("users", types.CDC)
	upsert := poolStream("events", types.CDC)
	upsert.StreamMetadata.DedupKeys = []string{"id"}

	testCases := []struct {
		name     string
		kind     string
		stream   types.StreamInterface
		expected string
	}{
		// every insert is c: the destination decides whether the insert window is open
		{name: "insert", kind: "insert", stream: plain, expected: "c"},
		{name: "unknown kind is an insert", kind: "create", stream: plain, expected: "c"},
		{name: "update", kind: "update", stream: plain, expected: "u"},
		{name: "delete", kind: "delete", stream: plain, expected: "d"},
		// dedup keys turn every non-delete into an upsert
		{name: "insert on a dedup-key stream", kind: "insert", stream: upsert, expected: "u"},
		{name: "update on a dedup-key stream", kind: "update", stream: upsert, expected: "u"},
		{name: "delete on a dedup-key stream", kind: "delete", stream: upsert, expected: "d"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, mapChangeKindToOperationType(tc.kind, tc.stream))
		})
	}
}

func TestHandleWriterCleanupClosesThreads(t *testing.T) {
	windowClosed := false

	testCases := []struct {
		name      string
		prior     error
		threadID  string
		single    bool           // one Thread (backfill, incremental) instead of a map (CDC)
		mtState   any            // the deferred metadata state; nil: none
		dedup     *bool          // the CDC run's dedup-inserts value
		commitErr error          // returned by every Commit
		state     map[string]any // stream ID → the State the unit must commit; absent: nil state
		aborted   bool           // the units abort instead of committing
		errSubstr []string
	}{
		{
			name:     "backfill: no state, committed",
			threadID: "public.a_min[1]-max[9]",
			single:   true,
		},
		{
			name:     "incremental: cursor state, committed",
			threadID: "public.a_7",
			single:   true,
			mtState:  map[string]any{"updated_at": 7},
			state:    map[string]any{"public.a": `{"updated_at":7}`},
		},
		{
			name:    "cdc: each stream gets its own state, the insert window closes",
			mtState: map[string]any{"public.a": "lsn-a", "public.b": "lsn-b"},
			dedup:   &windowClosed,
			state:   map[string]any{"public.a": "lsn-a", "public.b": "lsn-b"},
		},
		{
			name:    "cdc: a stream without a position gets no state",
			mtState: map[string]any{"public.a": "lsn-a"},
			dedup:   &windowClosed,
			state:   map[string]any{"public.a": "lsn-a"},
		},
		{
			name:      "a failed unit aborts",
			prior:     errors.New("read failed"),
			threadID:  "public.a_7",
			single:    true,
			mtState:   map[string]any{"updated_at": 7},
			aborted:   true,
			errSubstr: []string{"thread[public.a_7]", "read failed"},
		},
		{
			name:      "a state that cannot be built aborts instead of committing without it",
			threadID:  "public.a_7",
			single:    true,
			mtState:   map[string]any{"cursor": make(chan int)},
			aborted:   true,
			errSubstr: []string{"failed to set metadata state"},
		},
		{
			name:      "a failed commit is returned",
			threadID:  "public.a_7",
			single:    true,
			commitErr: errors.New("commit refused"),
			errSubstr: []string{"failed to close writer", "commit refused"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			engine := &fakeEngine{commitErr: tc.commitErr}
			streams := []types.StreamInterface{poolStream("a", types.CDC)}
			if !tc.single {
				streams = append(streams, poolStream("b", types.CDC))
			}
			pool := newFakePool(t, engine, streams...)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			threads := map[string]*pipeline.Thread{}
			for _, s := range streams {
				thread, _, err := pool.NewThread(ctx, s, pipeline.ThreadOptions{ThreadID: tc.threadID})
				require.NoError(t, err)
				threads[s.ID()] = thread
			}
			var writer any = cdcWriters{writers: threads, closeLimit: 1}
			if tc.single {
				writer = threads["public.a"]
			}
			var mtState *any
			if tc.mtState != nil {
				mtState = &tc.mtState
			}

			err := tc.prior
			handleWriterCleanup(ctx, cancel, &err, writer, tc.threadID, mtState, tc.dedup)

			if len(tc.errSubstr) == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				for _, fragment := range tc.errSubstr {
					assert.Contains(t, err.Error(), fragment)
				}
			}

			writers := engine.writerList()
			require.Len(t, writers, len(streams), "every Thread reached the engine")
			for _, w := range writers {
				streamID := w.table.key
				if tc.aborted {
					assert.True(t, w.aborted, "%s must abort", streamID)
					assert.Zero(t, w.commits, "%s must not commit", streamID)
					continue
				}
				require.Equal(t, 1, w.commits, "%s commits once", streamID)
				assert.NoError(t, w.commitCtxErr, "%s commits under a live context", streamID)

				expected, hasState := tc.state[streamID]
				if !hasState {
					assert.Nil(t, w.commitState, "%s gets no state", streamID)
					continue
				}
				require.NotNil(t, w.commitState, "%s gets a state", streamID)
				assert.Equal(t, expected, w.commitState.State)
				assert.Equal(t, tc.threadID, w.commitState.ID)
				assert.Equal(t, tc.dedup, w.commitState.DedupInserts)
			}
		})
	}
}

// cdcStub is a CDC source: StreamChanges replays changes and returns the run's final positions.
type cdcStub struct {
	stubDriver
	changes []CDCChange
	final   map[string]any
	ran     *bool
}

func (s cdcStub) StreamChanges(ctx context.Context, _ int, _ map[string]any, processFn CDCMsgFn) (any, error) {
	*s.ran = true
	for _, change := range s.changes {
		if err := processFn(ctx, change); err != nil {
			return nil, err
		}
	}
	return s.final, nil
}

// The driver sends every insert as c, whatever the committed state says about the insert window;
// the destination decides.
func TestStreamChangesSendsInsertsAsC(t *testing.T) {
	windowOpen := true

	for _, driverType := range []string{string(constants.Postgres), string(constants.Kafka)} {
		t.Run(driverType, func(t *testing.T) {
			users := poolStream("users", types.CDC)
			changedAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			ran := false
			driver := cdcStub{
				stubDriver: stubDriver{typ: driverType, cdcSupported: true},
				changes: []CDCChange{
					NewCDCChange(users, changedAt, "insert", map[string]any{"id": int64(1)}, nil, 10, nil),
					NewCDCChange(users, changedAt, "update", map[string]any{"id": int64(1)}, nil, 10, nil),
					NewCDCChange(users, changedAt, "delete", map[string]any{"id": int64(1)}, nil, 10, nil),
				},
				final: map[string]any{"public.users": "pos-3"},
				ran:   &ran,
			}
			a := NewAbstractDriver(context.Background(), driver)
			engine := &fakeEngine{prev: &types.MetadataState{State: "pos-0", DedupInserts: &windowOpen}}
			pool := newFakePool(t, engine, users)

			require.NoError(t, a.streamChanges(context.Background(), pool, 0, []types.StreamInterface{users}))
			require.True(t, ran)
			writers := engine.writerList()
			require.Len(t, writers, 1)
			w := writers[0]

			assert.Equal(t, []string{"c", "u", "d"}, w.ops)
			assert.False(t, w.opts.Backfill)
			assert.Contains(t, w.opts.ID, "public.users_")

			// committed with the run's final position, and the insert window closes
			require.Equal(t, 1, w.commits)
			assert.False(t, w.aborted)
			require.NotNil(t, w.commitState)
			assert.Equal(t, "pos-3", w.commitState.State)
			require.NotNil(t, w.commitState.DedupInserts)
			assert.False(t, *w.commitState.DedupInserts)
		})
	}
}

// A NewThread that fails must not leak the Threads made before it: the cleanup is deferred first,
// so it cancels the run and every earlier Thread aborts.
func TestStreamChangesAbortsThreadsWhenNewThreadFails(t *testing.T) {
	ran := false
	a := NewAbstractDriver(context.Background(), cdcStub{stubDriver: stubDriver{typ: "postgres", cdcSupported: true}, ran: &ran})
	engine := &fakeEngine{failOn: "public.orders"}
	streams := []types.StreamInterface{poolStream("users", types.CDC), poolStream("orders", types.CDC)}
	pool := newFakePool(t, engine, streams...)

	err := a.streamChanges(context.Background(), pool, 0, streams)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create CDC writer for stream public.orders")
	assert.False(t, ran, "no change is read without a Thread for every stream")

	writers := engine.writerList()
	require.Len(t, writers, 1)
	users := writers[0]
	assert.True(t, users.aborted, "the Thread made before the failure aborts")
	assert.Zero(t, users.commits)
}

// backfillStub serves one chunk; its iterator reads rows unless the chunk is already committed.
type backfillStub struct {
	stubDriver
	chunk types.Chunk
	rows  int
}

func (s backfillStub) MaxRetries() int { return 1 }

func (s backfillStub) GetOrSplitChunks(_ context.Context, pool *pipeline.Pool, _ types.StreamInterface) (*types.Set[types.Chunk], error) {
	pool.AddRecordsToSyncStats(int64(s.rows))
	return types.NewSet(s.chunk), nil
}

func (s backfillStub) ChunkIterator(ctx context.Context, _ types.StreamInterface, _ types.Chunk, processFn BackfillMsgFn) error {
	for i := range s.rows {
		if err := processFn(ctx, map[string]any{"id": int64(i)}, 1); err != nil {
			return err
		}
	}
	return nil
}

func TestBackfillThreadPerChunk(t *testing.T) {
	chunk := types.Chunk{Min: 1, Max: 9}
	threadID := "public.users_min[1]-max[9]"

	testCases := []struct {
		name       string
		driverType string
		prev       *types.MetadataState
		ops        []string
	}{
		{name: "a new chunk is read", driverType: "postgres", ops: []string{"r", "r"}},
		// sources that can't push the filter down apply it after the read
		{name: "post-read filter", driverType: string(constants.S3), ops: []string{"r", "r"}},
		// the committed state says the chunk is done: nothing is read
		{
			name:       "an already committed chunk is skipped",
			driverType: "postgres",
			prev:       &types.MetadataState{FullRefreshCommittedIDs: []string{threadID}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			a := NewAbstractDriver(context.Background(), backfillStub{stubDriver: stubDriver{typ: tc.driverType}, chunk: chunk, rows: 2})
			a.SetupState(&types.State{Type: types.StreamType, RWMutex: &sync.RWMutex{}})
			engine := &fakeEngine{prev: tc.prev}
			users := poolStream("users", types.FULLREFRESH)
			pool := newFakePool(t, engine, users)

			require.NoError(t, a.Backfill(context.Background(), nil, pool, users))
			require.NoError(t, a.GlobalConnGroup.Block())

			assert.EqualValues(t, 2, pool.GetStats().TotalRecordsToSync.Load())
			writers := engine.writerList()
			require.Len(t, writers, 1)
			w := writers[0]
			assert.Equal(t, destination.WriterOptions{ID: threadID, Backfill: true}, w.opts)
			assert.Equal(t, tc.ops, w.ops)
			assert.False(t, w.aborted)
			if tc.ops != nil {
				require.Equal(t, 1, w.commits)
				assert.Nil(t, w.commitState, "a backfill chunk commits no state of its own")
			}
		})
	}
}

// Every read path asks the pipeline for the stream's filter, except a backfill whose source filters
// in its own query. Only a source whose deletes carry no filter columns keeps every delete.
func TestReadPathsApplyStreamFilter(t *testing.T) {
	testCases := []struct {
		name       string
		driverType constants.DriverType
		syncMode   types.SyncMode
		wantRows   []string // "<id>/<_op_type>"; the filter keeps id >= 5
	}{
		{name: "source filters its backfill", driverType: constants.Postgres, syncMode: types.INCREMENTAL, wantRows: []string{"5/r", "1/r", "6/u"}},
		{name: "source can't filter its backfill", driverType: constants.S3, syncMode: types.INCREMENTAL, wantRows: []string{"5/r", "6/u"}},
		{name: "deletes are filtered", driverType: constants.Postgres, syncMode: types.CDC, wantRows: []string{"6/c"}},
		{name: "deletes pass the filter", driverType: constants.Kafka, syncMode: types.CDC, wantRows: []string{"6/c", "2/d"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := syncTestStream("s", tc.syncMode)
			stream.StreamMetadata.FilterConfig = &types.FilterConfig{
				Conditions: []types.FilterCondition{{Column: "id", Operator: ">=", Value: 5.0}},
			}
			tables := newSyncTestTables()
			pool := newSyncTestPool(t, tables, stream)
			driver := NewAbstractDriver(t.Context(), stubDriver{
				typ:          string(tc.driverType),
				cdcSupported: tc.syncMode == types.CDC,
				chunks: func() (*types.Set[types.Chunk], error) {
					return types.NewSet(types.Chunk{}), nil
				},
				chunkRows: func(types.Chunk) ([]map[string]any, error) {
					return []map[string]any{{"id": int64(5), "cursor": int64(1)}, {"id": int64(1), "cursor": int64(2)}}, nil
				},
				maxCursor: func() (any, any, error) { return int64(2), nil, nil },
				incrementalRows: func() ([]map[string]any, error) {
					return []map[string]any{{"id": int64(6), "cursor": int64(3)}, {"id": int64(2), "cursor": int64(4)}}, nil
				},
				streamChanges: func(ctx context.Context, _ int, _ map[string]any, processFn CDCMsgFn) (any, error) {
					for _, change := range []CDCChange{
						NewCDCChange(stream, time.Unix(100, 0), "insert", map[string]any{"id": int64(6)}, nil, 0, nil),
						NewCDCChange(stream, time.Unix(101, 0), "insert", map[string]any{"id": int64(2)}, nil, 0, nil),
						NewCDCChange(stream, time.Unix(102, 0), "delete", map[string]any{"id": int64(2)}, nil, 0, nil),
					} {
						if err := processFn(ctx, change); err != nil {
							return nil, err
						}
					}
					return map[string]any{stream.ID(): "pos-1"}, nil
				},
			})
			driver.SetupState(newSyncTestState(t, ""))

			if tc.syncMode == types.CDC {
				require.NoError(t, driver.streamChanges(t.Context(), pool, 0, []types.StreamInterface{stream}))
			} else {
				require.NoError(t, driver.Incremental(t.Context(), pool, stream))
				require.NoError(t, driver.GlobalConnGroup.Block())
			}
			assert.Equal(t, tc.wantRows, tables.rowsOf(stream.ID()))
		})
	}
}
