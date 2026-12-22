package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// fakeType is the destination type the in-memory engine registers under, in test binaries only.
const fakeType types.DestinationType = "PIPELINE_TEST_FAKE"

const fieldIDKey = "PARQUET:field_id"

func init() {
	destination.Registered[fakeType] = func(cfg any) (destination.Destination, error) {
		e, ok := cfg.(*fakeEngine)
		if !ok {
			return nil, fmt.Errorf("fake engine config is %T", cfg)
		}
		if e.newErr != nil {
			return nil, e.newErr
		}
		e.started.Add(1)
		return e, nil
	}
}

// widenRule decides whether the fake table may change a column from one type to another.
type widenRule func(from, to arrow.DataType) bool

// anyWiden accepts every change, as Parquet's local merge does.
func anyWiden(_, _ arrow.DataType) bool { return true }

// icebergWiden accepts Iceberg's promotions only: int → long, float → double, decimal precision up.
func icebergWiden(from, to arrow.DataType) bool {
	switch {
	case from.ID() == arrow.INT32 && to.ID() == arrow.INT64, from.ID() == arrow.FLOAT32 && to.ID() == arrow.FLOAT64:
		return true
	case from.ID() == arrow.DECIMAL128 && to.ID() == arrow.DECIMAL128:
		f, t := from.(*arrow.Decimal128Type), to.(*arrow.Decimal128Type)
		return f.Scale == t.Scale && t.Precision > f.Precision
	}
	return false
}

// fakeEngine is an in-memory destination: tables keep every record their Writers wrote and commit
// them with the state. Every knob is set before NewPool and read-only after.
type fakeEngine struct {
	newErr      error
	checkErr    error
	openErr     map[string]error         // by stream ID
	openErrs    int                      // how many opens of a stream fail with openErr; 0: all
	openPanic   string                   // a stream ID whose OpenTable panics
	initial     map[string]*arrow.Schema // by stream ID: the table exists with this schema
	widen       widenRule                // nil: anyWiden
	ignoreAsk   bool                     // EvolveSchema answers with the current schema, unchanged
	writerSetup func(w *fakeWriter)      // configures each new Writer
	resolver    func(w *fakeWriter) destination.Writer
	newWriterFn func(t *fakeTable) error // NewWriter fails with its error
	closeErr    error

	started atomic.Int32
	mu      sync.Mutex
	checked [][]destination.TableSettings
	tables  map[string]*fakeTable
	opens   map[string]int // OpenTable calls by stream ID, failed ones too
	dropped []destination.TableRef
	events  []string
}

func (e *fakeEngine) event(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, fmt.Sprintf(format, args...))
}

func (e *fakeEngine) Check(_ context.Context, tables []destination.TableSettings) error {
	e.mu.Lock()
	e.checked = append(e.checked, tables)
	e.mu.Unlock()
	e.event("check %d", len(tables))
	return e.checkErr
}

func (e *fakeEngine) OpenTable(_ context.Context, settings destination.TableSettings) (destination.Table, error) {
	key := settings.Ref.Key
	e.mu.Lock()
	if e.opens == nil {
		e.opens = map[string]int{}
	}
	e.opens[key]++
	call := e.opens[key]
	e.mu.Unlock()
	if key == e.openPanic {
		panic("open table exploded")
	}
	if err := e.openErr[key]; err != nil && (e.openErrs == 0 || call <= e.openErrs) {
		return nil, err
	}
	for _, f := range settings.Schema.Fields() {
		if _, ok := f.Metadata.GetValue(fieldIDKey); ok {
			return nil, fmt.Errorf("settings schema of %s carries a field ID", key)
		}
	}
	start := settings.Schema
	if s, ok := e.initial[key]; ok {
		start = s
	}
	t := &fakeTable{engine: e, settings: settings}
	fields := start.Fields()
	for i := range fields {
		fields[i] = t.withID(fields[i])
	}
	t.schema.Store(arrow.NewSchema(fields, nil))
	e.mu.Lock()
	if e.tables == nil {
		e.tables = map[string]*fakeTable{}
	}
	e.tables[key] = t
	e.mu.Unlock()
	e.event("open %s", key)
	return t, nil
}

func (e *fakeEngine) DropTables(_ context.Context, refs []destination.TableRef) error {
	e.mu.Lock()
	e.dropped = append(e.dropped, refs...)
	e.mu.Unlock()
	e.event("drop %d", len(refs))
	return nil
}

func (e *fakeEngine) Close(context.Context) error {
	e.event("destination close")
	return e.closeErr
}

func (e *fakeEngine) table(key string) *fakeTable {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tables[key]
}

func (e *fakeEngine) eventList() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.events)
}

// release frees every record a Writer kept.
func (e *fakeEngine) release() {
	e.mu.Lock()
	tables := slices.Collect(maps.Values(e.tables))
	e.mu.Unlock()
	for _, t := range tables {
		t.mu.Lock()
		for _, w := range t.writers {
			releaseRecords(w.records)
			w.records = nil
		}
		t.mu.Unlock()
	}
}

// committedUnit is one Writer's commit.
type committedUnit struct {
	id      string
	records []arrow.RecordBatch
	state   *types.MetadataState
}

type fakeTable struct {
	engine   *fakeEngine
	settings destination.TableSettings
	schema   atomic.Pointer[arrow.Schema]

	mu        sync.Mutex
	nextID    int
	proposals []*arrow.Schema
	committed []committedUnit
	writers   []*fakeWriter
	closed    bool
}

func (t *fakeTable) Schema() *arrow.Schema { return t.schema.Load() }

// withID gives a field the table's next field ID.
func (t *fakeTable) withID(f arrow.Field) arrow.Field {
	t.nextID++
	f.Metadata = arrow.MetadataFrom(map[string]string{fieldIDKey: strconv.Itoa(t.nextID)})
	return f
}

func (t *fakeTable) NewWriter(_ context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	if t.engine.newWriterFn != nil {
		if err := t.engine.newWriterFn(t); err != nil {
			return nil, nil, err
		}
	}
	w := &fakeWriter{table: t, opts: opts}
	if t.engine.writerSetup != nil {
		t.engine.writerSetup(w)
	}
	t.mu.Lock()
	t.writers = append(t.writers, w)
	var state *types.MetadataState
	if n := len(t.committed); n > 0 {
		state = t.committed[n-1].state
	}
	t.mu.Unlock()
	if t.engine.resolver != nil {
		return t.engine.resolver(w), state, nil
	}
	return w, state, nil
}

func (t *fakeTable) Close(context.Context) error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	t.engine.event("table close %s", t.settings.Ref.Key)
	return nil
}

// evolve applies what the table's rule allows, under the table's lock, and publishes a new
// schema pointer when something changed.
func (t *fakeTable) evolve(proposed *arrow.Schema) (*arrow.Schema, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.proposals = append(t.proposals, proposed)
	cur := t.schema.Load()
	if t.engine.ignoreAsk {
		return cur, nil
	}
	rule := t.engine.widen
	if rule == nil {
		rule = anyWiden
	}
	fields, changed := cur.Fields(), false
	for _, pf := range proposed.Fields() {
		idx := cur.FieldIndices(pf.Name)
		if len(idx) == 0 {
			fields = append(fields, t.withID(pf))
			changed = true
			continue
		}
		cf := &fields[idx[0]]
		if arrow.TypeEqual(cf.Type, pf.Type) {
			continue
		}
		if !rule(cf.Type, pf.Type) {
			return nil, fmt.Errorf("column %s can't change from %s to %s", pf.Name, cf.Type, pf.Type)
		}
		cf.Type = pf.Type
		changed = true
	}
	if !changed {
		return cur, nil
	}
	next := arrow.NewSchema(fields, nil)
	t.schema.Store(next)
	return next, nil
}

func (t *fakeTable) commits() []committedUnit {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.committed)
}

func (t *fakeTable) proposalList() []*arrow.Schema {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.proposals)
}

func (t *fakeTable) writerList() []*fakeWriter {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.writers)
}

// fakeWriter keeps every record it is given. Its knobs are set by the engine's writerSetup,
// before the Thread uses it.
type fakeWriter struct {
	table *fakeTable
	opts  destination.WriterOptions

	failWriteAt  int   // 1-based Write call that fails with writeErr; 0 = none
	writeErr     error // returned by that Write
	panicWriteAt int   // 1-based Write call that panics; 0 = none
	commitErr    error
	abortErr     error
	evolveErr    error
	writeDelay   time.Duration
	block        chan struct{} // when set, every Write waits for it to close (or ctx)
	writing      chan struct{} // when set, gets a value each time a Write starts

	inUse     atomic.Int32
	overlap   atomic.Bool // two methods ran at the same time: a contract break
	records   []arrow.RecordBatch
	writes    int
	evolves   int
	commits   int
	aborts    int
	committed *types.MetadataState
}

// enter marks a method call; two at once break the contract.
func (w *fakeWriter) enter() func() {
	if w.inUse.Add(1) > 1 {
		w.overlap.Store(true)
	}
	return func() { w.inUse.Add(-1) }
}

func (w *fakeWriter) Write(ctx context.Context, rec arrow.RecordBatch) error {
	defer w.enter()()
	w.writes++
	if w.writing != nil {
		w.writing <- struct{}{}
	}
	if w.block != nil {
		select {
		case <-w.block:
		case <-ctx.Done():
			rec.Release()
			return ctx.Err()
		}
	}
	if w.writeDelay > 0 {
		time.Sleep(w.writeDelay)
	}
	if w.writes == w.panicWriteAt {
		rec.Release()
		panic("writer exploded")
	}
	if w.writes == w.failWriteAt {
		rec.Release()
		return w.writeErr
	}
	if !w.publishedSchema(rec.Schema()) {
		rec.Release()
		return errors.New("record schema is not one the table published")
	}
	w.table.mu.Lock()
	w.records = append(w.records, rec) // the Writer owns rec
	w.table.mu.Unlock()
	return nil
}

// publishedSchema reports whether s carries the table's field IDs: the current schema's or an
// earlier one's (every field of s has an ID).
func (w *fakeWriter) publishedSchema(s *arrow.Schema) bool {
	for _, f := range s.Fields() {
		if _, ok := f.Metadata.GetValue(fieldIDKey); !ok {
			return false
		}
	}
	return true
}

func (w *fakeWriter) EvolveSchema(_ context.Context, proposed *arrow.Schema) (*arrow.Schema, error) {
	defer w.enter()()
	w.evolves++
	if w.evolveErr != nil {
		return nil, w.evolveErr
	}
	return w.table.evolve(proposed)
}

func (w *fakeWriter) Commit(ctx context.Context, state *types.MetadataState) error {
	defer w.enter()()
	w.commits++
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.commitErr != nil {
		return w.commitErr
	}
	w.table.mu.Lock()
	defer w.table.mu.Unlock()
	w.committed = state
	w.table.committed = append(w.table.committed, committedUnit{id: w.opts.ID, records: w.records, state: state})
	return nil
}

func (w *fakeWriter) Abort(context.Context) error {
	defer w.enter()()
	w.aborts++
	return w.abortErr
}

// resolvingWriter is a fakeWriter with a TOAST resolver: it fills each record's unavailable
// columns from values, prefix records at a time.
type resolvingWriter struct {
	*fakeWriter
	prefix int
	err    error
	n      *int // when set, the answer overrides the count (to test a broken resolver)
	values map[string]any
	calls  [][]string // the _olake_id of each record of each call
}

func (r *resolvingWriter) RecoverUnavailableValues(_ context.Context, records []types.RawRecord, maxBytes int64,
) (int, error) {
	defer r.enter()()
	if maxBytes != constants.MaxDestinationBatchBytes {
		return 0, fmt.Errorf("maxBytes %d", maxBytes)
	}
	ids := make([]string, len(records))
	for i := range records {
		ids[i], _ = records[i].OlakeColumns[constants.OlakeID].(string)
	}
	r.calls = append(r.calls, ids)
	if r.err != nil {
		return 0, r.err
	}
	if r.n != nil {
		return *r.n, nil
	}
	n := min(r.prefix, len(records))
	if r.prefix == 0 {
		n = len(records)
	}
	for i := range records[:n] {
		for _, col := range records[i].UnavailableColumns {
			records[i].Data[col] = r.values[col]
		}
		records[i].UnavailableColumns = nil
	}
	return n, nil
}

// ---- helpers shared by the tests ----

var testTime = time.Date(2024, 5, 6, 7, 8, 9, 123456000, time.UTC)

type streamOpt func(*types.ConfiguredStream)

// testStream is a normalized stream "db.<name>" with the given columns plus the OLake columns.
func testStream(name string, cols map[string]types.DataType, opts ...streamOpt) *types.ConfiguredStream {
	s := types.NewStream(name, "db", nil)
	for col, typ := range cols {
		s.UpsertField(col, typ, true, false)
	}
	s.UpsertField(constants.OlakeID, types.String, false, true)
	s.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	s.UpsertField(constants.OpType, types.String, false, true)
	s.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
	cs := s.Wrap(0)
	normalization := true
	cs.StreamMetadata.Normalization = &normalization
	for _, o := range opts {
		o(cs)
	}
	return cs
}

func withRaw() streamOpt {
	return func(s *types.ConfiguredStream) {
		off := false
		s.StreamMetadata.Normalization = &off
	}
}

func withFilter(op string, conds ...types.FilterCondition) streamOpt {
	return func(s *types.ConfiguredStream) {
		s.StreamMetadata.FilterConfig = &types.FilterConfig{LogicalOperator: op, Conditions: conds}
	}
}

func withPartition(regex string) streamOpt {
	return func(s *types.ConfiguredStream) { s.StreamMetadata.PartitionRegex = regex }
}

// row is one pushed record with OLake columns: id, op and the fixed test time.
func row(id int, op string, data map[string]any) types.RawRecord {
	return types.CreateRawRecord(data, map[string]any{
		constants.OlakeID:        strconv.Itoa(id),
		constants.OpType:         op,
		constants.OlakeTimestamp: testTime,
	}, nil)
}

// newTestPool opens a Pool on the fake engine with a checked allocator. At cleanup it releases
// every record the fake kept and checks that no Arrow memory is left.
func newTestPool(t *testing.T, e *fakeEngine, batch int64, streams ...types.StreamInterface) *Pool {
	t.Helper()
	p, err := NewPool(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: e}, streams, batch)
	require.NoError(t, err)
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	p.mem = mem
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	t.Cleanup(e.release)
	return p
}

// newTestThread opens a Thread on stream s of p.
func newTestThread(t *testing.T, p *Pool, s types.StreamInterface, opts ...Option) *Thread {
	t.Helper()
	th, _, err := p.NewThread(context.Background(), s, opts...)
	require.NoError(t, err)
	return th
}

// goValue reads one Arrow value as a comparable Go value: timestamps as µs, decimals as their
// exact text, bytes copied. nil for a null.
func goValue(arr arrow.Array, i int) any {
	if arr.IsNull(i) {
		return nil
	}
	switch a := arr.(type) {
	case *array.Boolean:
		return a.Value(i)
	case *array.Int32:
		return a.Value(i)
	case *array.Int64:
		return a.Value(i)
	case *array.Float32:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.String:
		return a.Value(i)
	case *array.Binary:
		return slices.Clone(a.Value(i))
	case *array.FixedSizeBinary:
		return slices.Clone(a.Value(i))
	case *array.Timestamp:
		return int64(a.Value(i))
	case *array.Date32:
		return a.Value(i).ToTime()
	case *array.Decimal128:
		return typeutils.DecimalText(a.Value(i), a.DataType().(*arrow.Decimal128Type).Scale)
	}
	panic(fmt.Sprintf("goValue: %T", arr))
}

// recordRows turns records into rows of Go values by column name; nulls are left out.
func recordRows(recs []arrow.RecordBatch) []map[string]any {
	var out []map[string]any
	for _, rec := range recs {
		for i := range int(rec.NumRows()) {
			r := map[string]any{}
			for c, f := range rec.Schema().Fields() {
				if v := goValue(rec.Column(c), i); v != nil {
					r[f.Name] = v
				}
			}
			out = append(out, r)
		}
	}
	return out
}

// committedRows is every row the table committed, in commit order.
func committedRows(t *fakeTable) []map[string]any {
	var recs []arrow.RecordBatch
	for _, u := range t.commits() {
		recs = append(recs, u.records...)
	}
	return recordRows(recs)
}

// ids is the _olake_id of every row, in order.
func ids(rows []map[string]any) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i], _ = r[constants.OlakeID].(string)
	}
	return out
}

// seqIDs is n consecutive IDs starting at from, as strings.
func seqIDs(from, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = strconv.Itoa(from + i)
	}
	return out
}

// withGOMAXPROCS runs the test body with n Ps, so a batch splits into that many chunks.
func withGOMAXPROCS(t *testing.T, n int) {
	t.Helper()
	prev := runtime.GOMAXPROCS(n)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
}
