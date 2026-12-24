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
	destination.Registered[fakeType] = func(config any) (destination.Destination, error) {
		engine, ok := config.(*fakeEngine)
		if !ok {
			return nil, fmt.Errorf("fake engine config is %T", config)
		}
		if engine.newErr != nil {
			return nil, engine.newErr
		}
		engine.started.Add(1)
		return engine, nil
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
		fromDecimal, toDecimal := from.(*arrow.Decimal128Type), to.(*arrow.Decimal128Type)
		return fromDecimal.Scale == toDecimal.Scale && toDecimal.Precision > fromDecimal.Precision
	}
	return false
}

// fakeEngine is an in-memory destination: tables keep every record their Writers wrote and commit
// them with the state. Every knob is set before NewPool and read-only after.
type fakeEngine struct {
	newErr      error
	checkErr    error
	openErr     map[string]error         // by stream ID
	openPanic   string                   // a stream ID whose OpenTable panics
	initial     map[string]*arrow.Schema // by stream ID: the table exists with this schema
	widen       widenRule                // nil: anyWiden
	ignoreAsk   bool                     // EvolveSchema answers with the current schema, unchanged
	writerSetup func(writer *fakeWriter) // configures each new Writer
	resolver    func(writer *fakeWriter) destination.Writer
	newWriterFn func(t *fakeTable) error // NewWriter fails with its error
	closeErr    error

	started atomic.Int32
	mu      sync.Mutex
	checked [][]destination.TableSettings
	tables  map[string]*fakeTable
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
	if key == e.openPanic {
		panic("open table exploded")
	}
	if err := e.openErr[key]; err != nil {
		return nil, err
	}
	for _, schemaField := range settings.Schema.Fields() {
		if _, ok := schemaField.Metadata.GetValue(fieldIDKey); ok {
			return nil, fmt.Errorf("settings schema of %s carries a field ID", key)
		}
	}
	start := settings.Schema
	if schema, ok := e.initial[key]; ok {
		start = schema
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
		for _, writer := range t.writers {
			releaseRecords(writer.records)
			writer.records = nil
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
func (t *fakeTable) withID(schemaField arrow.Field) arrow.Field {
	t.nextID++
	schemaField.Metadata = arrow.MetadataFrom(map[string]string{fieldIDKey: strconv.Itoa(t.nextID)})
	return schemaField
}

func (t *fakeTable) NewWriter(_ context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	if t.engine.newWriterFn != nil {
		if err := t.engine.newWriterFn(t); err != nil {
			return nil, nil, err
		}
	}
	writer := &fakeWriter{table: t, opts: opts}
	if t.engine.writerSetup != nil {
		t.engine.writerSetup(writer)
	}
	t.mu.Lock()
	t.writers = append(t.writers, writer)
	var state *types.MetadataState
	if count := len(t.committed); count > 0 {
		state = t.committed[count-1].state
	}
	t.mu.Unlock()
	if t.engine.resolver != nil {
		return t.engine.resolver(writer), state, nil
	}
	return writer, state, nil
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
		indexes := cur.FieldIndices(pf.Name)
		if len(indexes) == 0 {
			fields = append(fields, t.withID(pf))
			changed = true
			continue
		}
		cf := &fields[indexes[0]]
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

	writeCtx  context.Context // the last Write's: a Writer may keep it for a file that is still open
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

func (w *fakeWriter) Write(ctx context.Context, record arrow.RecordBatch) error {
	defer w.enter()()
	w.writes++
	w.writeCtx = ctx
	if w.writing != nil {
		w.writing <- struct{}{}
	}
	if w.block != nil {
		select {
		case <-w.block:
		case <-ctx.Done():
			record.Release()
			return ctx.Err()
		}
	}
	if w.writeDelay > 0 {
		time.Sleep(w.writeDelay)
	}
	if w.writes == w.panicWriteAt {
		record.Release()
		panic("writer exploded")
	}
	if w.writes == w.failWriteAt {
		record.Release()
		return w.writeErr
	}
	if !w.publishedSchema(record.Schema()) {
		record.Release()
		return errors.New("record schema is not one the table published")
	}
	w.table.mu.Lock()
	w.records = append(w.records, record) // the Writer owns record
	w.table.mu.Unlock()
	return nil
}

// publishedSchema reports whether s carries the table's field IDs: the current schema's or an
// earlier one's (every field of s has an ID).
func (w *fakeWriter) publishedSchema(schema *arrow.Schema) bool {
	for _, schemaField := range schema.Fields() {
		if _, ok := schemaField.Metadata.GetValue(fieldIDKey); !ok {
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
	if w.writeCtx != nil && w.writeCtx.Err() != nil {
		return errors.New("Write's context ended before Commit")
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
	count  *int // when set, the answer overrides the count (to test a broken resolver)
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
	if r.count != nil {
		return *r.count, nil
	}
	count := min(r.prefix, len(records))
	if r.prefix == 0 {
		count = len(records)
	}
	for i := range records[:count] {
		for _, columnName := range records[i].UnavailableColumns {
			records[i].Data[columnName] = r.values[columnName]
		}
		records[i].UnavailableColumns = nil
	}
	return count, nil
}

// ---- helpers shared by the tests ----

var testTime = time.Date(2024, 5, 6, 7, 8, 9, 123456000, time.UTC)

type streamOpt func(*types.ConfiguredStream)

// testStream is a normalized stream "db.<name>" with the given columns plus the OLake columns.
func testStream(columnName string, cols map[string]types.DataType, opts ...streamOpt) *types.ConfiguredStream {
	stream := types.NewStream(columnName, "db", nil)
	for columnName, dataType := range cols {
		stream.UpsertField(columnName, dataType, true, false)
	}
	stream.UpsertField(constants.OlakeID, types.String, false, true)
	stream.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	stream.UpsertField(constants.OpType, types.String, false, true)
	stream.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
	configured := stream.Wrap(0)
	normalization := true
	configured.StreamMetadata.Normalization = &normalization
	for _, o := range opts {
		o(configured)
	}
	return configured
}

func withRaw() streamOpt {
	return func(stream *types.ConfiguredStream) {
		off := false
		stream.StreamMetadata.Normalization = &off
	}
}

func withFilter(operator string, conds ...types.FilterCondition) streamOpt {
	return func(stream *types.ConfiguredStream) {
		stream.StreamMetadata.FilterConfig = &types.FilterConfig{LogicalOperator: operator, Conditions: conds}
	}
}

func withPartition(regex string) streamOpt {
	return func(stream *types.ConfiguredStream) { stream.StreamMetadata.PartitionRegex = regex }
}

// row is one pushed record with OLake columns: id, op and the fixed test time.
func row(id int, operator string, data map[string]any) types.RawRecord {
	return types.CreateRawRecord(data, map[string]any{
		constants.OlakeID:        strconv.Itoa(id),
		constants.OpType:         operator,
		constants.OlakeTimestamp: testTime,
	}, nil)
}

// newTestPool opens a Pool on the fake engine with a checked allocator. At cleanup it releases
// every record the fake kept and checks that no Arrow memory is left.
func newTestPool(t *testing.T, engine *fakeEngine, batch int64, streams ...types.StreamInterface) *Pool {
	t.Helper()
	pool, err := NewPool(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: engine}, streams, batch)
	require.NoError(t, err)
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	pool.mem = mem
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	t.Cleanup(engine.release)
	return pool
}

// newTestThread opens a Thread on one stream of pool.
func newTestThread(t *testing.T, pool *Pool, stream types.StreamInterface, opts ...Option) *Thread {
	t.Helper()
	thread, _, err := pool.NewThread(context.Background(), stream, opts...)
	require.NoError(t, err)
	return thread
}

// goValue reads one Arrow value as a comparable Go value: timestamps as µs, decimals as their
// exact text, bytes copied. nil for a null.
func goValue(values arrow.Array, i int) any {
	if values.IsNull(i) {
		return nil
	}
	switch typedValues := values.(type) {
	case *array.Boolean:
		return typedValues.Value(i)
	case *array.Int32:
		return typedValues.Value(i)
	case *array.Int64:
		return typedValues.Value(i)
	case *array.Float32:
		return typedValues.Value(i)
	case *array.Float64:
		return typedValues.Value(i)
	case *array.String:
		return typedValues.Value(i)
	case *array.Binary:
		return slices.Clone(typedValues.Value(i))
	case *array.FixedSizeBinary:
		return slices.Clone(typedValues.Value(i))
	case *array.Timestamp:
		return int64(typedValues.Value(i))
	case *array.Date32:
		return typedValues.Value(i).ToTime()
	case *array.Decimal128:
		return typeutils.DecimalText(typedValues.Value(i), typedValues.DataType().(*arrow.Decimal128Type).Scale)
	}
	panic(fmt.Sprintf("goValue: %T", values))
}

// recordRows turns records into rows of Go values by column name; nulls are left out.
func recordRows(records []arrow.RecordBatch) []map[string]any {
	var result []map[string]any
	for _, record := range records {
		for i := range int(record.NumRows()) {
			rowValues := map[string]any{}
			for columnIndex, schemaField := range record.Schema().Fields() {
				if value := goValue(record.Column(columnIndex), i); value != nil {
					rowValues[schemaField.Name] = value
				}
			}
			result = append(result, rowValues)
		}
	}
	return result
}

// committedRows is every row the table committed, in commit order.
func committedRows(t *fakeTable) []map[string]any {
	var records []arrow.RecordBatch
	for _, unit := range t.commits() {
		records = append(records, unit.records...)
	}
	return recordRows(records)
}

// ids is the _olake_id of every row, in order.
func ids(rows []map[string]any) []string {
	result := make([]string, len(rows))
	for i, rowValues := range rows {
		result[i], _ = rowValues[constants.OlakeID].(string)
	}
	return result
}

// seqIDs is n consecutive IDs starting at from, as strings.
func seqIDs(from, count int) []string {
	result := make([]string, count)
	for i := range result {
		result[i] = strconv.Itoa(from + i)
	}
	return result
}

// withGOMAXPROCS runs the test body with n Ps, so a batch splits into that many chunks.
func withGOMAXPROCS(t *testing.T, count int) {
	t.Helper()
	prev := runtime.GOMAXPROCS(count)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
}
