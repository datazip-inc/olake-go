package iceberg

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

var (
	allModes   = []types.UpdateType{types.UpdateTypeEquality, types.UpdateTypePosition, types.UpdateTypeDeletionVector}
	indexModes = []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector}
	equality   = []types.UpdateType{types.UpdateTypeEquality}

	// ownRef is a row this Writer wrote in an earlier record; committedRef a row of an earlier commit.
	ownRef       = rowReference{location: types.RowLocation{FilePath: "own.parquet", Position: 7}, partition: filewriter.Partition{Key: "v1:a"}}
	committedRef = rowReference{location: types.RowLocation{FilePath: "committed.parquet", Position: 3}}
)

// idColumnOf builds a string column; the caller releases it.
func idColumnOf(mem memory.Allocator, vals ...string) *array.String {
	b := array.NewStringBuilder(mem)
	defer b.Release()
	b.AppendValues(vals, nil)
	return b.NewStringArray()
}

// opTypesOf is a record's _op_type bytes, one per row, as Write reads them.
func opTypesOf(ops string) []byte { return []byte(ops) }

// sliceRow is the record row of slice row i.
func sliceRow(s filewriter.Slice, i int) int {
	if s.Rows == nil {
		return i
	}
	return int(s.Rows[i])
}

// lookupCall is one call of the Writer's earlier().
type lookupCall struct {
	key         string
	pendingOnly bool
}

// fakeLookup stands in for the Writer's earlier(): own holds this Writer's rows (equality mode:
// seen; index modes: its pending index changes), committed the shared row index.
type fakeLookup struct {
	own, committed map[string]rowReference
	err            error
	calls          []lookupCall
}

func (f *fakeLookup) earlier(key string, pendingOnly bool) (rowReference, bool, error) {
	f.calls = append(f.calls, lookupCall{key: key, pendingOnly: pendingOnly})
	if f.err != nil {
		return rowReference{}, false, f.err
	}
	if ref, ok := f.own[key]; ok {
		return ref, true, nil
	}
	if ref, ok := f.committed[key]; ok && !pendingOnly {
		return ref, true, nil
	}
	return rowReference{}, false, nil
}

// where says where an older copy of the key is.
type where int

const (
	nowhere      where = iota
	ownRow             // this Writer's earlier record: seen (equality), pending (index modes)
	committedRow       // an earlier commit, in the row index (index modes only)
)

func (w where) String() string {
	return [...]string{"none", "own", "committed"}[w]
}

func lookupFor(w where) *fakeLookup {
	f := &fakeLookup{own: map[string]rowReference{}, committed: map[string]rowReference{}}
	switch w {
	case ownRow:
		f.own["K"] = ownRef
	case committedRow:
		f.committed["K"] = committedRef
	}
	return f
}

var (
	noLookup  []lookupCall
	lookupAll = []lookupCall{{key: "K"}}
	lookupOwn = []lookupCall{{key: "K", pendingOnly: true}}
)

// ruleCell is one cell of deleteRules' table, for a key's first row in a record.
type ruleCell struct {
	modes     []types.UpdateType
	op        byte
	windows   []bool // dedup_inserts values the cell covers
	where     where
	unmatched []bool // UnmatchedUpdateAsInsert values the cell covers
	calls     []lookupCall
	want      rowDeletes
}

func eqDel() rowDeletes { return rowDeletes{deleteKey: true, earlierInRecord: -1} }
func posDel(prev rowReference) rowDeletes {
	return rowDeletes{deleteEarlier: true, earlier: prev, earlierInRecord: -1}
}
func dataOnly() rowDeletes              { return rowDeletes{earlierInRecord: -1} }
func storedAsC(p rowDeletes) rowDeletes { p.storeAsInsert = true; return p }
func cellName(c ruleCell, m types.UpdateType, window, unmatched bool) string {
	return fmt.Sprintf("%s/%c/window=%t/%s/unmatched=%t", m, c.op, window, c.where, unmatched)
}

// TestDeleteRulesTable checks every cell of the rules table: each op in each mode, with the
// insert window open and closed, for a key seen nowhere, in this Writer's own rows, or only in the
// committed index; and that the Writer's lookup is asked exactly as the table says (none for r,
// own rows only for an index-mode c outside the window).
func TestDeleteRulesTable(t *testing.T) {
	both := []bool{false, true}
	open, closed := []bool{true}, []bool{false}
	cells := []ruleCell{
		// Equality mode: own = seen. The index is never asked beyond seen.
		{modes: equality, op: 'r', windows: both, where: nowhere, unmatched: both, calls: noLookup, want: dataOnly()},
		{modes: equality, op: 'r', windows: both, where: ownRow, unmatched: both, calls: noLookup, want: dataOnly()},
		{modes: equality, op: 'c', windows: open, where: nowhere, unmatched: both, calls: lookupAll, want: eqDel()},
		{modes: equality, op: 'c', windows: open, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: equality, op: 'c', windows: closed, where: nowhere, unmatched: both, calls: lookupAll, want: dataOnly()}, // outside the window a c is a true insert
		{modes: equality, op: 'c', windows: closed, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: equality, op: 'u', windows: both, where: nowhere, unmatched: both, calls: lookupAll, want: eqDel()},
		{modes: equality, op: 'u', windows: both, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: equality, op: 'd', windows: both, where: nowhere, unmatched: both, calls: lookupAll, want: eqDel()},
		{modes: equality, op: 'd', windows: both, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},

		// Position and deletion-vector modes.
		{modes: indexModes, op: 'r', windows: both, where: nowhere, unmatched: both, calls: noLookup, want: dataOnly()},
		{modes: indexModes, op: 'r', windows: both, where: ownRow, unmatched: both, calls: noLookup, want: dataOnly()},
		{modes: indexModes, op: 'r', windows: both, where: committedRow, unmatched: both, calls: noLookup, want: dataOnly()},
		{modes: indexModes, op: 'c', windows: open, where: nowhere, unmatched: both, calls: lookupAll, want: dataOnly()},
		{modes: indexModes, op: 'c', windows: open, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: indexModes, op: 'c', windows: open, where: committedRow, unmatched: both, calls: lookupAll, want: posDel(committedRef)},
		{modes: indexModes, op: 'c', windows: closed, where: nowhere, unmatched: both, calls: lookupOwn, want: dataOnly()},
		{modes: indexModes, op: 'c', windows: closed, where: ownRow, unmatched: both, calls: lookupOwn, want: posDel(ownRef)},
		{modes: indexModes, op: 'c', windows: closed, where: committedRow, unmatched: both, calls: lookupOwn, want: dataOnly()},
		{modes: indexModes, op: 'u', windows: both, where: nowhere, unmatched: closed, calls: lookupAll, want: dataOnly()},
		{modes: indexModes, op: 'u', windows: both, where: nowhere, unmatched: open, calls: lookupAll, want: storedAsC(dataOnly())},
		{modes: indexModes, op: 'u', windows: both, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: indexModes, op: 'u', windows: both, where: committedRow, unmatched: both, calls: lookupAll, want: posDel(committedRef)},
		{modes: indexModes, op: 'd', windows: both, where: nowhere, unmatched: both, calls: lookupAll, want: dataOnly()},
		{modes: indexModes, op: 'd', windows: both, where: ownRow, unmatched: both, calls: lookupAll, want: posDel(ownRef)},
		{modes: indexModes, op: 'd', windows: both, where: committedRow, unmatched: both, calls: lookupAll, want: posDel(committedRef)},
	}

	covered := map[string]bool{}
	for _, c := range cells {
		for _, mode := range c.modes {
			for _, window := range c.windows {
				for _, unmatched := range c.unmatched {
					name := cellName(c, mode, window, unmatched)
					require.False(t, covered[name], "cell %s listed twice", name)
					covered[name] = true
					t.Run(name, func(t *testing.T) {
						mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
						defer mem.AssertSize(t, 0)
						ids := idColumnOf(mem, "K")
						defer ids.Release()

						lookup := lookupFor(c.where)
						p := &deleteRules{mode: mode, upsert: true, insertWindowOpen: window, unmatchedAsInsert: unmatched}
						plan, err := p.Decide(opTypesOf(string(c.op)), ids, lookup.earlier)
						require.NoError(t, err)
						require.Len(t, plan, 1)
						assert.Equal(t, c.want, plan[0])
						assert.Equal(t, c.calls, lookup.calls)
					})
				}
			}
		}
	}
	// Every op × mode × window × place × flag has exactly one cell (equality has no committed
	// index to find a key in).
	assert.Len(t, covered, 4*2*2*2+2*4*2*3*2)
}

// TestDeleteRulesKeyRepeatedInRecord checks that the later row of a key repeated inside one record
// always deletes the earlier row, whatever either op, without a lookup of its own: the first row
// already found and deleted the older copies.
func TestDeleteRulesKeyRepeatedInRecord(t *testing.T) {
	ops := []byte{'r', 'c', 'u', 'd'}
	for _, mode := range allModes {
		for _, window := range []bool{false, true} {
			for _, first := range ops {
				for _, second := range ops {
					t.Run(fmt.Sprintf("%s/window=%t/%c-then-%c", mode, window, first, second), func(t *testing.T) {
						mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
						defer mem.AssertSize(t, 0)
						ids := idColumnOf(mem, "K", "K")
						defer ids.Release()
						p := &deleteRules{mode: mode, upsert: true, insertWindowOpen: window}

						// The first row decides as it would alone.
						alone := idColumnOf(mem, "K")
						defer alone.Release()
						single, err := p.Decide([]byte{first}, alone, lookupFor(committedRow).earlier)
						require.NoError(t, err)

						lookup := lookupFor(committedRow)
						plan, err := p.Decide([]byte{first, second}, ids, lookup.earlier)
						require.NoError(t, err)
						require.Len(t, plan, 2)
						assert.Equal(t, single[0], plan[0])
						assert.Equal(t, rowDeletes{deleteEarlier: true, earlierInRecord: 0}, plan[1])
						for _, call := range lookup.calls {
							assert.Equal(t, "K", call.key)
						}
						assert.LessOrEqual(t, len(lookup.calls), 1, "only the first row looks the key up")
					})
				}
			}
		}
	}
}

// TestDeleteRulesRepeatChains checks which earlier row a repeat points at: the last row of the key
// in the record, other keys in between leaving it alone.
func TestDeleteRulesRepeatChains(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ids := idColumnOf(mem, "K", "X", "K", "K", "Y", "X")
			defer ids.Release()
			lookup := &fakeLookup{}
			p := &deleteRules{mode: mode, upsert: true, insertWindowOpen: true}
			plan, err := p.Decide(opTypesOf("uccdcd"), ids, lookup.earlier)
			require.NoError(t, err)
			prevRows := make([]int, len(plan))
			for i := range plan {
				prevRows[i] = plan[i].earlierInRecord
				assert.Equal(t, plan[i].earlierInRecord >= 0, plan[i].deleteEarlier, "row %d", i)
			}
			assert.Equal(t, []int{-1, -1, 0, 2, -1, 1}, prevRows)
			assert.Equal(t, []lookupCall{{key: "K"}, {key: "X"}, {key: "Y"}}, lookup.calls)
		})
	}
}

// TestDeleteRulesUnmatchedUpdateRepeated checks a Kafka upsert key that is new and updated twice in one
// record: the first row is stored as c, the second stays u and deletes the first.
func TestDeleteRulesUnmatchedUpdateRepeated(t *testing.T) {
	for _, mode := range indexModes {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		ids := idColumnOf(mem, "K", "K")
		p := &deleteRules{mode: mode, upsert: true, unmatchedAsInsert: true}
		plan, err := p.Decide(opTypesOf("uu"), ids, (&fakeLookup{}).earlier)
		require.NoError(t, err)
		assert.Equal(t, []rowDeletes{storedAsC(dataOnly()), {deleteEarlier: true, earlierInRecord: 0}}, plan)
		ids.Release()
		mem.AssertSize(t, 0)
	}
}

// TestDeleteRulesDecideNothing checks that a backfill or append unit decides nothing in any mode: no lookup, no
// map, and no op check.
func TestDeleteRulesDecideNothing(t *testing.T) {
	for _, mode := range allModes {
		for _, unit := range []string{"backfill", "append"} {
			t.Run(string(mode)+"/"+unit, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ids := idColumnOf(mem, "K", "K", "X", "Y", "Z")
				defer ids.Release()
				lookup := lookupFor(ownRow)
				p := &deleteRules{mode: mode, upsert: false, insertWindowOpen: true, unmatchedAsInsert: true}
				plan, err := p.Decide(opTypesOf("rcuid"), ids, lookup.earlier)
				require.NoError(t, err)
				assert.Nil(t, plan)
				assert.Empty(t, lookup.calls)
			})
		}
	}
}

func TestDeleteRulesErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ids := idColumnOf(mem, "K", "X")
	defer ids.Release()

	t.Run("lookup failure", func(t *testing.T) {
		boom := errors.New("pebble is closed")
		for _, mode := range allModes {
			p := &deleteRules{mode: mode, upsert: true}
			_, err := p.Decide(opTypesOf("uu"), ids, (&fakeLookup{err: boom}).earlier)
			require.ErrorIs(t, err, boom)
			assert.Contains(t, err.Error(), "row[K]")
		}
	})
	t.Run("unknown op is a write failure", func(t *testing.T) {
		for _, op := range []byte{'x', 'U', 0, ' '} {
			p := &deleteRules{mode: types.UpdateTypePosition, upsert: true}
			_, err := p.Decide([]byte{'c', op}, ids, (&fakeLookup{}).earlier)
			require.Error(t, err)
			assert.True(t, destination.IsWriteFailure(err), "op %q", op)
			assert.Contains(t, err.Error(), "row 1")
		}
	})
	t.Run("op bytes must match the rows", func(t *testing.T) {
		p := &deleteRules{mode: types.UpdateTypeEquality, upsert: true}
		_, err := p.Decide(opTypesOf("ccc"), ids, (&fakeLookup{}).earlier)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "3 bytes for 2 rows")
	})
}

// simRow is one row pushed into a simulated unit: its key, op and partition column.
type simRow struct {
	key, op, part string
}

// simStored is one data row as it sits in the simulated table.
type simStored struct {
	key, op, part string
	loc           types.RowLocation
	seq           int  // commit sequence number; 0 until committed
	dead          bool // removed by a position or equality delete
}

// simTable is an Iceberg table as the rules' decisions leave it: data rows by location, a
// position delete removes one row, an equality delete removes every row of its key in its
// partition with a lower sequence number (Iceberg's rule), and index modes keep a row index.
type simTable struct {
	rows   []*simStored
	byLoc  map[types.RowLocation]*simStored
	index  map[string]types.RowLocation
	seq    int
	latest map[string]*simStored // the newest row of each key, in push order: what must stay live
}

func newSimTable() *simTable {
	return &simTable{byLoc: map[types.RowLocation]*simStored{}, index: map[string]types.RowLocation{},
		latest: map[string]*simStored{}}
}

// simWriter plays the Iceberg Writer around the real rules and partitioner: Write decides the
// whole record, patches _op_type, splits it, writes slices in slice order, then applies deletes,
// seen and index changes in row order through at.
type simWriter struct {
	t        *testing.T
	ctx      context.Context
	mem      memory.Allocator
	table    *simTable
	unit     string
	rules    *deleteRules
	part     *partitioner
	seen     map[string]rowReference // equality mode
	pending  map[string]rowReference // index modes: this Writer's index changes
	byLoc    map[types.RowLocation]*simStored
	written  []*simStored
	fileRows map[string]int64
	posDel   []types.RowLocation
	eqDel    []equalityDeleteSim
}

type equalityDeleteSim struct {
	key, part string
}

func (w *simWriter) earlier(key string, pendingOnly bool) (rowReference, bool, error) {
	if w.seen != nil {
		ref, ok := w.seen[key]
		return ref, ok, nil
	}
	if ref, ok := w.pending[key]; ok {
		return ref, true, nil
	}
	if pendingOnly {
		return rowReference{}, false, nil
	}
	loc, ok := w.table.index[key]
	return rowReference{location: loc}, ok, nil
}

func (w *simWriter) write(rows []simRow) {
	t := w.t
	rec := simRecord(w.mem, rows)
	defer rec.Release()
	ops := rec.Column(1).(*array.String).ValueBytes()
	ids := rec.Column(0).(*array.String)

	plan, err := w.rules.Decide(ops, ids, w.earlier)
	require.NoError(t, err)
	for i := range plan {
		if plan[i].storeAsInsert {
			ops[i] = 'c'
		}
	}

	parts, err := w.part.Split(w.ctx, rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)
	at := make([]rowReference, len(rows))
	stored := make([]*simStored, len(rows))
	for _, s := range parts {
		file := w.unit + "/" + s.Partition.Key
		first := w.fileRows[file]
		sliceIDs := s.Record.Column(0).(*array.String)
		sliceOps := s.Record.Column(1).(*array.String)
		sliceParts := s.Record.Column(2).(*array.String)
		for j := range int(s.Record.NumRows()) {
			i := sliceRow(s, j)
			// The slice holds record row i, with its patched op.
			require.Equal(t, rows[i].key, sliceIDs.Value(j))
			require.Equal(t, rows[i].part, sliceParts.Value(j))
			require.Equal(t, string(ops[i]), sliceOps.Value(j))
			loc := types.RowLocation{FilePath: file, Position: first + int64(j)}
			at[i] = rowReference{location: loc, partition: s.Partition}
			stored[i] = &simStored{key: rows[i].key, op: sliceOps.Value(j), part: rows[i].part, loc: loc}
			stored[i].op = strings.Clone(stored[i].op)
			w.byLoc[loc] = stored[i]
		}
		w.fileRows[file] += s.Record.NumRows()
	}
	for i := range rows {
		require.NotNil(t, stored[i], "row %d was in no slice", i)
		w.written = append(w.written, stored[i])
		w.table.latest[rows[i].key] = stored[i]
	}

	if plan == nil {
		if w.pending != nil {
			for i := range at {
				w.pending[rows[i].key] = at[i]
			}
		}
		return
	}
	for i, p := range plan {
		require.False(t, p.deleteEarlier && p.deleteKey, "row %d: both delete kinds", i)
		if p.deleteEarlier {
			target := p.earlier.location
			if p.earlierInRecord >= 0 {
				require.Less(t, p.earlierInRecord, i)
				target = at[p.earlierInRecord].location
			}
			w.posDel = append(w.posDel, target)
		}
		if p.deleteKey {
			w.eqDel = append(w.eqDel, equalityDeleteSim{key: rows[i].key, part: rows[i].part})
		}
		if w.seen != nil {
			w.seen[rows[i].key] = at[i]
		}
		if w.pending != nil {
			w.pending[rows[i].key] = at[i]
		}
	}
}

func (w *simWriter) commit() {
	t, tbl := w.t, w.table
	tbl.seq++
	for _, r := range w.written {
		r.seq = tbl.seq
		tbl.rows = append(tbl.rows, r)
		tbl.byLoc[r.loc] = r
	}
	for _, loc := range w.posDel {
		r := tbl.byLoc[loc]
		require.NotNil(t, r, "position delete of a row that doesn't exist: %v", loc)
		require.False(t, r.dead, "row %v deleted twice", loc)
		r.dead = true
	}
	for _, d := range w.eqDel {
		for _, r := range tbl.rows {
			if r.key == d.key && r.part == d.part && r.seq < tbl.seq {
				r.dead = true
			}
		}
	}
	for key, ref := range w.pending {
		tbl.index[key] = ref.location
	}
}

// live returns the live rows of every key.
func (tbl *simTable) live() map[string][]*simStored {
	out := map[string][]*simStored{}
	for _, r := range tbl.rows {
		if !r.dead {
			out[r.key] = append(out[r.key], r)
		}
	}
	return out
}

// requireOneLiveRowPerKey checks the upsert promise: each key has one live row, its newest.
func (tbl *simTable) requireOneLiveRowPerKey(t *testing.T) {
	t.Helper()
	live := tbl.live()
	require.Len(t, live, len(tbl.latest))
	for key, want := range tbl.latest {
		got := live[key]
		require.Len(t, got, 1, "key %s: live rows %v", key, describeRows(got))
		require.Same(t, want, got[0], "key %s: an older copy survived", key)
	}
}

func describeRows(rows []*simStored) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = fmt.Sprintf("%s@%s:%d(seq %d)", r.op, r.loc.FilePath, r.loc.Position, r.seq)
	}
	return out
}

// simTableSchema is a table with _olake_id, _op_type and an identity-partitioned column p.
var simTableSchema = func() *arrow.Schema {
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "_olake_id", Type: "string", Required: true},
		{Id: 2, Name: "_op_type", Type: "string"},
		{Id: 3, Name: "p", Type: "string"},
	}})
	if err != nil {
		panic(err)
	}
	return s
}()

func simPartitioner(t *testing.T) *partitioner {
	part, err := newPartitioner([]*proto.PartitionSpecField{
		{SourceId: 3, SourceColumn: "p", Transform: "identity", FieldId: 1000, Name: "p"},
	}, simTableSchema)
	require.NoError(t, err)
	return part
}

func simRecord(mem memory.Allocator, rows []simRow) arrow.RecordBatch {
	b := array.NewRecordBuilder(mem, simTableSchema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.StringBuilder).Append(r.key)
		b.Field(1).(*array.StringBuilder).Append(r.op)
		b.Field(2).(*array.StringBuilder).Append(r.part)
	}
	return b.NewRecordBatch()
}

// simUnit is one unit of work against the simulated table.
type simUnit struct {
	backfill, append bool
	dedup            bool
	unmatched        bool
	records          [][]simRow
}

func runSimUnit(t *testing.T, mem memory.Allocator, tbl *simTable, mode types.UpdateType, n int, u simUnit) {
	t.Helper()
	part := simPartitioner(t)
	w := &simWriter{
		t: t, ctx: compute.WithAllocator(context.Background(), mem), mem: mem, table: tbl,
		unit: fmt.Sprintf("unit%d", n), part: part,
		rules: &deleteRules{mode: mode, upsert: !u.append && !u.backfill, insertWindowOpen: u.dedup,
			unmatchedAsInsert: u.unmatched},
		byLoc: map[types.RowLocation]*simStored{}, fileRows: map[string]int64{},
	}
	switch {
	case u.append:
	case mode == types.UpdateTypeEquality:
		if w.rules.upsert {
			w.seen = map[string]rowReference{}
		}
	default:
		w.pending = map[string]rowReference{}
	}
	for _, rows := range u.records {
		w.write(rows)
	}
	w.commit()
}

// rows parses "op key part" triples: "uK1a dK2b" is u on K1 in partition a, d on K2 in b.
func rows(spec string) []simRow {
	var out []simRow
	for _, f := range strings.Fields(spec) {
		out = append(out, simRow{op: f[:1], key: f[1 : len(f)-1], part: f[len(f)-1:]})
	}
	return out
}

// TestDeleteRulesUnitScenarios runs whole units through the rules and the partitioner and checks
// which rows stay live in a model of the table.
func TestDeleteRulesUnitScenarios(t *testing.T) {
	type check func(t *testing.T, tbl *simTable)
	oneLive := func(t *testing.T, tbl *simTable) { tbl.requireOneLiveRowPerKey(t) }
	scenarios := []struct {
		name  string
		modes []types.UpdateType
		units []simUnit
		check check
	}{
		{
			// K moved partition inside one record, and its newer copy's partition (a) is written
			// first. Decided per slice, the older copy would delete the newer one.
			name:  "key moves partition inside one record, newer partition first",
			modes: allModes,
			units: []simUnit{{dedup: false, records: [][]simRow{rows("cXa cK1b uK1a")}}},
			check: oneLive,
		},
		{
			name:  "key moves partition between records of one unit",
			modes: allModes,
			units: []simUnit{{records: [][]simRow{rows("cK1a cK2a"), rows("uK1b"), rows("dK1c cK2b")}}},
			check: oneLive,
		},
		{
			// [d K] in one record and [c K] in a later one leave one live row; the c is outside the
			// insert window.
			name:  "c after this Writer's own d in an earlier record",
			modes: allModes,
			units: []simUnit{{dedup: false, records: [][]simRow{rows("cK1a"), rows("dK1a"), rows("cK1a")}}},
			check: oneLive,
		},
		{
			name:  "c after this Writer's own c in an earlier record",
			modes: allModes,
			units: []simUnit{{dedup: false, records: [][]simRow{rows("cK1a cK2a"), rows("cK1a")}}},
			check: oneLive,
		},
		{
			// The insert window: the first CDC run replays rows the backfill holds.
			name:  "backfill then CDC with the insert window open",
			modes: allModes,
			units: []simUnit{
				{backfill: true, records: [][]simRow{rows("rK1a rK2a rK3b")}},
				{dedup: true, records: [][]simRow{rows("cK1a uK2a cK3b cK4b")}},
			},
			check: oneLive,
		},
		{
			// Outside the window a c is a true insert. A key deleted in one unit and inserted again
			// in a later one keeps its soft-deleted d row beside the new c.
			name:  "c outside the window keeps an earlier commit's row",
			modes: allModes,
			units: []simUnit{
				{dedup: true, records: [][]simRow{rows("cK1a")}},
				{dedup: false, records: [][]simRow{rows("dK1a")}},
				{dedup: false, records: [][]simRow{rows("cK1a")}},
			},
			check: func(t *testing.T, tbl *simTable) {
				live := tbl.live()["K1"]
				require.Len(t, live, 2)
				assert.Equal(t, []string{"d", "c"}, []string{live[0].op, live[1].op})
			},
		},
		{
			// Kafka upsert: every change is u; an unmatched u is stored as c (index modes).
			name:  "unmatched update stored as insert",
			modes: indexModes,
			units: []simUnit{
				{unmatched: true, records: [][]simRow{rows("uK1a uK2a uK1a")}},
				{unmatched: true, records: [][]simRow{rows("uK2a uK3a")}},
			},
			check: func(t *testing.T, tbl *simTable) {
				tbl.requireOneLiveRowPerKey(t)
				stored := []string{}
				for _, r := range tbl.rows {
					stored = append(stored, r.key+r.op)
				}
				assert.Equal(t, []string{"K1c", "K2c", "K1u", "K2u", "K3c"}, stored)
			},
		},
		{
			// Append mode: data rows only, nothing deleted, every copy stays.
			name:  "append mode",
			modes: allModes,
			units: []simUnit{
				{append: true, records: [][]simRow{rows("cK1a uK1a"), rows("dK1b")}},
				{append: true, records: [][]simRow{rows("uK1a")}},
			},
			check: func(t *testing.T, tbl *simTable) {
				assert.Len(t, tbl.live()["K1"], 4)
				assert.Empty(t, tbl.index, "append mode records no row index")
			},
		},
		{
			// A backfill writes no delete; its rows reach the index (index modes) or are
			// replaced by equality deletes (equality mode) when CDC updates them.
			name:  "backfill rows found by a later update",
			modes: allModes,
			units: []simUnit{
				{backfill: true, records: [][]simRow{rows("rK1a rK2b")}},
				{backfill: true, records: [][]simRow{rows("rK3a")}},
				{dedup: false, records: [][]simRow{rows("uK1a dK2b uK3a")}},
			},
			check: oneLive,
		},
	}
	for _, sc := range scenarios {
		for _, mode := range sc.modes {
			t.Run(sc.name+"/"+string(mode), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				tbl := newSimTable()
				for n, u := range sc.units {
					if mode == types.UpdateTypeEquality && u.unmatched {
						continue
					}
					runSimUnit(t, mem, tbl, mode, n, u)
				}
				sc.check(t, tbl)
			})
		}
	}
}

// TestDeleteRulesRandomUnits pushes random CDC traffic through many units in every mode and checks
// after each commit that every key has exactly its newest row live. Keys keep their partition
// across units: equality deletes reach only their own partition, a known limit of equality
// mode. Inside a unit rows move partition freely, except a key's first row of the unit in
// equality mode (its equality delete must reach the home partition). Outside the insert window a
// c is only sent for a key no commit holds, as a source sends it.
func TestDeleteRulesRandomUnits(t *testing.T) {
	keys := []string{"K0", "K1", "K2", "K3", "K4", "K5", "K6", "K7", "K8", "K9"}
	partitions := []string{"a", "b", "c"}
	for _, mode := range allModes {
		for seed := uint64(1); seed <= 20; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", mode, seed), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				rng := rand.New(rand.NewPCG(seed, 99)) // #nosec G404 -- a seeded generator: the test repeats exactly
				home := map[string]string{}
				for _, k := range keys {
					home[k] = partitions[rng.IntN(len(partitions))]
				}
				tbl := newSimTable()

				// A backfill over some keys, in two chunks.
				backfill := simUnit{backfill: true}
				for _, k := range keys[:6] {
					if len(backfill.records) == 0 || rng.IntN(2) == 0 {
						backfill.records = append(backfill.records, nil)
					}
					last := len(backfill.records) - 1
					backfill.records[last] = append(backfill.records[last], simRow{key: k, op: "r", part: home[k]})
				}
				runSimUnit(t, mem, tbl, mode, 0, backfill)
				tbl.requireOneLiveRowPerKey(t)

				for n := 1; n <= 8; n++ {
					u := simUnit{dedup: n == 1} // the first CDC run has the window open
					committed := map[string]bool{}
					for k := range tbl.latest {
						committed[k] = true
					}
					inUnit := map[string]bool{}
					for range 1 + rng.IntN(4) {
						var rec []simRow
						for range 1 + rng.IntN(25) {
							k := keys[rng.IntN(len(keys))]
							part := home[k]
							// A key moves inside the unit. In equality mode not on its first row:
							// that row's equality delete must reach the home partition.
							if (inUnit[k] || mode != types.UpdateTypeEquality) && rng.IntN(5) == 0 {
								part = partitions[rng.IntN(len(partitions))]
							}
							inUnit[k] = true
							op := []string{"c", "u", "d"}[rng.IntN(3)]
							if op == "c" && !u.dedup && committed[k] {
								op = "u"
							}
							rec = append(rec, simRow{key: k, op: op, part: part})
						}
						u.records = append(u.records, rec)
					}
					// Each key's last row of the unit goes back to its home partition, so the
					// next unit's equality delete reaches it.
					u.records = append(u.records, nil)
					for _, k := range keys {
						if row, ok := lastRow(u.records, k); ok && row.part != home[k] {
							u.records[len(u.records)-1] = append(u.records[len(u.records)-1],
								simRow{key: k, op: "u", part: home[k]})
						}
					}
					if len(u.records[len(u.records)-1]) == 0 {
						u.records = u.records[:len(u.records)-1]
					}
					runSimUnit(t, mem, tbl, mode, n, u)
					tbl.requireOneLiveRowPerKey(t)
				}
			})
		}
	}
}

func lastRow(records [][]simRow, key string) (simRow, bool) {
	for r := len(records) - 1; r >= 0; r-- {
		for i := len(records[r]) - 1; i >= 0; i-- {
			if records[r][i].key == key {
				return records[r][i], true
			}
		}
	}
	return simRow{}, false
}
