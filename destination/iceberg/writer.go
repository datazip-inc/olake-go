package iceberg

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// errWriterDone is returned by a call after Commit or Abort.
var errWriterDone = errors.New("iceberg writer is already committed or aborted")

// equalityDelete is one equality delete: the key, and the partition of the row being written.
type equalityDelete struct {
	part filewriter.Partition
	key  string
}

// icebergWriter is the Writer: one per unit of work. Its methods run on one goroutine at a time,
// so it holds no lock; it has no schema of its own (the schema is the Table's).
type icebergWriter struct {
	table     *icebergTable
	opts      destination.WriterOptions
	session   javaSession                // this unit's Java session; closed on Commit and on Abort
	data      *filewriter.FileWriter     // data files
	eq        *filewriter.FileWriter     // equality deletes; nil unless upsert + equality mode
	pos       *filewriter.FileWriter     // position deletes, sorted per file; nil in dv and append modes
	eqSchema  *arrow.Schema              // equality-delete files: _olake_id with the table's field ID
	planner   *deletePlanner             // rows in, decisions out
	seen      map[string]rowRef          // _olake_id → last row this Writer wrote; equality mode only
	index     *types.StreamIndexThread   // this Writer's rows over the shared index
	dvs       *dvPositions               // deletion-vector positions; dv mode only
	resolver  *unavailableValuesResolver // TOAST; nil without a row index
	committed bool                       // a retried backfill chunk whose ID olake_2pc already holds
	done      bool                       // Commit or Abort already ran
}

// Write decides, then writes, then applies. The decisions run on the whole record in row order,
// before Split: slices come in first-seen partition order, so a key that moved partition inside
// one record would otherwise let its older copy delete the newer one. Each written row is mapped
// back to its record row.
//
// rec carries a schema the table published: the current one, or an older one when another Writer
// evolved the table after this batch's convert read it. Both are written as they are: field IDs
// never change, and Iceberg reads an older file by ID (a column it lacks reads as null, an int
// column reads as long). The data FileWriter projects or rolls.
func (w *icebergWriter) Write(ctx context.Context, rec arrow.RecordBatch) error {
	defer rec.Release()
	if w.done {
		return errWriterDone
	}
	if w.committed || rec.NumRows() == 0 {
		return nil // a committed backfill chunk writes nothing again
	}
	ops, ids, err := w.keyColumns(rec)
	if err != nil {
		return err
	}
	plan, err := w.planner.Plan(ops, ids, w.earlier) // step 1: decisions in row order; lookups
	if err != nil {
		return err
	}
	// Step 2: patch _op_type in place, before Split, so every slice copies the patched bytes.
	// Every value is one byte (c, u, d, r), so u → c overwrites that byte in the value buffer;
	// offsets stay, nothing is rebuilt. Safe: the Writer owns the record and its buffers.
	for i := range plan {
		if plan[i].storeAs != 0 {
			ops[i] = plan[i].storeAs
		}
	}
	parts, err := w.table.part.Split(ctx, rec) // step 3: one record per partition
	if err != nil {
		return err
	}
	defer filewriter.ReleaseSlices(parts)
	var at []rowRef // record row → where it was written; only when apply reads it
	if plan != nil || w.index != nil {
		at = make([]rowRef, rec.NumRows())
	}
	for _, s := range parts {
		loc, err := w.data.Write(ctx, s.Part, s.Rec) // step 4: file and first row of the slice
		if err != nil {
			return err
		}
		if at == nil {
			continue
		}
		for i := range int(s.Rec.NumRows()) {
			at[s.Row(i)] = rowRef{part: s.Part,
				loc: types.RowLocation{FilePath: loc.Path, Position: loc.FirstRow + int64(i)}}
		}
	}
	return w.apply(ctx, ids, plan, at) // step 5: deletes, seen, index, in row order
}

// keyColumns returns _op_type as one byte per row and _olake_id, after checking that the record
// has them where the table's schema has them.
func (w *icebergWriter) keyColumns(rec arrow.RecordBatch) ([]byte, *array.String, error) {
	n := int(rec.NumRows())
	column := func(pos int, name string) (*array.String, error) {
		if pos >= int(rec.NumCols()) || rec.ColumnName(pos) != name {
			return nil, fmt.Errorf("record has no %s column at position %d", name, pos)
		}
		col, ok := rec.Column(pos).(*array.String)
		if !ok {
			return nil, fmt.Errorf("record column %s is %s, not a string", name, rec.Column(pos).DataType())
		}
		if col.NullN() > 0 {
			return nil, destination.WriteFailure(fmt.Errorf("record has %d null %s value(s)", col.NullN(), name))
		}
		return col, nil
	}
	ids, err := column(w.table.idCol, constants.OlakeID)
	if err != nil {
		return nil, nil, err
	}
	opCol, err := column(w.table.opCol, constants.OpType)
	if err != nil {
		return nil, nil, err
	}
	for i := range n {
		if opCol.ValueLen(i) != 1 {
			return nil, nil, destination.WriteFailure(fmt.Errorf("row %d has _op_type %q: one of c, u, d, r was expected",
				i, opCol.Value(i)))
		}
	}
	return opCol.ValueBytes(), ids, nil
}

// earlier reports where an older copy of key lives: a row this Writer wrote (any partition) or,
// in index modes and unless ownOnly, a committed row.
func (w *icebergWriter) earlier(key string, ownOnly bool) (rowRef, bool, error) {
	if w.seen != nil {
		ref, ok := w.seen[key]
		return ref, ok, nil
	}
	if w.index == nil {
		return rowRef{}, false, nil
	}
	// A c outside the insert window: finds a key deleted and re-inserted in this unit (c, d, c).
	if ownOnly {
		loc, ok := w.index.Pending(key) // this Writer's changes only: a map read, no pebble read
		return rowRef{loc: loc}, ok, nil
	}
	loc, ok, err := w.index.Lookup(key) // own changes first, then pebble
	return rowRef{loc: loc}, ok, err    // an index hit has no partition: see apply
}

// apply runs after every slice is written, over the record's rows in order: row i went to at[i].
func (w *icebergWriter) apply(ctx context.Context, ids *array.String, plan []rowPlan, at []rowRef) error {
	if plan == nil { // backfill or append unit: no deletes; index modes still record every row
		for i := range at { // at is nil without an index
			w.index.Put(strings.Clone(ids.Value(i)), at[i].loc)
		}
		return nil
	}
	var eqDel []equalityDelete // each for the partition of the row being written
	var posDel []rowRef        // position deletes, each for the partition of the row it deletes
	for i, p := range plan {
		prev := p.prev
		if p.prevRow >= 0 { // the earlier copy is an earlier row of this record
			prev = at[p.prevRow]
		}
		if p.posDelete && w.seen == nil && p.prevRow < 0 {
			// An index hit carries no partition (types.RowLocation has none), so the delete goes
			// to the partition being written, as in earlier versions.
			prev.part = at[i].part
		}
		switch {
		case p.posDelete && w.dvs != nil:
			if err := w.dvs.add(ctx, prev); err != nil { // sent to Java every 100,000 positions
				return err
			}
		case p.posDelete:
			posDel = append(posDel, prev)
		case p.eqDelete:
			eqDel = append(eqDel, equalityDelete{part: at[i].part, key: ids.Value(i)})
		}
		key := strings.Clone(ids.Value(i)) // the record's buffers are released after Write
		if w.seen != nil {
			w.seen[key] = at[i]
		}
		if w.index != nil { // index modes record every row
			w.index.Put(key, at[i].loc)
		}
	}
	return w.writeDeletes(ctx, eqDel, posDel)
}

// writeDeletes writes one record's deletes, grouped by partition in first-seen order: one
// equality-delete record (the _olake_id column) per partition, and the position deletes per
// partition of the rows they delete. Equality mode writes one position-delete file per data file, as
// earlier versions did: a partition-wide one would fail a compaction of that partition meanwhile.
func (w *icebergWriter) writeDeletes(ctx context.Context, eqDel []equalityDelete, posDel []rowRef) error {
	if len(eqDel) > 0 {
		if w.eq == nil {
			return errors.New("equality deletes planned for a Writer that writes none")
		}
		var order []filewriter.Partition
		keys := map[string][]string{}
		for _, d := range eqDel {
			if _, ok := keys[d.part.Key]; !ok {
				order = append(order, d.part)
			}
			keys[d.part.Key] = append(keys[d.part.Key], d.key)
		}
		for _, part := range order {
			rec := w.equalityRecord(keys[part.Key])
			_, err := w.eq.Write(ctx, part, rec)
			rec.Release()
			if err != nil {
				return err
			}
		}
	}
	if len(posDel) > 0 {
		if w.pos == nil {
			return errors.New("position deletes planned for a Writer that writes none")
		}
		var order []filewriter.Partition
		rows := map[string][]filewriter.Position{}
		for _, d := range posDel {
			if w.eq != nil { // equality mode: one delete file per data file
				d.part.Key = d.loc.FilePath
			}
			if _, ok := rows[d.part.Key]; !ok {
				order = append(order, d.part)
			}
			rows[d.part.Key] = append(rows[d.part.Key], filewriter.Position{Path: d.loc.FilePath, Pos: d.loc.Position})
		}
		for _, part := range order {
			if err := w.pos.WritePositions(ctx, part, rows[part.Key]); err != nil {
				return err
			}
		}
	}
	return nil
}

// equalityRecord is an equality-delete record: the keys, in the _olake_id column.
func (w *icebergWriter) equalityRecord(keys []string) arrow.RecordBatch {
	b := array.NewStringBuilder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues(keys, nil)
	col := b.NewArray()
	defer col.Release()
	return array.NewRecordBatch(w.eqSchema, []arrow.Array{col}, int64(len(keys)))
}

// EvolveSchema is convert's call in a batch that needs new or wider columns: the Table's
// evolveSchema on this Writer's Java session. It returns the table's schema, field IDs included;
// convert builds with it, so Write never fits a record to the table.
func (w *icebergWriter) EvolveSchema(ctx context.Context, proposed *arrow.Schema) (*arrow.Schema, error) {
	if w.done {
		return nil, errWriterDone
	}
	return w.table.evolveSchema(ctx, w.session, proposed.Fields())
}

// Commit closes the files (footers, uploads) with no lock held, then commits files and state in
// one snapshot under the Table's lock, then applies the row index.
func (w *icebergWriter) Commit(ctx context.Context, state *types.MetadataState) error {
	if w.done {
		return errWriterDone
	}
	w.closeResolver() // before the uploads
	// 1. Close files: footers and uploads, no lock held. Position-delete files sort here.
	files, err := filewriter.CloseAll(ctx, w.data, w.eq, w.pos) // nil FileWriters are skipped
	if err == nil {
		err = w.dvs.flush(ctx) // the rest of the deletion-vector positions; nil-safe
	}
	if err != nil {
		return err // Thread.Close aborts
	}
	// 2. Units with nothing to commit: no Java call, no snapshot:
	//    - a backfill chunk with no files: its ID isn't recorded; a retry reads the chunk again
	//      and finds nothing. This covers a retry of a committed chunk too;
	//    - a non-backfill unit with no files and no state.
	empty := len(files) == 0 && w.dvs.empty()
	if empty && (w.opts.Backfill || state == nil) {
		w.finish(ctx)
		return nil
	}
	// 3. The commit step, under the Table's lock: files + olake_2pc state in one snapshot, then
	//    the index.
	if err := w.table.commit(ctx, w, files, state); err != nil {
		return err // Thread.Close calls Abort, which keeps uploaded files: the commit may have applied
	}
	w.finish(ctx) // the commit applied: nothing after it may fail the unit
	return nil
}

// Abort drops what this unit holds: open files and their uploads, position buffers, index
// changes, the resolver and the Java session. It deletes no uploaded file: after a failed commit
// Go can't tell whether it applied, and a snapshot may point at those files. Files of a unit that
// never committed stay as orphans; Iceberg's orphan-file cleanup (remove_orphan_files) removes
// them. Idempotent; safe after a failed Commit.
func (w *icebergWriter) Abort(ctx context.Context) error {
	if w.done {
		return nil
	}
	w.closeResolver()
	filewriter.AbortAll(ctx, w.data, w.eq, w.pos) // open files dropped, their uploads canceled
	w.index = nil                                 // this unit's index changes are never applied
	w.seen = nil
	w.finish(ctx)
	return nil
}

// finish closes the unit's Java session, on success and on failure. A CLOSE_SESSION error is
// logged, never returned: after a commit it must not turn a committed unit into a failed one. It
// runs after a cancel too, on its own context.
func (w *icebergWriter) finish(ctx context.Context) {
	w.done = true
	if err := w.table.dest.java.CloseSession(ctx, w.session); err != nil {
		logger.Warnf("Thread[%s]: %s", w.opts.ID, err)
	}
}

// closeResolver frees the cached TOAST values and gives this Writer's share of the resolver's
// cache budget back. It runs once.
func (w *icebergWriter) closeResolver() {
	if w.resolver != nil {
		w.resolver.Close()
		w.resolver = nil
	}
}

// RecoverUnavailableValues implements destination.ValueResolver (Postgres unchanged TOAST). The
// resolver may need a row this Writer wrote into a file that is still open: it calls
// w.data.Flush(paths), which closes and uploads those files early; positions, seen and deletes
// stay valid.
func (w *icebergWriter) RecoverUnavailableValues(ctx context.Context, records []types.RawRecord,
	maxBytes int64) (int, error) {
	if w.done {
		return 0, errWriterDone
	}
	if w.resolver == nil {
		return len(records), nil
	}
	return w.resolver.RecoverUnavailableValues(ctx, records, maxBytes)
}
