package iceberg

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// errWriterDone is returned by a call after Commit or Abort.
var errWriterDone = errors.New("iceberg writer is already committed or aborted")

// icebergWriter is the Writer: one per unit of work. Its methods run on one goroutine at a time,
// so it holds no lock; it has no schema of its own (the schema is the Table's).
type icebergWriter struct {
	table           *icebergTable
	opts            destination.WriterOptions
	session         javaSession                // this unit's Java session; closed on Commit and on Abort
	dataFiles       *filewriter.FileWriter     // data files
	equalityFiles   *filewriter.FileWriter     // equality deletes; nil unless upsert + equality mode
	positionFiles   *filewriter.FileWriter     // position deletes, sorted per file; nil in dv and append modes
	equalitySchema  *arrow.Schema              // equality-delete files: _olake_id with the table's field ID
	rules           *deleteRules               // rows in, decisions out
	seen            map[string]rowReference    // _olake_id → last row this Writer wrote; equality mode only
	index           *types.StreamIndexThread   // this Writer's rows over the shared index
	deletionVectors *dvPositions               // deletion-vector positions; dv mode only
	resolver        *unavailableValuesResolver // TOAST; nil without a row index
	committed       bool                       // a retried backfill chunk whose ID olake_2pc already holds
	done            bool                       // Commit or Abort already ran
}

// Write writes one record in four steps:
//  1. decide what every row deletes, on the whole record in row order (deleteRules.Decide);
//  2. store an unmatched update as an insert;
//  3. write the rows, split by partition, and note where each one went;
//  4. write the deletes, and record every row for later lookups.
//
// record carries a schema the table published: the current one, or an older one when another Writer
// evolved the table after this batch's convert read it. Both are written as they are: field IDs
// never change, and Iceberg reads an older file by ID (a column it lacks reads as null, an int
// column reads as long). The data FileWriter projects or rolls.
func (w *icebergWriter) Write(ctx context.Context, record arrow.RecordBatch) error {
	defer record.Release()
	if w.done {
		return errWriterDone
	}
	if w.committed || record.NumRows() == 0 {
		return nil // a committed backfill chunk writes nothing again
	}
	opTypes, ids, err := w.keyColumns(record)
	if err != nil {
		return err
	}
	deletes, err := w.rules.Decide(opTypes, ids, w.earlier)
	if err != nil {
		return err
	}
	storeUnmatchedAsInserts(opTypes, deletes)
	written, err := w.dataFiles.Write(ctx, record)
	if err != nil {
		return err
	}
	var locations []rowReference // where each record row went; only when applyDeletes reads it
	if deletes != nil || w.index != nil {
		locations = rowLocations(written, int(record.NumRows()))
	}
	return w.applyDeletes(ctx, ids, deletes, locations)
}

// storeUnmatchedAsInserts patches _op_type in place before the record is written, so every file
// gets the patched byte. Every value is one byte (c, u, d, r), so u → c overwrites that byte in the
// value buffer; offsets stay, nothing is rebuilt. Safe: the Writer owns the record and its buffers.
func storeUnmatchedAsInserts(opTypes []byte, deletes []rowDeletes) {
	for row := range deletes {
		if deletes[row].storeAsInsert {
			opTypes[row] = 'c'
		}
	}
}

// rowLocations is where each of a record's rowCount rows was written, in record order.
func rowLocations(written []filewriter.Written, rowCount int) []rowReference {
	locations := make([]rowReference, rowCount)
	for _, part := range written {
		for partitionRow := range int(part.RowCount) {
			locations[part.RecordRow(partitionRow)] = rowReference{partition: part.Partition,
				location: types.RowLocation{FilePath: part.Path, Position: part.FirstRow + int64(partitionRow)}}
		}
	}
	return locations
}

// keyColumns returns _op_type as one byte per row and _olake_id, after checking that the record
// has them where the table's schema has them.
func (w *icebergWriter) keyColumns(record arrow.RecordBatch) ([]byte, *array.String, error) {
	rowCount := int(record.NumRows())
	column := func(columnIndex int, name string) (*array.String, error) {
		if columnIndex >= int(record.NumCols()) || record.ColumnName(columnIndex) != name {
			return nil, fmt.Errorf("record has no %s column at position %d", name, columnIndex)
		}
		values, ok := record.Column(columnIndex).(*array.String)
		if !ok {
			return nil, fmt.Errorf("record column %s is %s, not a string", name, record.Column(columnIndex).DataType())
		}
		if values.NullN() > 0 {
			return nil, destination.WriteFailure(fmt.Errorf("record has %d null %s value(s)", values.NullN(), name))
		}
		return values, nil
	}
	ids, err := column(w.table.idColumn, constants.OlakeID)
	if err != nil {
		return nil, nil, err
	}
	opTypeColumn, err := column(w.table.opTypeColumn, constants.OpType)
	if err != nil {
		return nil, nil, err
	}
	for row := range rowCount {
		if opTypeColumn.ValueLen(row) != 1 {
			return nil, nil, destination.WriteFailure(fmt.Errorf("row %d has _op_type %q: one of c, u, d, r was expected",
				row, opTypeColumn.Value(row)))
		}
	}
	return opTypeColumn.ValueBytes(), ids, nil
}

// earlier reports where an older copy of key lives: a row this Writer wrote (any partition) or,
// in index modes and unless pendingOnly, a committed row.
func (w *icebergWriter) earlier(key string, pendingOnly bool) (rowReference, bool, error) {
	if w.seen != nil {
		seenRow, ok := w.seen[key]
		return seenRow, ok, nil
	}
	if w.index == nil {
		return rowReference{}, false, nil
	}
	// A c outside the insert window: finds a key deleted and re-inserted in this unit (c, d, c).
	if pendingOnly {
		location, ok := w.index.Pending(key) // this Writer's changes only: a map read, no pebble read
		return rowReference{location: location}, ok, nil
	}
	location, ok, err := w.index.Lookup(key)         // own changes first, then pebble
	return rowReference{location: location}, ok, err // an index hit has no partition: see applyDeletes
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
	files, err := filewriter.CloseAll(ctx, w.dataFiles, w.equalityFiles, w.positionFiles) // nil FileWriters are skipped
	if err == nil {
		err = w.deletionVectors.flush(ctx) // the rest of the deletion-vector positions; nil-safe
	}
	if err != nil {
		return err // Thread.Close aborts
	}
	// 2. Units with nothing to commit: no Java call, no snapshot:
	//    - a backfill chunk with no files: its ID isn't recorded; a retry reads the chunk again
	//      and finds nothing. This covers a retry of a committed chunk too;
	//    - a non-backfill unit with no files and no state.
	empty := len(files) == 0 && w.deletionVectors.empty()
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
	filewriter.AbortAll(ctx, w.dataFiles, w.equalityFiles, w.positionFiles) // open files dropped, their uploads canceled
	w.index = nil                                                           // this unit's index changes are never applied
	w.seen = nil
	w.finish(ctx)
	return nil
}

// finish closes the unit's Java session, on success and on failure. A CLOSE_SESSION error is
// logged, never returned: after a commit it must not turn a committed unit into a failed one. It
// runs after a cancel too, on its own context.
func (w *icebergWriter) finish(ctx context.Context) {
	w.done = true
	if err := w.table.destination.java.CloseSession(ctx, w.session); err != nil {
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

// RecoverUnavailableValues implements destination.Writer (Postgres unchanged TOAST). The
// resolver may need a row this Writer wrote into a file that is still open: it calls
// w.dataFiles.Flush(paths), which closes and uploads those files early; positions, seen and deletes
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
