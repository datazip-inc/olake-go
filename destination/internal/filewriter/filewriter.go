// Package filewriter writes one engine Writer's Parquet files of one kind, for both engines:
//
//	filewriter.go  one open file per partition, rolled by size or by a schema change, with a cap
//	               on the bytes they buffer; position deletes sorted per file; Split, a record's
//	               rows grouped by partition (each engine supplies only its partition rule)
//	file.go        one Parquet file, its row groups closed by size
//	schema.go      the file settings (Props) and the Arrow → Parquet schema
//
// Each engine's Write says what to write (partition, file kind, settings, where the bytes go); the
// FileWriter writes it and reports where every row went.
package filewriter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/utils"
)

// Kind is what a file holds.
type Kind int

const (
	Data Kind = iota
	EqualityDelete
	PositionDelete
)

func (k Kind) String() string {
	switch k {
	case Data:
		return "data"
	case EqualityDelete:
		return "equality delete"
	case PositionDelete:
		return "position delete"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

// Default target sizes, used when Spec.TargetSize is not set. The memory tests lower them through
// the *FileSizeTestEnv variables.
var (
	DefaultDataTargetSize   = constants.SizeFromEnv(constants.ArrowDataFileSizeTestEnv, 512<<20)
	DefaultDeleteTargetSize = constants.SizeFromEnv(constants.ArrowDeleteFileSizeTestEnv, 64<<20)
)

// Spec is set once by the engine, per file kind per Writer.
type Spec struct {
	Kind       Kind
	Props      Props // codec, level, row-group size, dictionary policy, key-value metadata
	TargetSize int64 // start a new file past this; 0 = the kind's default
	// NewOutput names and opens a new file. Iceberg: Java names the file and gets it while Go writes
	// it. Parquet: a local file in the unit's temp folder (or in place, in local mode).
	NewOutput func(ctx context.Context, p Partition, k Kind) (path string, out Output, err error)
	// PositionSchema: PositionDelete kind only. Iceberg's file_path (string) and pos (int64) with
	// their reserved field IDs.
	PositionSchema *arrow.Schema
}

// Partition is where a file's rows belong.
type Partition struct {
	Key    string // map key of the open file
	Values []any  // Iceberg partition values, for the commit
	Path   string // partition path segment: "day=2024-05-01", or the Parquet template path
}

// Location is where a written slice went.
type Location struct {
	Path     string // the file the rows went into
	FirstRow int64  // row i of the slice sits at FirstRow + i
}

// FileInfo describes one closed file.
type FileInfo struct {
	Path      string
	Kind      Kind
	Partition Partition
	Rows      int64
	Bytes     int64
	// NaNs is the NaN values of each float column, by Iceberg field ID; nil without field IDs.
	NaNs map[int32]int64
}

// Position is one row to delete. PositionDelete kind only.
type Position struct {
	Path string // the data file
	Pos  int64  // the row in it
}

// bufferRowGroups bounds the bytes a Writer buffers: row groups across its open files ≤ 4 × the
// row-group size. Open files have no limit: one per partition. A cap would roll files of a backfill
// spread over many partitions again and again: thousands of tiny files.
const bufferRowGroups = 4

// closeAtOnce is how many files a FileWriter closes at the same time. A close waits until the upload
// is stored, so one by one a unit spread over 2000 partitions waited 2000 times.
const closeAtOnce = 8

// positionBytes is the memory one buffered Position takes: a string header and an int64. The path
// text is shared with the data file's Location.
const positionBytes = 24

// positionRecordRows: a position-delete file is written in records of at most this many rows, so a
// full buffer never becomes one record holding every path's text at once.
const positionRecordRows = 64 << 10

// FileWriter keeps one open Parquet file per partition for one file kind. One per file kind per
// engine Writer; used by that Writer's goroutine only.
type FileWriter struct {
	spec      Spec
	open      map[string]*openFile  // partition key → its open file
	positions map[string]*posBuffer // PositionDelete kind: partition key → rows not written yet
	done      []FileInfo            // closed files, returned by Close and Abort
	buffered  int64                 // bytes held (row groups, positions): kept under the cap
	// err is the first failure that lost rows already accepted (a file that failed to close, a
	// position buffer that failed to write). Every later call but Abort returns it, so a unit
	// can't commit without those rows.
	err error
}

type openFile struct {
	file     *parquetFile
	schema   *arrow.Schema // the schema this file was opened with
	info     FileInfo
	buffered int64 // file.Buffered() as last counted into FileWriter.buffered
}

// posBuffer holds one partition's position deletes until they become a file.
type posBuffer struct {
	part Partition
	rows []Position
}

// New returns a FileWriter for spec. A zero TargetSize becomes the kind's default (512 MB data,
// 64 MB deletes), a zero row-group size 128 MB.
func New(spec Spec) *FileWriter {
	if spec.TargetSize <= 0 {
		spec.TargetSize = DefaultDataTargetSize
		if spec.Kind != Data {
			spec.TargetSize = DefaultDeleteTargetSize
		}
	}
	if spec.Props.RowGroupBytes <= 0 {
		spec.Props.RowGroupBytes = defaultRowGroupBytes
	}
	return &FileWriter{spec: spec, open: map[string]*openFile{}, positions: map[string]*posBuffer{}}
}

// Write appends rec to the partition's open file and reports where its first row went. A slice
// always lands in one file: files roll between writes, never inside one. An empty rec writes
// nothing. The caller keeps ownership of rec.
func (w *FileWriter) Write(ctx context.Context, p Partition, rec arrow.RecordBatch) (Location, error) {
	if w.spec.Kind == PositionDelete {
		return Location{}, errors.New("position deletes are written with WritePositions, sorted per file")
	}
	if w.err != nil {
		return Location{}, w.err
	}
	if rec.NumRows() == 0 {
		return Location{}, nil
	}
	f := w.open[p.Key]

	// 1. Schema rule, per open file. Same pointer → write. If the only differences are
	//    columns the file lacks or holds narrower, and they are all null in this slice → project
	//    the slice onto the file's schema (no value copied). Anything else → roll the file.
	if f != nil && rec.Schema() != f.schema {
		if proj, ok := project(rec, f.schema); ok {
			defer proj.Release()
			rec = proj
		} else {
			if err := w.closeFiles(ctx, f); err != nil {
				return Location{}, err
			}
			f = nil
		}
	}

	// 2. Open a file: one per partition, no limit.
	if f == nil {
		var err error
		if f, err = w.newFile(ctx, p, rec.Schema()); err != nil {
			return Location{}, err
		}
	}

	// 3. Write. A failed write leaves the file unusable: it is dropped, with its rows.
	loc := Location{Path: f.info.Path, FirstRow: f.file.Rows()}
	if err := f.file.Write(ctx, rec); err != nil {
		w.dropFile(ctx, f)
		return Location{}, w.fail(fmt.Errorf("failed to write %s file %s: %w", w.spec.Kind, f.info.Path, err))
	}
	w.recount(f)

	// 4. Roll at the target size; keep the buffers under this Writer's cap.
	if f.file.Size() >= w.spec.TargetSize {
		if err := w.closeFiles(ctx, f); err != nil {
			return Location{}, err
		}
	}
	if err := w.keepUnderCap(); err != nil {
		return Location{}, err
	}
	return loc, nil
}

// keepUnderCap flushes the largest buffered row groups until this Writer is back under its cap.
// TODO: also bound the open files. An open file keeps its column writers after a flush, and the cap
// counts none of that memory, so many partitions times many columns can run out of memory. Close
// the least recently written files when open files × columns pass a limit.
func (w *FileWriter) keepUnderCap() error {
	limit := bufferRowGroups * w.spec.Props.RowGroupBytes
	for w.buffered > limit {
		flushed, err := w.flushLargestRowGroup()
		if err != nil {
			return err
		}
		if !flushed {
			break
		}
	}
	return nil
}

// WritePositions buffers position deletes for the partition's delete file. Iceberg requires a
// position-delete file sorted by (file_path, pos), so rows are not written as they come: a buffer
// is sorted and written as one whole file. That happens when the buffer reaches the target size
// (counted in memory; the file is much smaller), when this FileWriter holds more than its buffer
// cap over all partitions (the largest buffer goes first), and on Close.
func (w *FileWriter) WritePositions(ctx context.Context, p Partition, rows []Position) error {
	if w.spec.Kind != PositionDelete {
		return fmt.Errorf("positions can't be written to a %s file", w.spec.Kind)
	}
	if w.err != nil {
		return w.err
	}
	if len(rows) == 0 {
		return nil
	}
	b := w.positions[p.Key]
	if b == nil {
		b = &posBuffer{part: p}
		w.positions[p.Key] = b
	}
	b.rows = append(b.rows, rows...)
	w.buffered += int64(len(rows)) * positionBytes
	if int64(len(b.rows))*positionBytes >= w.spec.TargetSize {
		if err := w.writeSorted(ctx, b); err != nil {
			return err
		}
	}
	for w.buffered > bufferRowGroups*w.spec.Props.RowGroupBytes && len(w.positions) > 0 {
		if err := w.writeSorted(ctx, w.largestPositions()); err != nil {
			return err
		}
	}
	return w.closeAll(ctx)
}

// writeSorted writes one complete position-delete file: the buffer sorted by (Path, Pos), written
// with spec.PositionSchema. The caller closes it (closeAll). The buffer leaves w.positions and
// w.buffered. A failure loses its positions, so it fails the FileWriter.
func (w *FileWriter) writeSorted(ctx context.Context, b *posBuffer) error {
	delete(w.positions, b.part.Key)
	w.buffered -= int64(len(b.rows)) * positionBytes
	rows := b.rows
	b.rows = nil
	if err := checkPositionSchema(w.spec.PositionSchema); err != nil {
		return w.fail(err)
	}
	slices.SortFunc(rows, func(a, b Position) int {
		if c := strings.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		return cmp.Compare(a.Pos, b.Pos)
	})

	f, err := w.newFile(ctx, b.part, w.spec.PositionSchema)
	if err != nil {
		return w.fail(err)
	}
	for start := 0; start < len(rows); start += positionRecordRows {
		rec := positionRecord(w.spec.PositionSchema, rows[start:min(start+positionRecordRows, len(rows))])
		err := f.file.Write(ctx, rec)
		rec.Release()
		if err != nil {
			w.dropFile(ctx, f)
			return w.fail(fmt.Errorf("failed to write %s file %s: %w", w.spec.Kind, f.info.Path, err))
		}
		w.recount(f)
		if err := w.keepUnderCap(); err != nil {
			w.dropFile(ctx, f)
			return err // keepUnderCap failed the FileWriter
		}
	}
	return nil
}

func checkPositionSchema(s *arrow.Schema) error {
	if s == nil || s.NumFields() != 2 ||
		s.Field(0).Type.ID() != arrow.STRING || s.Field(1).Type.ID() != arrow.INT64 {
		return fmt.Errorf("position-delete schema must be (file_path string, pos int64), got %v", s)
	}
	return nil
}

func positionRecord(s *arrow.Schema, rows []Position) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	paths := b.Field(0).(*array.StringBuilder)
	pos := b.Field(1).(*array.Int64Builder)
	var text int
	for _, r := range rows {
		text += len(r.Path)
	}
	paths.Reserve(len(rows))
	paths.ReserveData(text)
	pos.Reserve(len(rows))
	for _, r := range rows {
		paths.Append(r.Path)
		pos.Append(r.Pos)
	}
	return b.NewRecordBatch()
}

// Flush closes and uploads the named open files early, so the TOAST resolver can read rows this
// Writer wrote. Locations already returned and position buffers stay valid.
func (w *FileWriter) Flush(ctx context.Context, paths []string) error {
	if w.err != nil {
		return w.err
	}
	if len(paths) == 0 {
		return nil
	}
	var files []*openFile
	for _, key := range sortedKeys(w.open) {
		if f := w.open[key]; slices.Contains(paths, f.info.Path) {
			files = append(files, f)
		}
	}
	return w.closeFiles(ctx, files...)
}

// Close writes every position buffer left (writeSorted), closes every open file (footers, uploads)
// and returns all files of this unit. On error the files still open stay for Abort.
func (w *FileWriter) Close(ctx context.Context) ([]FileInfo, error) {
	if w.err != nil {
		return nil, w.err
	}
	for _, key := range sortedKeys(w.positions) {
		if err := w.writeSorted(ctx, w.positions[key]); err != nil {
			return nil, err
		}
	}
	if err := w.closeAll(ctx); err != nil {
		return nil, err
	}
	return slices.Clone(w.done), nil
}

// Abort drops open files (their outputs are aborted) and position buffers. It deletes no closed
// file; it returns them and the engine decides: Iceberg keeps them (uploaded), Parquet deletes them
// (still local). It runs after a cancel too.
func (w *FileWriter) Abort(ctx context.Context) []FileInfo {
	ctx = context.WithoutCancel(ctx)
	for _, key := range sortedKeys(w.open) {
		w.open[key].file.Abort(ctx)
	}
	clear(w.open)
	clear(w.positions)
	w.buffered = 0
	return slices.Clone(w.done)
}

// CloseAll closes several FileWriters in order and returns all their files; nil ones are skipped.
// It stops at the first error.
func CloseAll(ctx context.Context, ws ...*FileWriter) ([]FileInfo, error) {
	var files []FileInfo
	for _, w := range ws {
		if w == nil {
			continue
		}
		f, err := w.Close(ctx)
		if err != nil {
			return nil, err
		}
		files = append(files, f...)
	}
	return files, nil
}

// AbortAll aborts several FileWriters; nil ones are skipped.
func AbortAll(ctx context.Context, ws ...*FileWriter) {
	for _, w := range ws {
		if w != nil {
			w.Abort(ctx)
		}
	}
}

// newFile opens the partition's file with schema s: spec.NewOutput, then createFile.
func (w *FileWriter) newFile(ctx context.Context, p Partition, s *arrow.Schema) (*openFile, error) {
	if w.spec.NewOutput == nil {
		return nil, errors.New("file writer spec has no NewOutput")
	}
	path, out, err := w.spec.NewOutput(ctx, p, w.spec.Kind)
	if err != nil {
		return nil, fmt.Errorf("failed to open a %s file for partition %q: %w", w.spec.Kind, p.Key, err)
	}
	pf, err := createFile(out, s, w.spec.Props)
	if err != nil {
		out.Abort(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("failed to start %s file %s: %w", w.spec.Kind, path, err)
	}
	f := &openFile{file: pf, schema: s, info: FileInfo{Path: path, Kind: w.spec.Kind, Partition: p}}
	w.open[p.Key] = f
	return f, nil
}

// closeAll closes every open file.
func (w *FileWriter) closeAll(ctx context.Context) error {
	var files []*openFile
	for _, key := range sortedKeys(w.open) {
		files = append(files, w.open[key])
	}
	return w.closeFiles(ctx, files...)
}

// closeFiles writes the footers and closes the outputs, up to closeAtOnce files at a time, and moves
// the closed files' infos to done in the given order. Files that did not close are aborted.
func (w *FileWriter) closeFiles(ctx context.Context, files ...*openFile) error {
	for _, f := range files {
		w.forget(f)
	}
	err := utils.Concurrent(ctx, files, closeAtOnce, func(ctx context.Context, f *openFile, _ int) (err error) {
		defer func() {
			if r := recover(); r != nil { // the unit fails, not the process
				f.file.Abort(ctx)
				err = fmt.Errorf("panic while closing %s: %v\n%s", f.info.Path, r, debug.Stack())
			}
		}()
		size, err := f.file.Close(ctx) // aborts its output on error
		if err != nil {
			return fmt.Errorf("failed to close %s file %s: %w", w.spec.Kind, f.info.Path, err)
		}
		f.info.Rows, f.info.Bytes, f.info.NaNs = f.file.Rows(), size, f.file.NaNCounts()
		return nil
	})
	for _, f := range files {
		if f.info.Bytes > 0 { // closed, also when another file failed: Parquet's Abort deletes it
			w.done = append(w.done, f.info)
		}
	}
	if err != nil { // the rows of the files that did not close are lost
		return w.fail(err)
	}
	return nil
}

// dropFile aborts a file that failed half way, so no later call finds it open.
func (w *FileWriter) dropFile(ctx context.Context, f *openFile) {
	w.forget(f)
	f.file.Abort(context.WithoutCancel(ctx))
}

// forget takes f out of the open files and its bytes out of the count.
func (w *FileWriter) forget(f *openFile) {
	if w.open[f.info.Partition.Key] == f {
		delete(w.open, f.info.Partition.Key)
	}
	w.buffered -= f.buffered
	f.buffered = 0
}

// recount brings f's share of w.buffered up to date.
func (w *FileWriter) recount(f *openFile) {
	n := f.file.Buffered()
	w.buffered += n - f.buffered
	f.buffered = n
}

// flushLargestRowGroup closes the largest buffered row group; false when none holds bytes.
func (w *FileWriter) flushLargestRowGroup() (bool, error) {
	var largest *openFile
	for _, key := range sortedKeys(w.open) {
		if f := w.open[key]; f.buffered > 0 && (largest == nil || f.buffered > largest.buffered) {
			largest = f
		}
	}
	if largest == nil {
		return false, nil
	}
	if err := largest.file.FlushRowGroup(); err != nil { // the file can't close any more
		return false, w.fail(fmt.Errorf("failed to flush a row group of %s file %s: %w", w.spec.Kind, largest.info.Path, err))
	}
	w.recount(largest)
	return true, nil
}

// largestPositions is the partition buffer holding the most positions.
func (w *FileWriter) largestPositions() *posBuffer {
	var largest *posBuffer
	for _, key := range sortedKeys(w.positions) {
		if b := w.positions[key]; largest == nil || len(b.rows) > len(largest.rows) {
			largest = b
		}
	}
	return largest
}

// fail records the first failure that lost accepted rows and returns err.
func (w *FileWriter) fail(err error) error {
	if w.err == nil {
		w.err = err
	}
	return err
}

// sortedKeys gives map walks a fixed order, so files close and flush the same way on every run.
func sortedKeys[V any](m map[string]V) []string {
	return slices.Sorted(maps.Keys(m))
}

// Slice is the rows of one partition of a record.
type Slice struct {
	Part Partition
	Rec  arrow.RecordBatch // the partition's rows in source order; shares the record's schema
	Rows []int32           // the record row of each slice row; nil when Rec is the whole record
}

// Row is the record row of slice row i.
func (s Slice) Row(i int) int {
	if s.Rows == nil {
		return i
	}
	return int(s.Rows[i])
}

// RowKeys is an engine's partition rule over one record's rows: the only part of a split that
// differs between engines.
type RowKeys interface {
	// Key appends row's partition key to b, or reports that row is in the previous row's
	// partition (same; nothing appended), a cheap check before a key is built. Split calls it
	// for rows 0, 1, 2… in order; row 0 is never the same.
	Key(b []byte, row int) (key []byte, same bool)
	// Partition describes the partition of row, whose key is key: once per partition.
	Partition(row int, key string) (Partition, error)
}

// Split groups rec's rows by partition: partitions in first-seen order, rows in source order.
// One partition → rec itself. Every partition one contiguous run → a zero-copy slice of rec
// each. Otherwise the rows are copied once, ordered by partition, and each partition is a slice
// of that copy. Slices may share buffers: a FileWriter encodes a slice at once and keeps no
// reference to it. The caller releases every slice (ReleaseSlices). No rows → no slice.
func Split(ctx context.Context, rec arrow.RecordBatch, keys RowKeys) ([]Slice, error) {
	n := int(rec.NumRows())
	if n == 0 {
		return nil, nil
	}
	var (
		parts []Partition
		of    []int32 // each row's partition; made when a second partition appears
		index = map[string]int32{}
		key   []byte
		cur   int32
	)
	for row := range n {
		var same bool
		key, same = keys.Key(key[:0], row)
		if !same || len(parts) == 0 {
			g, ok := index[string(key)]
			if !ok {
				k := string(key)
				part, err := keys.Partition(row, k)
				if err != nil {
					return nil, err
				}
				g = int32(len(parts)) //nolint:gosec // fewer partitions than rows, and rows < 2^31
				index[k] = g
				parts = append(parts, part)
				if g == 1 {
					of = make([]int32, n) // the rows so far are all in partition 0
				}
			}
			cur = g
		}
		if of != nil {
			of[row] = cur
		}
	}
	if of == nil {
		rec.Retain()
		return []Slice{{Part: parts[0], Rec: rec}}, nil
	}
	return splitRows(ctx, rec, parts, of)
}

// splitRows makes one slice per partition from each row's partition: slices of rec when every
// partition is one contiguous run, else slices of one copy of rec ordered by partition.
func splitRows(ctx context.Context, rec arrow.RecordBatch, parts []Partition, of []int32) ([]Slice, error) {
	// A counting sort: rows ordered by partition, source order kept within each.
	start := make([]int, len(parts)+1)
	runs := 1
	for i, g := range of {
		start[g+1]++
		if i > 0 && g != of[i-1] {
			runs++
		}
	}
	for g := range parts {
		start[g+1] += start[g]
	}
	order := make([]int32, len(of))
	next := slices.Clone(start[:len(parts)])
	for i, g := range of {
		order[next[g]] = int32(i)
		next[g]++
	}
	src := rec // every partition one run: order is 0, 1, 2…, so rec is already in place
	if runs > len(parts) {
		taken, err := take(ctx, rec, order)
		if err != nil {
			return nil, err
		}
		defer taken.Release() // each slice holds its own reference
		src = taken
	}
	out := make([]Slice, len(parts))
	for g, part := range parts {
		lo, hi := start[g], start[g+1]
		out[g] = Slice{Part: part, Rec: src.NewSlice(int64(lo), int64(hi)), Rows: order[lo:hi]}
	}
	return out, nil
}

// take copies the given rows of rec into a new record, one column at a time. Not compute.Take
// on the record: that copies columns on GOMAXPROCS goroutines, and Writers already run in parallel.
func take(ctx context.Context, rec arrow.RecordBatch, rows []int32) (arrow.RecordBatch, error) {
	// The indices wrap the Go slice: no copy, and the slice stays valid after the array is gone.
	indices := array.NewInt32Data(array.NewData(arrow.PrimitiveTypes.Int32, len(rows),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(rows))}, nil, 0, 0))
	defer indices.Release()
	cols := make([]arrow.Array, rec.NumCols())
	defer func() {
		for _, c := range cols { // the record holds its own references
			if c != nil {
				c.Release()
			}
		}
	}()
	for c := range cols {
		col, err := compute.TakeArray(ctx, rec.Column(c), indices)
		if err != nil {
			return nil, fmt.Errorf("failed to take the rows of column %q: %w", rec.ColumnName(c), err)
		}
		cols[c] = col
	}
	return array.NewRecordBatch(rec.Schema(), cols, int64(len(rows))), nil
}

// ReleaseSlices releases the record of every slice.
func ReleaseSlices(parts []Slice) {
	for _, s := range parts {
		if s.Rec != nil {
			s.Rec.Release()
		}
	}
}

// project fits a slice onto an open file's schema, when that loses nothing. It is the file's
// schema fit, shared by both engines; records need no fit to the table, because convert builds
// them with a schema the table published.
//
//   - A column the file lacks must be all null in the slice: it is dropped.
//   - A column the file holds as a different field (narrower type, other nullability, other field
//     ID) must be all null in the slice and nullable in the file: it is replaced by a null array of
//     the file's type.
//   - Every other column is taken as it is, no value copied.
//
// ok is false when the slice has values the file can't hold, or lacks a column the file has: the
// caller rolls the file. out carries the file's schema pointer; the caller releases it.
func project(rec arrow.RecordBatch, file *arrow.Schema) (out arrow.RecordBatch, ok bool) {
	in := rec.Schema()
	rows := rec.NumRows()
	for i, f := range in.Fields() {
		if !file.HasField(f.Name) && int64(rec.Column(i).NullN()) != rows {
			return nil, false
		}
	}

	cols := make([]arrow.Array, file.NumFields())
	var nulls []arrow.Array // arrays made here: NewRecordBatch retains them, so they're released after
	defer func() {
		for _, a := range nulls {
			a.Release()
		}
	}()
	for j, want := range file.Fields() {
		idx := in.FieldIndices(want.Name)
		if len(idx) != 1 {
			return nil, false
		}
		col := rec.Column(idx[0])
		if in.Field(idx[0]).Equal(want) {
			cols[j] = col
			continue
		}
		if !want.Nullable || int64(col.NullN()) != rows {
			return nil, false
		}
		null := array.MakeArrayOfNull(memory.DefaultAllocator, want.Type, int(rows))
		nulls = append(nulls, null)
		cols[j] = null
	}
	return array.NewRecordBatch(file, cols, rows), true
}
