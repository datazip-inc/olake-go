// Package filewriter writes one engine Writer's Parquet files of one kind, for both engines:
//
//	filewriter.go  one open file per partition, rolled by size or by a schema change, with a cap
//	               on the bytes they buffer; position deletes sorted per file; a record's rows
//	               split by partition (each engine supplies only its partition rule)
//	file.go        one Parquet file, its row groups closed by size
//	schema.go      the file settings (FileProperties) and the Arrow → Parquet schema
//
// Each engine says what to write (file kind, settings, partition rule, where the bytes go); the
// FileWriter splits and writes it, and reports where every row went.
package filewriter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datazip-inc/olake/constants"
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
	Properties FileProperties // codec, level, row-group size, dictionary policy, key-value metadata
	TargetSize int64          // start a new file past this; 0 = the kind's default
	// NewOutput names and opens a new file. Iceberg: Java names the file and Go sends the whole file
	// to Java at close. Parquet: a local file in the unit's temp folder (or in place, in local mode).
	NewOutput func(ctx context.Context, partition Partition, kind Kind) (path string, output Output, err error)
	// PositionSchema: PositionDelete kind only. Iceberg's file_path (string) and pos (int64) with
	// their reserved field IDs.
	PositionSchema *arrow.Schema
	// Partitioner is the engine's partition rule. Write needs it.
	Partitioner Partitioner
	// Project turns one partition's rows into what its file stores (Parquet's raw layout drops the
	// columns only the path reads); nil: they are stored as they are. Write releases its result.
	Project func(record arrow.RecordBatch) (arrow.RecordBatch, error)
}

// Partitioner groups a record's rows by partition: partitions in first-seen order, rows in source
// order (Split with the engine's RowKeys). The caller releases every slice (ReleaseSlices).
type Partitioner interface {
	Split(ctx context.Context, record arrow.RecordBatch) ([]Slice, error)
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

// Written is where one partition's rows of a record went: row i of them sits at FirstRow + i.
type Written struct {
	Location
	Partition  Partition
	RowCount   int64
	recordRows []int32 // the record row of each; nil when they are the whole record
}

// RecordRow is the record row of the partition's row partitionRow.
func (w Written) RecordRow(partitionRow int) int {
	if w.recordRows == nil {
		return partitionRow
	}
	return int(w.recordRows[partitionRow])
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
	Row  int64  // the row in it
}

// bufferRowGroups bounds the bytes a Writer buffers: row groups across its open files ≤ 4 × the
// row-group size. Open files have no limit: one per partition. A cap would roll files of a backfill
// spread over many partitions again and again: thousands of tiny files.
const bufferRowGroups = 4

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
	open      map[string]*openFile       // partition key → its open file
	positions map[string]*positionBuffer // PositionDelete kind: partition key → rows not written yet
	done      []FileInfo                 // closed files, returned by Close and Abort
	buffered  int64                      // bytes held (row groups, positions): kept under the cap
	// err is the first failure that lost rows already accepted (a file that failed to close, a
	// position buffer that failed to write). Every later call but Abort returns it, so a unit
	// can't commit without those rows.
	err error
}

type openFile struct {
	parquet  *parquetFile
	schema   *arrow.Schema // the schema this file was opened with
	info     FileInfo
	buffered int64 // parquet.Buffered() as last counted into FileWriter.buffered
}

// posBuffer holds one partition's position deletes until they become a file.
type positionBuffer struct {
	partition Partition
	rows      []Position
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
	if spec.Properties.RowGroupBytes <= 0 {
		spec.Properties.RowGroupBytes = defaultRowGroupBytes
	}
	return &FileWriter{spec: spec, open: map[string]*openFile{}, positions: map[string]*positionBuffer{}}
}

// Write splits record's rows by partition (Spec.Partitioner), fits each partition's rows to what its
// file stores (Spec.Project) and appends them to that partition's open file. It reports where every
// partition's rows went, partitions in first-seen order. The caller keeps ownership of record.
func (w *FileWriter) Write(ctx context.Context, record arrow.RecordBatch) ([]Written, error) {
	if w.spec.Partitioner == nil {
		return nil, errors.New("file writer spec has no Partitioner")
	}
	parts, err := w.spec.Partitioner.Split(ctx, record)
	if err != nil {
		return nil, err
	}
	defer ReleaseSlices(parts)
	written := make([]Written, 0, len(parts))
	for _, part := range parts {
		location, err := w.writePartition(ctx, part)
		if err != nil {
			return nil, err
		}
		written = append(written, Written{Location: location, Partition: part.Partition,
			RowCount: part.Record.NumRows(), recordRows: part.Rows})
	}
	return written, nil
}

// writePartition writes one partition's rows, fitted by Spec.Project.
func (w *FileWriter) writePartition(ctx context.Context, part Slice) (Location, error) {
	if w.spec.Project == nil {
		return w.WriteTo(ctx, part.Partition, part.Record)
	}
	projected, err := w.spec.Project(part.Record)
	if err != nil {
		return Location{}, err
	}
	defer projected.Release()
	return w.WriteTo(ctx, part.Partition, projected)
}

// WriteTo appends record to the partition's open file and reports where its first row went: for rows
// whose partition the engine already knows, such as equality deletes. A slice always lands in one
// file: files roll between writes, never inside one. An empty record writes nothing. The caller
// keeps ownership of record.
func (w *FileWriter) WriteTo(ctx context.Context, partition Partition, record arrow.RecordBatch) (Location, error) {
	if w.spec.Kind == PositionDelete {
		return Location{}, errors.New("position deletes are written with WritePositions, sorted per file")
	}
	if w.err != nil {
		return Location{}, w.err
	}
	if record.NumRows() == 0 {
		return Location{}, nil
	}
	partitionFile := w.open[partition.Key]

	// 1. Schema rule, per open file. Same pointer → write. If the only differences are
	//    columns the file lacks or holds narrower, and they are all null in this slice → project
	//    the slice onto the file's schema (no value copied). Anything else → roll the file.
	if partitionFile != nil && record.Schema() != partitionFile.schema {
		if projected, ok := fitToFileSchema(record, partitionFile.schema); ok {
			defer projected.Release()
			record = projected
		} else {
			if err := w.closeFile(ctx, partitionFile); err != nil {
				return Location{}, err
			}
			partitionFile = nil
		}
	}

	// 2. Open a file: one per partition, no limit.
	if partitionFile == nil {
		var err error
		if partitionFile, err = w.newFile(ctx, partition, record.Schema()); err != nil {
			return Location{}, err
		}
	}

	// 3. Write. A failed write leaves the file unusable: it is dropped, with its rows.
	location := Location{Path: partitionFile.info.Path, FirstRow: partitionFile.parquet.Rows()}
	if err := partitionFile.parquet.Write(ctx, record); err != nil {
		w.dropFile(ctx, partitionFile)
		return Location{}, w.fail(fmt.Errorf("failed to write %s file %s: %w", w.spec.Kind, partitionFile.info.Path, err))
	}
	w.recount(partitionFile)

	// 4. Roll at the target size; keep the buffers under this Writer's cap.
	if partitionFile.parquet.Size() >= w.spec.TargetSize {
		if err := w.closeFile(ctx, partitionFile); err != nil {
			return Location{}, err
		}
	}
	if err := w.keepUnderCap(); err != nil {
		return Location{}, err
	}
	return location, nil
}

// keepUnderCap flushes the largest buffered row groups until this Writer is back under its cap.
// TODO: also bound the open files. An open file keeps its column writers after a flush, and the cap
// counts none of that memory, so many partitions times many columns can run out of memory. Close
// the least recently written files when open files × columns pass a limit.
func (w *FileWriter) keepUnderCap() error {
	limit := bufferRowGroups * w.spec.Properties.RowGroupBytes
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
func (w *FileWriter) WritePositions(ctx context.Context, partition Partition, rows []Position) error {
	if w.spec.Kind != PositionDelete {
		return fmt.Errorf("positions can't be written to a %s file", w.spec.Kind)
	}
	if w.err != nil {
		return w.err
	}
	if len(rows) == 0 {
		return nil
	}
	buffer := w.positions[partition.Key]
	if buffer == nil {
		buffer = &positionBuffer{partition: partition}
		w.positions[partition.Key] = buffer
	}
	buffer.rows = append(buffer.rows, rows...)
	w.buffered += int64(len(rows)) * positionBytes
	if int64(len(buffer.rows))*positionBytes >= w.spec.TargetSize {
		if err := w.writeSorted(ctx, buffer); err != nil {
			return err
		}
	}
	for w.buffered > bufferRowGroups*w.spec.Properties.RowGroupBytes && len(w.positions) > 0 {
		if err := w.writeSorted(ctx, w.largestPositions()); err != nil {
			return err
		}
	}
	return nil
}

// writeSorted writes one complete position-delete file: the buffer sorted by (Path, Row), written
// with spec.PositionSchema, and the file closed at once. The buffer leaves w.positions and
// w.buffered. A failure loses its positions, so it fails the FileWriter.
func (w *FileWriter) writeSorted(ctx context.Context, buffer *positionBuffer) error {
	delete(w.positions, buffer.partition.Key)
	w.buffered -= int64(len(buffer.rows)) * positionBytes
	rows := buffer.rows
	buffer.rows = nil
	if err := checkPositionSchema(w.spec.PositionSchema); err != nil {
		return w.fail(err)
	}
	slices.SortFunc(rows, func(left, right Position) int {
		if order := strings.Compare(left.Path, right.Path); order != 0 {
			return order
		}
		return cmp.Compare(left.Row, right.Row)
	})

	partitionFile, err := w.newFile(ctx, buffer.partition, w.spec.PositionSchema)
	if err != nil {
		return w.fail(err)
	}
	for start := 0; start < len(rows); start += positionRecordRows {
		record := positionRecord(w.spec.PositionSchema, rows[start:min(start+positionRecordRows, len(rows))])
		err := partitionFile.parquet.Write(ctx, record)
		record.Release()
		if err != nil {
			w.dropFile(ctx, partitionFile)
			return w.fail(fmt.Errorf("failed to write %s file %s: %w", w.spec.Kind, partitionFile.info.Path, err))
		}
		w.recount(partitionFile)
		if err := w.keepUnderCap(); err != nil {
			w.dropFile(ctx, partitionFile)
			return err // keepUnderCap failed the FileWriter
		}
	}
	return w.closeFile(ctx, partitionFile)
}

func checkPositionSchema(schema *arrow.Schema) error {
	if schema == nil || schema.NumFields() != 2 ||
		schema.Field(0).Type.ID() != arrow.STRING || schema.Field(1).Type.ID() != arrow.INT64 {
		return fmt.Errorf("position-delete schema must be (file_path string, pos int64), got %v", schema)
	}
	return nil
}

func positionRecord(schema *arrow.Schema, rows []Position) arrow.RecordBatch {
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	paths := builder.Field(0).(*array.StringBuilder)
	positions := builder.Field(1).(*array.Int64Builder)
	var pathBytes int
	for _, row := range rows {
		pathBytes += len(row.Path)
	}
	paths.Reserve(len(rows))
	paths.ReserveData(pathBytes)
	positions.Reserve(len(rows))
	for _, row := range rows {
		paths.Append(row.Path)
		positions.Append(row.Row)
	}
	return builder.NewRecordBatch()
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
	for _, key := range sortedKeys(w.open) {
		if partitionFile := w.open[key]; slices.Contains(paths, partitionFile.info.Path) {
			if err := w.closeFile(ctx, partitionFile); err != nil {
				return err
			}
		}
	}
	return nil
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
	for _, key := range sortedKeys(w.open) {
		if err := w.closeFile(ctx, w.open[key]); err != nil {
			return nil, err
		}
	}
	return slices.Clone(w.done), nil
}

// Abort drops open files (their outputs are aborted) and position buffers. It deletes no closed
// file; it returns them and the engine decides: Iceberg keeps them (uploaded), Parquet deletes them
// (still local). It runs after a cancel too.
func (w *FileWriter) Abort(ctx context.Context) []FileInfo {
	ctx = context.WithoutCancel(ctx)
	for _, key := range sortedKeys(w.open) {
		w.open[key].parquet.Abort(ctx)
	}
	clear(w.open)
	clear(w.positions)
	w.buffered = 0
	return slices.Clone(w.done)
}

// CloseAll closes several FileWriters in order and returns all their files; nil ones are skipped.
// It stops at the first error.
func CloseAll(ctx context.Context, writers ...*FileWriter) ([]FileInfo, error) {
	var files []FileInfo
	for _, writer := range writers {
		if writer == nil {
			continue
		}
		writerFiles, err := writer.Close(ctx)
		if err != nil {
			return nil, err
		}
		files = append(files, writerFiles...)
	}
	return files, nil
}

// AbortAll aborts several FileWriters; nil ones are skipped.
func AbortAll(ctx context.Context, writers ...*FileWriter) {
	for _, writer := range writers {
		if writer != nil {
			writer.Abort(ctx)
		}
	}
}

// newFile opens the partition's file with schema: spec.NewOutput, then createFile.
func (w *FileWriter) newFile(ctx context.Context, partition Partition, schema *arrow.Schema) (*openFile, error) {
	if w.spec.NewOutput == nil {
		return nil, errors.New("file writer spec has no NewOutput")
	}
	path, output, err := w.spec.NewOutput(ctx, partition, w.spec.Kind)
	if err != nil {
		return nil, fmt.Errorf("failed to open a %s file for partition %q: %w", w.spec.Kind, partition.Key, err)
	}
	parquet, err := createFile(output, schema, w.spec.Properties)
	if err != nil {
		output.Abort(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("failed to start %s file %s: %w", w.spec.Kind, path, err)
	}
	partitionFile := &openFile{parquet: parquet, schema: schema, info: FileInfo{Path: path, Kind: w.spec.Kind, Partition: partition}}
	w.open[partition.Key] = partitionFile
	return partitionFile, nil
}

// closeFile writes the footer, closes the output and moves the file's info to done. A file with no
// rows is dropped instead: an empty file is neither uploaded nor listed.
func (w *FileWriter) closeFile(ctx context.Context, partitionFile *openFile) error {
	w.forget(partitionFile)
	rows := partitionFile.parquet.Rows()
	if rows == 0 {
		partitionFile.parquet.Abort(context.WithoutCancel(ctx))
		return nil
	}
	fileBytes, err := partitionFile.parquet.Close(ctx)
	if err != nil { // the file's rows are lost
		return w.fail(fmt.Errorf("failed to close %s file %s: %w", w.spec.Kind, partitionFile.info.Path, err))
	}
	partitionFile.info.Rows, partitionFile.info.Bytes, partitionFile.info.NaNs = rows, fileBytes, partitionFile.parquet.NaNCounts()
	w.done = append(w.done, partitionFile.info)
	return nil
}

// dropFile aborts a file that failed half way, so no later call finds it open.
func (w *FileWriter) dropFile(ctx context.Context, partitionFile *openFile) {
	w.forget(partitionFile)
	partitionFile.parquet.Abort(context.WithoutCancel(ctx))
}

// forget takes partitionFile out of the open files and its bytes out of the count.
func (w *FileWriter) forget(partitionFile *openFile) {
	if w.open[partitionFile.info.Partition.Key] == partitionFile {
		delete(w.open, partitionFile.info.Partition.Key)
	}
	w.buffered -= partitionFile.buffered
	partitionFile.buffered = 0
}

// recount brings partitionFile's share of w.buffered up to date.
func (w *FileWriter) recount(partitionFile *openFile) {
	buffered := partitionFile.parquet.Buffered()
	w.buffered += buffered - partitionFile.buffered
	partitionFile.buffered = buffered
}

// flushLargestRowGroup closes the largest buffered row group; false when none holds bytes.
func (w *FileWriter) flushLargestRowGroup() (bool, error) {
	var largest *openFile
	for _, key := range sortedKeys(w.open) {
		if partitionFile := w.open[key]; partitionFile.buffered > 0 && (largest == nil || partitionFile.buffered > largest.buffered) {
			largest = partitionFile
		}
	}
	if largest == nil {
		return false, nil
	}
	if err := largest.parquet.FlushRowGroup(); err != nil { // the file can't close any more
		return false, w.fail(fmt.Errorf("failed to flush a row group of %s file %s: %w", w.spec.Kind, largest.info.Path, err))
	}
	w.recount(largest)
	return true, nil
}

// largestPositions is the partition buffer holding the most positions.
func (w *FileWriter) largestPositions() *positionBuffer {
	var largest *positionBuffer
	for _, key := range sortedKeys(w.positions) {
		if buffer := w.positions[key]; largest == nil || len(buffer.rows) > len(largest.rows) {
			largest = buffer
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
func sortedKeys[V any](values map[string]V) []string {
	return slices.Sorted(maps.Keys(values))
}

// Slice is the rows of one partition of a record.
type Slice struct {
	Partition Partition
	Record    arrow.RecordBatch // the partition's rows in source order; shares the record's schema
	Rows      []int32           // the record row of each slice row; nil when Record is the whole record
}

// RowKeys is an engine's partition rule over one record's rows: the only part of a split that
// differs between engines.
type RowKeys interface {
	// Key appends row's partition key to buffer, or reports that row is in the previous row's
	// partition (same; nothing appended), a cheap check before a key is built. Split calls it
	// for rows 0, 1, 2… in order; row 0 is never the same.
	Key(buffer []byte, row int) (key []byte, same bool)
	// Partition describes the partition of row, whose key is key: once per partition.
	Partition(row int, key string) (Partition, error)
}

// Split groups record's rows by partition: partitions in first-seen order, rows in source order.
// One partition → record itself. Every partition one contiguous run → a zero-copy slice of record
// each. Otherwise the rows are copied once, ordered by partition, and each partition is a slice
// of that copy. Slices may share buffers: a FileWriter encodes a slice at once and keeps no
// reference to it. The caller releases every slice (ReleaseSlices). No rows → no slice.
func Split(ctx context.Context, record arrow.RecordBatch, keys RowKeys) ([]Slice, error) {
	rowCount := int(record.NumRows())
	if rowCount == 0 {
		return nil, nil
	}
	var (
		partitions  []Partition
		partitionOf []int32 // each row's partition; made when a second partition appears
		indexOf     = map[string]int32{}
		key         []byte
		current     int32
	)
	for row := range rowCount {
		var same bool
		key, same = keys.Key(key[:0], row)
		if !same || len(partitions) == 0 {
			partitionIndex, ok := indexOf[string(key)]
			if !ok {
				newKey := string(key)
				partition, err := keys.Partition(row, newKey)
				if err != nil {
					return nil, err
				}
				partitionIndex = int32(len(partitions)) //nolint:gosec // fewer partitions than rows, and rows < 2^31
				indexOf[newKey] = partitionIndex
				partitions = append(partitions, partition)
				if partitionIndex == 1 {
					partitionOf = make([]int32, rowCount) // the rows so far are all in partition 0
				}
			}
			current = partitionIndex
		}
		if partitionOf != nil {
			partitionOf[row] = current
		}
	}
	if partitionOf == nil {
		record.Retain()
		return []Slice{{Partition: partitions[0], Record: record}}, nil
	}
	return splitRows(ctx, record, partitions, partitionOf)
}

// splitRows makes one slice per partition from each row's partition: slices of record when every
// partition is one contiguous run, else slices of one copy of record ordered by partition.
func splitRows(ctx context.Context, record arrow.RecordBatch, partitions []Partition, partitionOf []int32) ([]Slice, error) {
	// A counting sort: rows ordered by partition, source order kept within each.
	starts := make([]int, len(partitions)+1)
	runs := 1
	for row, partitionIndex := range partitionOf {
		starts[partitionIndex+1]++
		if row > 0 && partitionIndex != partitionOf[row-1] {
			runs++
		}
	}
	for partitionIndex := range partitions {
		starts[partitionIndex+1] += starts[partitionIndex]
	}
	order := make([]int32, len(partitionOf))
	next := slices.Clone(starts[:len(partitions)])
	for row, partitionIndex := range partitionOf {
		order[next[partitionIndex]] = int32(row)
		next[partitionIndex]++
	}
	source := record // every partition one run: order is 0, 1, 2…, so record is already in place
	if runs > len(partitions) {
		taken, err := take(ctx, record, order)
		if err != nil {
			return nil, err
		}
		defer taken.Release() // each slice holds its own reference
		source = taken
	}
	parts := make([]Slice, len(partitions))
	for partitionIndex, partition := range partitions {
		first, end := starts[partitionIndex], starts[partitionIndex+1]
		parts[partitionIndex] = Slice{Partition: partition, Record: source.NewSlice(int64(first), int64(end)), Rows: order[first:end]}
	}
	return parts, nil
}

// take copies the given rows of record into a new record, one column at a time. Not compute.Take
// on the record: that copies columns on GOMAXPROCS goroutines, and Writers already run in parallel.
func take(ctx context.Context, record arrow.RecordBatch, rows []int32) (arrow.RecordBatch, error) {
	// The indices wrap the Go slice: no copy, and the slice stays valid after the array is gone.
	indices := array.NewInt32Data(array.NewData(arrow.PrimitiveTypes.Int32, len(rows),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(rows))}, nil, 0, 0))
	defer indices.Release()
	columns := make([]arrow.Array, record.NumCols())
	defer func() {
		for _, column := range columns { // the record holds its own references
			if column != nil {
				column.Release()
			}
		}
	}()
	for columnIndex := range columns {
		column, err := compute.TakeArray(ctx, record.Column(columnIndex), indices)
		if err != nil {
			return nil, fmt.Errorf("failed to take the rows of column %q: %w", record.ColumnName(columnIndex), err)
		}
		columns[columnIndex] = column
	}
	return array.NewRecordBatch(record.Schema(), columns, int64(len(rows))), nil
}

// ReleaseSlices releases the record of every slice.
func ReleaseSlices(parts []Slice) {
	for _, part := range parts {
		if part.Record != nil {
			part.Record.Release()
		}
	}
}

// fitToFileSchema fits a slice onto an open file's schema, when that loses nothing. It is the file's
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
// caller rolls the file. fitted carries the file's schema pointer; the caller releases it.
func fitToFileSchema(record arrow.RecordBatch, fileSchema *arrow.Schema) (fitted arrow.RecordBatch, ok bool) {
	recordSchema := record.Schema()
	rowCount := record.NumRows()
	for columnIndex, recordField := range recordSchema.Fields() {
		if !fileSchema.HasField(recordField.Name) && int64(record.Column(columnIndex).NullN()) != rowCount {
			return nil, false
		}
	}

	columns := make([]arrow.Array, fileSchema.NumFields())
	var nullColumns []arrow.Array // arrays made here: NewRecordBatch retains them, so they're released after
	defer func() {
		for _, nullColumn := range nullColumns {
			nullColumn.Release()
		}
	}()
	for fileIndex, fileField := range fileSchema.Fields() {
		found := recordSchema.FieldIndices(fileField.Name)
		if len(found) != 1 {
			return nil, false
		}
		column := record.Column(found[0])
		if recordSchema.Field(found[0]).Equal(fileField) {
			columns[fileIndex] = column
			continue
		}
		if !fileField.Nullable || int64(column.NullN()) != rowCount {
			return nil, false
		}
		nullColumn := array.MakeArrayOfNull(memory.DefaultAllocator, fileField.Type, int(rowCount))
		nullColumns = append(nullColumns, nullColumn)
		columns[fileIndex] = nullColumn
	}
	return array.NewRecordBatch(fileSchema, columns, rowCount), true
}
