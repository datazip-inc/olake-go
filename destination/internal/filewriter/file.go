package filewriter

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/utils/logger"
)

// Output is where a file's bytes go: Iceberg's upload through Java, or the Parquet destination's
// LocalFile. Close finishes the file after its footer is written, and is told what the footer says.
// Abort drops the file, also after a Close that failed.
type Output interface {
	io.Writer
	Close(ctx context.Context, footer *metadata.FileMetaData) error
	Abort(ctx context.Context)
}

// parquetFile is one open Parquet file: the engine's Parquet schema, columns written one at a time
// through pqarrow, row groups closed by size. The FileWriter owns it and drops it after any error.
type parquetFile struct {
	out      Output
	w        *file.Writer
	rg       file.BufferedRowGroupWriter // the open row group; nil between row groups
	schema   *arrow.Schema
	props    Props
	ctx      context.Context // pqarrow's write context
	nsCtx    context.Context // for nanosecond timestamps: written as they are; nil when the file has none
	def      []int16         // definition levels, reused across columns
	rows     int64
	nans     []int64 // NaN values per column; stays 0 for a column that is not a float
	buffered int64   // bytes the open row group holds
}

// writerOnly hides the Output's Close from arrow-go's writer, which closes an io.Closer sink itself.
type writerOnly struct{ io.Writer }

// createFile starts a file on out: the Parquet schema for s, the engine's properties and the
// magic bytes. On error the caller still owns out.
func createFile(out Output, s *arrow.Schema, props Props) (*parquetFile, error) {
	props = props.withDefaults()
	sc, err := ParquetSchema(s, props.IntAnnotation)
	if err != nil {
		return nil, fmt.Errorf("failed to build the parquet schema: %w", err)
	}
	opts := append(slices.Clone(props.Base), // later options win over the engine's base
		parquet.WithCompression(props.Codec),
		parquet.WithCompressionLevel(props.Level),
		parquet.WithDataPageSize(props.PageSize),
		parquet.WithMaxRowGroupLength(math.MaxInt64), // row groups close by bytes, in Write
	)
	for _, col := range props.NoDictionary {
		opts = append(opts, parquet.WithDictionaryFor(col, false))
	}
	if props.DictionaryFallback {
		for i := range sc.NumColumns() {
			opts = append(opts, parquet.WithDictionaryCostFallbackFor(sc.Column(i).Path(), true))
		}
	}
	if props.NoFloatStats {
		for i, field := range s.Fields() {
			if arrow.IsFloating(field.Type.ID()) {
				opts = append(opts, parquet.WithStatsFor(sc.Column(i).Path(), false))
			}
		}
	}
	kv, err := keyValue(props, s)
	if err != nil {
		return nil, err
	}
	w, err := file.NewParquetWriterWithError(writerOnly{out}, sc.Root(),
		file.WithWriterProps(parquet.NewWriterProperties(opts...)), file.WithWriteMetadata(kv))
	if err != nil {
		return nil, fmt.Errorf("failed to start the parquet file: %w", err)
	}
	// Background: the context only carries pqarrow's settings. Write checks cancellation.
	f := &parquetFile{out: out, w: w, schema: s, props: props, nans: make([]int64, s.NumFields()),
		ctx: pqarrow.NewArrowWriteContext(context.Background(), nil)}
	if slices.ContainsFunc(s.Fields(), func(field arrow.Field) bool { return isNanos(field.Type) }) {
		// pqarrow turns nanoseconds into microseconds in a V1_0 file (Iceberg's) unless told the
		// unit; the column is annotated NANOS, so its values must stay nanoseconds.
		ns := pqarrow.NewArrowWriterProperties(pqarrow.WithCoerceTimestamps(arrow.Nanosecond))
		f.nsCtx = pqarrow.NewArrowWriteContext(context.Background(), &ns)
	}
	return f, nil
}

// isNanos reports whether t is a nanosecond timestamp (Iceberg timestamp_ns, timestamptz_ns).
func isNanos(t arrow.DataType) bool {
	ts, ok := t.(*arrow.TimestampType)
	return ok && ts.Unit == arrow.Nanosecond
}

// keyValue is the footer's key-value metadata in key order: Props.KeyValue, then KeyValueFor(s).
func keyValue(props Props, s *arrow.Schema) (metadata.KeyValueMetadata, error) {
	pairs := maps.Clone(props.KeyValue)
	if props.KeyValueFor != nil {
		more, err := props.KeyValueFor(s)
		if err != nil {
			return nil, fmt.Errorf("failed to build the key-value metadata: %w", err)
		}
		if pairs == nil {
			pairs = make(map[string]string, len(more))
		}
		maps.Copy(pairs, more)
	}
	kv := make(metadata.KeyValueMetadata, 0, len(pairs))
	for _, k := range slices.Sorted(maps.Keys(pairs)) {
		if err := kv.Append(k, pairs[k]); err != nil {
			return nil, fmt.Errorf("failed to add key-value metadata %q: %w", k, err)
		}
	}
	return kv, nil
}

// Write appends rec to the open row group, one column at a time, and closes the row group once it
// holds Props.RowGroupBytes. rec must carry the file's schema.
func (f *parquetFile) Write(ctx context.Context, rec arrow.RecordBatch) error {
	if rec.Schema() != f.schema && !rec.Schema().Equal(f.schema) {
		return fmt.Errorf("record schema %s does not match the file schema %s", rec.Schema(), f.schema)
	}
	if rec.NumRows() == 0 {
		return nil
	}
	// A required Parquet column writes no definition levels: its null slots would be stored as values.
	for i, field := range f.schema.Fields() {
		if n := rec.Column(i).NullN(); !field.Nullable && n > 0 {
			return destination.WriteFailure(fmt.Errorf("column %s is required but holds %d nulls", field.Name, n))
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.rg == nil {
		rg, err := f.w.AppendBufferedRowGroupChecked()
		if err != nil {
			return fmt.Errorf("failed to start a row group: %w", err)
		}
		f.rg = rg
	}
	// TODO: each file encodes its columns one at a time. Before encoding them in parallel, measure
	// CPU and memory: Writers already run in parallel.
	for i, field := range f.schema.Fields() { // ParquetSchema keeps the Arrow column order
		cw, err := f.rg.Column(i)
		if err != nil {
			return err
		}
		var def []int16
		if field.Nullable {
			f.def = defLevels(f.def, rec.Column(i)) // 1 = value, 0 = null
			def = f.def
		}
		wctx := f.ctx
		if isNanos(field.Type) {
			wctx = f.nsCtx
		}
		if err := pqarrow.WriteArrowToColumn(wctx, cw, rec.Column(i), def, nil, field.Nullable); err != nil {
			return destination.WriteFailure(fmt.Errorf("failed to write column %s: %w", field.Name, err))
		}
		f.nans[i] += countNaNs(rec.Column(i))
	}
	f.rows += rec.NumRows()
	f.buffered = f.measure()
	if f.buffered >= f.props.RowGroupBytes {
		return f.FlushRowGroup()
	}
	return nil
}

// FlushRowGroup closes the open row group, so its bytes leave memory; the file stays open. Write
// calls it at Props.RowGroupBytes, the FileWriter to keep a Writer under its buffer cap.
func (f *parquetFile) FlushRowGroup() error {
	if f.rg == nil {
		return nil
	}
	rg := f.rg
	f.rg, f.buffered = nil, 0
	if err := rg.Close(); err != nil {
		return fmt.Errorf("failed to close a row group: %w", err)
	}
	return nil
}

// measure counts the bytes the open row group holds: its pages (compressed, kept in memory until
// the row group closes), each column's unflushed values and each dictionary.
func (f *parquetFile) measure() int64 {
	if f.rg == nil {
		return 0
	}
	total := f.rg.TotalCompressedBytes()
	for j := range f.rg.NumColumns() {
		if cw, err := f.rg.Column(j); err == nil {
			total += pendingBytes(cw)
		}
	}
	return total
}

// dictSizer is the dictionary encoder's size, which the encoder interface doesn't declare.
type dictSizer interface{ DictEncodedSize() int }

func pendingBytes(cw file.ColumnChunkWriter) int64 {
	enc := cw.CurrentEncoder()
	if enc == nil {
		return 0
	}
	n := enc.EstimatedDataEncodedSize()
	if d, ok := enc.(dictSizer); ok {
		n += int64(d.DictEncodedSize())
	}
	return n
}

// Buffered is the bytes the open row group holds, for the FileWriter's cap.
func (f *parquetFile) Buffered() int64 { return f.buffered }

// Size is the bytes written to the output plus Buffered: the file's size if it closed now.
func (f *parquetFile) Size() int64 { return f.w.TotalBytesWritten() + f.buffered }

// Rows is the number of rows written.
func (f *parquetFile) Rows() int64 { return f.rows }

// NaNCounts is the number of NaN values in each float column, by Iceberg field ID, zeros included;
// nil when the schema has no field IDs. The footer has no NaN count and its min/max leave NaN out,
// so the table's metadata needs these to know that the min/max don't cover every row.
func (f *parquetFile) NaNCounts() map[int32]int64 {
	var counts map[int32]int64
	for i, field := range f.schema.Fields() {
		if t := field.Type.ID(); t != arrow.FLOAT32 && t != arrow.FLOAT64 {
			continue
		}
		id, err := fieldID(field) // createFile already refused a bad ID
		if err != nil || id < 0 {
			continue
		}
		if counts == nil {
			counts = map[int32]int64{}
		}
		counts[id] = f.nans[i]
	}
	return counts
}

// Close closes the open row group, writes the footer and closes the output. It returns the file's
// size. On error, or when ctx is done, the output is aborted.
func (f *parquetFile) Close(ctx context.Context) (int64, error) {
	err := ctx.Err()
	if err == nil {
		err = f.FlushRowGroup()
	}
	if err == nil {
		err = f.w.Close() // the footer
	}
	var footer *metadata.FileMetaData
	if err == nil {
		footer, err = f.w.FileMetadata()
	}
	if err == nil {
		err = f.out.Close(ctx, footer)
	}
	if err != nil {
		f.out.Abort(ctx)
		return 0, fmt.Errorf("failed to close the parquet file: %w", err)
	}
	return f.w.TotalBytesWritten(), nil
}

// Abort drops the file: its output is aborted.
func (f *parquetFile) Abort(ctx context.Context) {
	f.rg, f.buffered = nil, 0
	f.out.Abort(ctx)
}

// countNaNs counts the NaN values of a float column, 0 for any other type. The slot of a null can
// hold any bits, so nulls are skipped.
func countNaNs(arr arrow.Array) int64 {
	var n int64
	switch a := arr.(type) {
	case *array.Float32:
		for i, v := range a.Float32Values() {
			if math.IsNaN(float64(v)) && a.IsValid(i) {
				n++
			}
		}
	case *array.Float64:
		for i, v := range a.Float64Values() {
			if math.IsNaN(v) && a.IsValid(i) {
				n++
			}
		}
	}
	return n
}

// defLevels fills dst with the definition levels of a flat optional column: 1 for a value, 0 for
// a null. dst's backing array is reused.
func defLevels(dst []int16, arr arrow.Array) []int16 {
	n := arr.Len()
	dst = slices.Grow(dst[:0], n)[:n]
	switch arr.NullN() {
	case 0:
		for i := range dst {
			dst[i] = 1
		}
	case n:
		clear(dst)
	default:
		for i := range dst {
			if arr.IsValid(i) {
				dst[i] = 1
			} else {
				dst[i] = 0
			}
		}
	}
	return dst
}

// localBufferBytes batches the file writer's many small writes (page headers, pages) into fewer
// system calls. Small, because every open file holds one: 2000 open partition folders at 1 MiB
// each was 2 GB of buffers. Pages are already whole, so a bigger buffer saves few calls.
const localBufferBytes = 64 << 10

// LocalFile is an Output on local disk: the Parquet destination's files, which wait in the unit's
// temp folder (or are written in place, in local mode) until the commit step.
type LocalFile struct {
	path    string
	file    *os.File
	buf     *bufio.Writer
	closed  bool // the file handle is closed
	settled bool // Close succeeded or Abort ran: Abort has nothing left to do
}

// CreateLocalFile creates path and its missing parent folders, with the same permissions as
// os.Create.
func CreateLocalFile(path string) (*LocalFile, error) {
	if err := os.MkdirAll(filepath.Dir(path), os.ModePerm); err != nil {
		return nil, fmt.Errorf("failed to create directories[%s]: %w", filepath.Dir(path), err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("failed to create parquet file[%s]: %w", path, err)
	}
	return &LocalFile{path: path, file: f, buf: bufio.NewWriterSize(f, localBufferBytes)}, nil
}

// Path is the file's local path.
func (l *LocalFile) Path() string { return l.path }

func (l *LocalFile) Write(p []byte) (int, error) {
	if l.closed {
		return 0, os.ErrClosed
	}
	return l.buf.Write(p)
}

// Close flushes and closes the file; it stays on disk.
func (l *LocalFile) Close(context.Context, *metadata.FileMetaData) error {
	if l.closed {
		return os.ErrClosed
	}
	l.closed = true
	err := errors.Join(l.buf.Flush(), l.file.Close())
	if err != nil {
		return fmt.Errorf("failed to close parquet file[%s]: %w", l.path, err)
	}
	l.settled = true
	return nil
}

// Abort closes and removes the file, unless Close succeeded.
func (l *LocalFile) Abort(context.Context) {
	if l.settled {
		return
	}
	l.settled = true
	if !l.closed {
		l.closed = true
		_ = l.file.Close() // the file is removed next; a close error changes nothing
	}
	if err := os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Warnf("failed to delete parquet file[%s]: %s", l.path, err)
	}
}
