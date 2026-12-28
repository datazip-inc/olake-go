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

// Output is where a file's bytes go: Iceberg's in-memory file, sent to Java at close, or the
// Parquet destination's LocalFile. Close finishes the file after the footer. Abort drops it, also
// after a Close that failed.
type Output interface {
	io.Writer
	Close(ctx context.Context) error
	Abort(ctx context.Context)
}

// parquetFile is one open Parquet file: the engine's Parquet schema, columns written one at a time
// through pqarrow, row groups closed by size. The FileWriter owns it and drops it after any error.
type parquetFile struct {
	output           Output
	writer           *file.Writer
	rowGroup         file.BufferedRowGroupWriter // the open row group; nil between row groups
	schema           *arrow.Schema
	properties       FileProperties
	ctx              context.Context // pqarrow's write context
	nanosecondCtx    context.Context // for nanosecond timestamps: written as they are; nil when the file has none
	definitionLevels []int16         // definition levels, reused across columns
	rows             int64
	nanCounts        []int64 // NaN values per column; stays 0 for a column that is not a float
	buffered         int64   // bytes the open row group holds
}

// writerOnly hides the Output's Close from arrow-go's writer, which closes an io.Closer sink itself.
type writerOnly struct{ io.Writer }

// createFile starts a file on output: the Parquet schema, the engine's properties and the magic
// bytes. On error the caller still owns output.
func createFile(output Output, schema *arrow.Schema, properties FileProperties) (*parquetFile, error) {
	properties = properties.withDefaults()
	parquetSchema, err := ParquetSchema(schema, properties.IntAnnotation)
	if err != nil {
		return nil, fmt.Errorf("failed to build the parquet schema: %w", err)
	}
	opts := append(slices.Clone(properties.Base), // later options win over the engine's base
		parquet.WithCompression(properties.Codec),
		parquet.WithCompressionLevel(properties.Level),
		parquet.WithDataPageSize(properties.PageSize),
		parquet.WithMaxRowGroupLength(math.MaxInt64), // row groups close by bytes, in Write
	)
	for _, column := range properties.NoDictionary {
		opts = append(opts, parquet.WithDictionaryFor(column, false))
	}
	if properties.DictionaryFallback {
		for columnIndex := range parquetSchema.NumColumns() {
			opts = append(opts, parquet.WithDictionaryCostFallbackFor(parquetSchema.Column(columnIndex).Path(), true))
		}
	}
	keyValues, err := keyValue(properties, schema)
	if err != nil {
		return nil, err
	}
	writer, err := file.NewParquetWriterWithError(writerOnly{output}, parquetSchema.Root(),
		file.WithWriterProps(parquet.NewWriterProperties(opts...)), file.WithWriteMetadata(keyValues))
	if err != nil {
		return nil, fmt.Errorf("failed to start the parquet file: %w", err)
	}
	// Background: the context only carries pqarrow's settings. Write checks cancellation.
	created := &parquetFile{output: output, writer: writer, schema: schema, properties: properties, nanCounts: make([]int64, schema.NumFields()),
		ctx: pqarrow.NewArrowWriteContext(context.Background(), nil)}
	if slices.ContainsFunc(schema.Fields(), func(field arrow.Field) bool { return isNanosecond(field.Type) }) {
		// pqarrow turns nanoseconds into microseconds in a V1_0 file (Iceberg's) unless told the
		// unit; the column is annotated NANOS, so its values must stay nanoseconds.
		nanosecondProperties := pqarrow.NewArrowWriterProperties(pqarrow.WithCoerceTimestamps(arrow.Nanosecond))
		created.nanosecondCtx = pqarrow.NewArrowWriteContext(context.Background(), &nanosecondProperties)
	}
	return created, nil
}

// isNanosecond reports whether dataType is a nanosecond timestamp (Iceberg timestamp_ns, timestamptz_ns).
func isNanosecond(dataType arrow.DataType) bool {
	timestampType, ok := dataType.(*arrow.TimestampType)
	return ok && timestampType.Unit == arrow.Nanosecond
}

// keyValue is the footer's key-value metadata in key order: KeyValue, then
// KeyValueFor(schema).
func keyValue(properties FileProperties, schema *arrow.Schema) (metadata.KeyValueMetadata, error) {
	pairs := maps.Clone(properties.KeyValue)
	if properties.KeyValueFor != nil {
		fileValues, err := properties.KeyValueFor(schema)
		if err != nil {
			return nil, fmt.Errorf("failed to build the key-value metadata: %w", err)
		}
		if pairs == nil {
			pairs = make(map[string]string, len(fileValues))
		}
		maps.Copy(pairs, fileValues)
	}
	keyValues := make(metadata.KeyValueMetadata, 0, len(pairs))
	for _, key := range slices.Sorted(maps.Keys(pairs)) {
		if err := keyValues.Append(key, pairs[key]); err != nil {
			return nil, fmt.Errorf("failed to add key-value metadata %q: %w", key, err)
		}
	}
	return keyValues, nil
}

// Write appends a record to the open row group, one column at a time, and closes the row group once
// it holds RowGroupBytes. The record must carry the file's schema.
func (f *parquetFile) Write(ctx context.Context, record arrow.RecordBatch) error {
	if record.Schema() != f.schema && !record.Schema().Equal(f.schema) {
		return fmt.Errorf("record schema %s does not match the file schema %s", record.Schema(), f.schema)
	}
	if record.NumRows() == 0 {
		return nil
	}
	// A required Parquet column writes no definition levels: its null slots would be stored as values.
	for columnIndex, field := range f.schema.Fields() {
		if nulls := record.Column(columnIndex).NullN(); !field.Nullable && nulls > 0 {
			return destination.WriteFailure(fmt.Errorf("column %s is required but holds %d nulls", field.Name, nulls))
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.rowGroup == nil {
		rowGroup, err := f.writer.AppendBufferedRowGroupChecked()
		if err != nil {
			return fmt.Errorf("failed to start a row group: %w", err)
		}
		f.rowGroup = rowGroup
	}
	// TODO: each file encodes its columns one at a time. Before encoding them in parallel, measure
	// CPU and memory: Writers already run in parallel.
	for columnIndex, field := range f.schema.Fields() { // ParquetSchema keeps the Arrow column order
		columnWriter, err := f.rowGroup.Column(columnIndex)
		if err != nil {
			return err
		}
		var levels []int16
		if field.Nullable {
			f.definitionLevels = definitionLevels(f.definitionLevels, record.Column(columnIndex)) // 1 = value, 0 = null
			levels = f.definitionLevels
		}
		writeCtx := f.ctx
		if isNanosecond(field.Type) {
			writeCtx = f.nanosecondCtx
		}
		if err := pqarrow.WriteArrowToColumn(writeCtx, columnWriter, record.Column(columnIndex), levels, nil, field.Nullable); err != nil {
			return destination.WriteFailure(fmt.Errorf("failed to write column %s: %w", field.Name, err))
		}
		f.nanCounts[columnIndex] += countNaNs(record.Column(columnIndex))
	}
	f.rows += record.NumRows()
	f.buffered = f.measure()
	if f.buffered >= f.properties.RowGroupBytes {
		return f.FlushRowGroup()
	}
	return nil
}

// FlushRowGroup closes the open row group, so its bytes leave memory; the file stays open. Write
// calls it at RowGroupBytes, the FileWriter to keep a Writer under its buffer cap.
func (f *parquetFile) FlushRowGroup() error {
	if f.rowGroup == nil {
		return nil
	}
	rowGroup := f.rowGroup
	f.rowGroup, f.buffered = nil, 0
	if err := rowGroup.Close(); err != nil {
		return fmt.Errorf("failed to close a row group: %w", err)
	}
	return nil
}

// measure counts the bytes the open row group holds: its pages (compressed, kept in memory until
// the row group closes), each column's unflushed values and each dictionary.
func (f *parquetFile) measure() int64 {
	if f.rowGroup == nil {
		return 0
	}
	total := f.rowGroup.TotalCompressedBytes()
	for columnIndex := range f.rowGroup.NumColumns() {
		if columnWriter, err := f.rowGroup.Column(columnIndex); err == nil {
			total += pendingBytes(columnWriter)
		}
	}
	return total
}

// dictionarySizer is the dictionary encoder's size, which the encoder interface doesn't declare.
type dictionarySizer interface{ DictEncodedSize() int }

func pendingBytes(columnWriter file.ColumnChunkWriter) int64 {
	encoder := columnWriter.CurrentEncoder()
	if encoder == nil {
		return 0
	}
	size := encoder.EstimatedDataEncodedSize()
	if dictionary, ok := encoder.(dictionarySizer); ok {
		size += int64(dictionary.DictEncodedSize())
	}
	return size
}

// Buffered is the bytes the open row group holds, for the FileWriter's cap.
func (f *parquetFile) Buffered() int64 { return f.buffered }

// Size is the bytes written to the output plus Buffered: the file's size if it closed now.
func (f *parquetFile) Size() int64 { return f.writer.TotalBytesWritten() + f.buffered }

// Rows is the number of rows written.
func (f *parquetFile) Rows() int64 { return f.rows }

// NaNCounts is the number of NaN values in each float column, by Iceberg field ID, zeros included;
// nil when the schema has no field IDs. The footer has no NaN count and its min/max leave NaN out,
// so the table's metadata needs these to know that the min/max don't cover every row.
func (f *parquetFile) NaNCounts() map[int32]int64 {
	var counts map[int32]int64
	for columnIndex, field := range f.schema.Fields() {
		if columnType := field.Type.ID(); columnType != arrow.FLOAT32 && columnType != arrow.FLOAT64 {
			continue
		}
		id, err := fieldID(field) // createFile already refused a bad ID
		if err != nil || id < 0 {
			continue
		}
		if counts == nil {
			counts = map[int32]int64{}
		}
		counts[id] = f.nanCounts[columnIndex]
	}
	return counts
}

// Close closes the open row group, writes the footer and closes the output. It returns the file's
// size. On error the output is aborted.
func (f *parquetFile) Close(ctx context.Context) (int64, error) {
	err := f.FlushRowGroup()
	if err == nil {
		err = f.writer.Close() // the footer
	}
	if err == nil {
		err = f.output.Close(ctx)
	}
	if err != nil {
		f.output.Abort(ctx)
		return 0, fmt.Errorf("failed to close the parquet file: %w", err)
	}
	return f.writer.TotalBytesWritten(), nil
}

// Abort drops the file: its output is aborted.
func (f *parquetFile) Abort(ctx context.Context) {
	f.rowGroup, f.buffered = nil, 0
	f.output.Abort(ctx)
}

// countNaNs counts the NaN values of a float column, 0 for any other type. The slot of a null can
// hold any bits, so nulls are skipped.
func countNaNs(column arrow.Array) int64 {
	var count int64
	switch floats := column.(type) {
	case *array.Float32:
		for row, value := range floats.Float32Values() {
			if math.IsNaN(float64(value)) && floats.IsValid(row) {
				count++
			}
		}
	case *array.Float64:
		for row, value := range floats.Float64Values() {
			if math.IsNaN(value) && floats.IsValid(row) {
				count++
			}
		}
	}
	return count
}

// definitionLevels fills levels with the definition levels of a flat optional column: 1 for a
// value, 0 for a null. The backing array is reused.
func definitionLevels(levels []int16, column arrow.Array) []int16 {
	rowCount := column.Len()
	levels = slices.Grow(levels[:0], rowCount)[:rowCount]
	switch column.NullN() {
	case 0:
		for row := range levels {
			levels[row] = 1
		}
	case rowCount:
		clear(levels)
	default:
		for row := range levels {
			if column.IsValid(row) {
				levels[row] = 1
			} else {
				levels[row] = 0
			}
		}
	}
	return levels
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
	buffer  *bufio.Writer
	closed  bool // the file handle is closed
	settled bool // Close succeeded or Abort ran: Abort has nothing left to do
}

// CreateLocalFile creates path and its missing parent folders, with the same permissions as
// os.Create.
func CreateLocalFile(path string) (*LocalFile, error) {
	if err := os.MkdirAll(filepath.Dir(path), os.ModePerm); err != nil {
		return nil, fmt.Errorf("failed to create directories[%s]: %w", filepath.Dir(path), err)
	}
	localFile, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("failed to create parquet file[%s]: %w", path, err)
	}
	return &LocalFile{path: path, file: localFile, buffer: bufio.NewWriterSize(localFile, localBufferBytes)}, nil
}

// Path is the file's local path.
func (l *LocalFile) Path() string { return l.path }

func (l *LocalFile) Write(data []byte) (int, error) {
	if l.closed {
		return 0, os.ErrClosed
	}
	return l.buffer.Write(data)
}

// Close flushes and closes the file; it stays on disk.
func (l *LocalFile) Close(context.Context) error {
	if l.closed {
		return os.ErrClosed
	}
	l.closed = true
	err := errors.Join(l.buffer.Flush(), l.file.Close())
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
