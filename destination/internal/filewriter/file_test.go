package filewriter

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/datazip-inc/olake/destination"
)

func TestRoundTripIcebergLayout(t *testing.T) {
	s := allTypes(true)
	recs := []arrow.RecordBatch{allTypesRecord(t, s, 0, 1000), allTypesRecord(t, s, 1000, 3000)}
	defer recs[0].Release()
	defer recs[1].Release()

	data := writeFile(t, s, IcebergProps(), recs...)
	assertSameValues(t, concatRecords(t, recs...), readTable(t, data))

	// Field IDs travel with every column: Iceberg reads files by ID.
	sc := parquetReader(t, data).MetaData().Schema
	for i, f := range s.Fields() {
		col := sc.Column(sc.ColumnIndexByName(f.Name))
		if got := col.SchemaNode().FieldID(); int(got) != i+1 {
			t.Errorf("column %s: field ID %d, want %d", f.Name, got, i+1)
		}
	}
}

func TestRoundTripParquetLayout(t *testing.T) {
	// The Parquet destination's columns are all optional, as earlier versions wrote them.
	base := allTypes(false)
	fields := slices.Clone(base.Fields())
	for i := range fields {
		fields[i].Nullable = true
	}
	s := arrow.NewSchema(fields, nil)
	rec := allTypesRecord(t, s, 0, 2500)
	defer rec.Release()

	assertSameValues(t, rec, readTable(t, writeFile(t, s, ParquetProps(), rec)))
}

func TestRoundTripNaN(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	b.Field(0).(*array.Float32Builder).AppendValues([]float32{float32(math.NaN()), 0, float32(math.Copysign(0, -1)), 1}, nil)
	b.Field(1).(*array.Float64Builder).AppendValues([]float64{math.NaN(), math.Inf(1), math.SmallestNonzeroFloat64, -1}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	tbl := readTable(t, writeFile(t, s, IcebergProps(), rec))
	for i, f := range s.Fields() {
		if got := column(t, tbl, f.Name); !array.ApproxEqual(rec.Column(i), got, array.WithNaNsEqual(true)) {
			t.Errorf("column %s: got %v, want %v", f.Name, got, rec.Column(i))
		}
	}
}

// A file's NaN counts cover every record and row group, skip null slots and keep a zero for a float
// column without NaN. Columns that aren't floats have none.
func TestNaNCounts(t *testing.T) {
	float32s, float64s := arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64
	s := arrow.NewSchema([]arrow.Field{
		idField,
		withID(arrow.Field{Name: "f64", Type: float64s, Nullable: true}, 2),
		withID(arrow.Field{Name: "f32", Type: float32s, Nullable: true}, 3),
		withID(arrow.Field{Name: "nan_under_null", Type: float64s, Nullable: true}, 4),
	}, nil)
	st := newStore()
	w := New(Spec{Kind: Data, NewOutput: st.newOutput})
	for start := 1; start <= 100; start += 50 { // two records, a row group each
		b := array.NewRecordBuilder(memory.DefaultAllocator, s)
		for i := start; i < start+50; i++ {
			v := float64(i)
			if i%5 == 0 {
				v = math.NaN()
			}
			b.Field(0).(*array.StringBuilder).Append(strconv.Itoa(i))
			b.Field(1).(*array.Float64Builder).Append(v)
			b.Field(2).(*array.Float32Builder).Append(float32(v))
			b.Field(3).(*array.Float64Builder).AppendValues([]float64{v}, []bool{i%5 != 0})
		}
		rec := b.NewRecordBatch()
		b.Release()
		// A slice: the counts must follow its offset, not the record's whole buffer.
		for _, part := range []arrow.RecordBatch{rec.NewSlice(0, 7), rec.NewSlice(7, rec.NumRows())} {
			if _, err := w.Write(context.Background(), Partition{}, part); err != nil {
				t.Fatal(err)
			}
			part.Release()
		}
		rec.Release()
		if _, err := w.flushLargestRowGroup(); err != nil {
			t.Fatal(err)
		}
	}
	files, err := w.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("got %d files, want 1", len(files))
	}
	if want := map[int32]int64{2: 20, 3: 20, 4: 0}; !maps.Equal(files[0].NaNs, want) {
		t.Errorf("NaN counts %v, want %v", files[0].NaNs, want)
	}
}

func TestSlicedRecordRoundTrip(t *testing.T) {
	// A slice starts inside its parent's buffers: definition levels must read the validity bitmap
	// at the slice's offset.
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 500)
	defer rec.Release()
	sliced := rec.NewSlice(123, 401)
	defer sliced.Release()
	assertSameValues(t, sliced, readTable(t, writeFile(t, s, IcebergProps(), sliced)))
}

func TestFileLayoutInFooter(t *testing.T) {
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 10)
	defer rec.Release()

	t.Run("iceberg", func(t *testing.T) {
		rdr := parquetReader(t, writeFile(t, s, IcebergProps(), rec))
		meta := rdr.MetaData()
		if got := meta.Schema.Root().Name(); got != "table" {
			t.Errorf("root name %q, want table", got)
		}
		if meta.Version() != parquet.V1_0 {
			t.Errorf("format version %v, want 1.0", meta.Version())
		}
		// Arrow order is kept.
		for i, f := range s.Fields() {
			if got := meta.Schema.Column(i).Name(); got != f.Name {
				t.Errorf("column %d is %s, want %s", i, got, f.Name)
			}
		}
		chunk, err := meta.RowGroup(0).ColumnChunk(0)
		if err != nil {
			t.Fatal(err)
		}
		if chunk.Compression() != compress.Codecs.Zstd {
			t.Errorf("codec %v, want zstd", chunk.Compression())
		}
	})

	t.Run("parquet", func(t *testing.T) {
		rdr := parquetReader(t, writeFile(t, s, ParquetProps(), rec))
		meta := rdr.MetaData()
		if got := meta.Schema.Root().Name(); got != "table" {
			t.Errorf("root name %q, want table", got)
		}
		if meta.Version() == parquet.V1_0 {
			t.Errorf("format version %v, want 2", meta.Version())
		}
		names := make([]string, meta.Schema.NumColumns())
		for j := range names {
			names[j] = meta.Schema.Column(j).Name()
		}
		for i, f := range s.Fields() { // Arrow order: the engine sorts its schema itself
			if names[i] != f.Name {
				t.Errorf("column %d is %s, want %s", i, names[i], f.Name)
			}
		}
		for j := range names {
			chunk, err := meta.RowGroup(0).ColumnChunk(j)
			if err != nil {
				t.Fatal(err)
			}
			if chunk.Compression() != compress.Codecs.Snappy {
				t.Errorf("column %s codec %v, want snappy", names[j], chunk.Compression())
			}
			if chunk.HasDictionaryPage() {
				t.Errorf("column %s has a dictionary page; parquet-go writes plain", names[j])
			}
		}
	})
}

func TestKeyValueMetadata(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{withID(arrow.Field{Name: "_olake_id", Type: arrow.BinaryTypes.String}, 1)}, nil)
	b := array.NewStringBuilder(memory.DefaultAllocator)
	b.AppendValues([]string{"a", "b"}, nil)
	col := b.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(s, []arrow.Array{col}, 2)
	defer rec.Release()

	props := IcebergProps()
	props.KeyValue = map[string]string{"iceberg.schema": `{"type":"struct"}`, "delete-type": "equality", "delete-field-ids": "1"}
	kv := parquetReader(t, writeFile(t, s, props, rec)).MetaData().KeyValueMetadata()
	if got, want := kv.Keys(), []string{"delete-field-ids", "delete-type", "iceberg.schema"}; !slices.Equal(got, want) {
		t.Fatalf("keys %v, want %v (in key order)", got, want)
	}
	for k, v := range props.KeyValue {
		if got := kv.FindValue(k); got == nil || *got != v {
			t.Errorf("key %s: got %v, want %q", k, got, v)
		}
	}
}

// KeyValueFor adds the pairs that depend on the file's schema; its keys win over KeyValue's, and
// the Props' own KeyValue map is left as it was.
func TestKeyValueFor(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{withID(arrow.Field{Name: "_olake_id", Type: arrow.BinaryTypes.String}, 1)}, nil)
	b := array.NewStringBuilder(memory.DefaultAllocator)
	b.AppendValues([]string{"a"}, nil)
	col := b.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(s, []arrow.Array{col}, 1)
	defer rec.Release()

	props := IcebergProps()
	props.KeyValue = map[string]string{"iceberg.schema": "stale", "kept": "yes"}
	var got *arrow.Schema
	props.KeyValueFor = func(fs *arrow.Schema) (map[string]string, error) {
		got = fs
		return map[string]string{"iceberg.schema": fs.Field(0).Name}, nil
	}
	kv := parquetReader(t, writeFile(t, s, props, rec)).MetaData().KeyValueMetadata()
	if got != s {
		t.Fatalf("KeyValueFor got schema %v, want the file's", got)
	}
	if v := kv.FindValue("iceberg.schema"); v == nil || *v != "_olake_id" {
		t.Errorf("iceberg.schema: got %v, want KeyValueFor's value", v)
	}
	if v := kv.FindValue("kept"); v == nil || *v != "yes" {
		t.Errorf("kept: got %v, want yes", v)
	}
	if props.KeyValue["iceberg.schema"] != "stale" {
		t.Errorf("Create changed the Props' KeyValue map")
	}

	props.KeyValueFor = func(*arrow.Schema) (map[string]string, error) { return nil, errors.New("no schema JSON") }
	if _, err := createFile(&memOut{}, s, props); err == nil || !strings.Contains(err.Error(), "no schema JSON") {
		t.Fatalf("Create with a failing KeyValueFor: got %v", err)
	}
}

// hasDictPage reports whether any row group of column name has a dictionary page.
func hasDictPage(t *testing.T, meta *metadata.FileMetaData, name string) bool {
	t.Helper()
	j := meta.Schema.ColumnIndexByName(name)
	for rg := range meta.NumRowGroups() {
		chunk, err := meta.RowGroup(rg).ColumnChunk(j)
		if err != nil {
			t.Fatal(err)
		}
		if chunk.HasDictionaryPage() {
			return true
		}
	}
	return false
}

func TestDictionaryOffForOlakeColumns(t *testing.T) {
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 2000)
	defer rec.Release()
	meta := parquetReader(t, writeFile(t, s, IcebergProps(), rec)).MetaData()
	if hasDictPage(t, meta, "_olake_id") {
		t.Error("_olake_id has a dictionary page; the dictionary is off for OLake columns")
	}
	if hasDictPage(t, meta, "b") {
		t.Error("a boolean column has a dictionary page")
	}
	if hasDictPage(t, meta, "i32") {
		t.Error("i32 (every value distinct) kept its dictionary; the fallback should drop it")
	}
}

// TestDictionaryFallback: Iceberg's files keep the dictionary where it pays off and fall back to
// plain encoding for a near-unique column, as parquet-java does; without the fallback the unique
// column keeps its dictionary and the file is larger.
func TestDictionaryFallback(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "unique", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "status", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for r := range 50_000 {
		b.Field(0).(*array.Int64Builder).Append(int64(r) * 7_919)
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("status-%d", r%5))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	withFallback := writeFile(t, s, IcebergProps(), rec)
	meta := parquetReader(t, withFallback).MetaData()
	if hasDictPage(t, meta, "unique") {
		t.Error("the unique column kept its dictionary")
	}
	if !hasDictPage(t, meta, "status") {
		t.Error("the low-cardinality column lost its dictionary")
	}

	props := IcebergProps()
	props.DictionaryFallback = false
	without := writeFile(t, s, props, rec)
	if !hasDictPage(t, parquetReader(t, without).MetaData(), "unique") {
		t.Error("without the fallback the unique column should keep its dictionary")
	}
	if len(withFallback) >= len(without) {
		t.Errorf("file with the fallback is %d bytes, not smaller than %d without", len(withFallback), len(without))
	}
	assertSameValues(t, rec, readTable(t, withFallback))
}

func TestRowGroupsCloseBySize(t *testing.T) {
	s := allTypes(true)
	props := IcebergProps()
	props.RowGroupBytes = 64 << 10
	out := &memOut{}
	f, err := createFile(out, s, props)
	if err != nil {
		t.Fatal(err)
	}
	var recs []arrow.RecordBatch
	for i := range 20 {
		rec := allTypesRecord(t, s, i*500, 500)
		t.Cleanup(rec.Release)
		recs = append(recs, rec)
		if err := f.Write(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
		if f.Buffered() >= props.RowGroupBytes {
			t.Fatalf("write %d: %d bytes buffered, past the %d row-group size", i, f.Buffered(), props.RowGroupBytes)
		}
	}
	if _, err := f.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	meta := parquetReader(t, out.buf.Bytes()).MetaData()
	if meta.NumRowGroups() < 3 {
		t.Fatalf("%d row groups for 20 writes over a 64 KiB row-group size", meta.NumRowGroups())
	}
	assertSameValues(t, concatRecords(t, recs...), readTable(t, out.buf.Bytes()))

	// With the default size the same data is one row group.
	data := writeFile(t, s, IcebergProps(), recs...)
	if n := parquetReader(t, data).MetaData().NumRowGroups(); n != 1 {
		t.Errorf("%d row groups with the 128 MB default", n)
	}
}

func TestFlushRowGroup(t *testing.T) {
	s := allTypes(true)
	out := &memOut{}
	f, err := createFile(out, s, IcebergProps())
	if err != nil {
		t.Fatal(err)
	}
	rec := allTypesRecord(t, s, 0, 100)
	defer rec.Release()
	if err := f.Write(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if f.Buffered() == 0 {
		t.Fatal("nothing buffered after a write")
	}
	before := f.Size()
	if err := f.FlushRowGroup(); err != nil {
		t.Fatal(err)
	}
	if f.Buffered() != 0 {
		t.Errorf("%d bytes buffered after the flush", f.Buffered())
	}
	if int64(out.buf.Len()) != f.Size() || f.Size() == 0 {
		t.Errorf("size %d, output %d (before the flush %d)", f.Size(), out.buf.Len(), before)
	}
	if err := f.FlushRowGroup(); err != nil { // nothing open: a no-op
		t.Fatal(err)
	}
	if err := f.Write(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := parquetReader(t, out.buf.Bytes()).MetaData().NumRowGroups(); n != 2 {
		t.Errorf("%d row groups, want 2", n)
	}
	if f.Rows() != 200 {
		t.Errorf("rows %d, want 200", f.Rows())
	}
}

// wideRecord has cols similar string and int64 columns.
func wideRecord(t testing.TB, cols, rows, seed int) arrow.RecordBatch {
	t.Helper()
	fields := make([]arrow.Field, cols)
	for c := range fields {
		typ := arrow.DataType(arrow.BinaryTypes.String)
		if c%2 == 1 {
			typ = arrow.PrimitiveTypes.Int64
		}
		fields[c] = withID(arrow.Field{Name: fmt.Sprintf("c%03d", c), Type: typ, Nullable: true}, c+1)
	}
	s := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for r := range rows {
		v := seed + r
		for c := range cols {
			switch {
			case (v+c)%17 == 0:
				b.Field(c).AppendNull()
			case c%2 == 0:
				b.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("col %d row %d %s", c, v%500, strings.Repeat("v", c%9)))
			default:
				b.Field(c).(*array.Int64Builder).Append(int64(v%1000) * int64(c+1))
			}
		}
	}
	return b.NewRecordBatch()
}

func TestConcurrentFiles(t *testing.T) {
	// Many files at once: run with -race.
	var wg sync.WaitGroup
	errs := make([]error, 6)
	for i := range errs {
		wg.Go(func() {
			rec := wideRecord(t, 12, 3000, i*3000)
			defer rec.Release()
			out := &memOut{}
			f, err := createFile(out, rec.Schema(), IcebergProps())
			if err == nil {
				err = f.Write(context.Background(), rec)
			}
			if err == nil {
				_, err = f.Close(context.Background())
			}
			errs[i] = err
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("file %d: %v", i, err)
		}
	}
}

func TestCreateErrors(t *testing.T) {
	s := allTypes(true)
	out := &memOut{failAfter: 1}
	if _, err := createFile(out, s, IcebergProps()); !errors.Is(err, errInjected) {
		t.Errorf("magic bytes failed to write: got %v", err)
	}
	dup := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32}, {Name: "a", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	if _, err := createFile(&memOut{}, dup, IcebergProps()); err == nil {
		t.Error("no error for two columns of one name")
	}
	nested := arrow.NewSchema([]arrow.Field{{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32)}}, nil)
	if _, err := createFile(&memOut{}, nested, IcebergProps()); err == nil {
		t.Error("no error for a nested column")
	}
}

func TestOutputFailures(t *testing.T) {
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 2000)
	defer rec.Release()

	t.Run("row group copy", func(t *testing.T) {
		props := IcebergProps()
		props.RowGroupBytes = 16 << 10
		out := &memOut{failAfter: 100}
		f, err := createFile(out, s, props)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Write(context.Background(), rec); !errors.Is(err, errInjected) {
			t.Fatalf("write closing a row group: got %v", err)
		}
	})

	t.Run("footer", func(t *testing.T) {
		out := &memOut{}
		f, err := createFile(out, s, IcebergProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Write(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
		out.failAfter = out.buf.Len() + 1
		if _, err := f.Close(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("close: got %v", err)
		}
		if !out.aborted {
			t.Error("output not aborted")
		}
	})

	t.Run("output close", func(t *testing.T) {
		out := &memOut{closeErr: errInjected}
		f, err := createFile(out, s, IcebergProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Write(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Close(context.Background()); !errors.Is(err, errInjected) {
			t.Fatalf("close: got %v", err)
		}
		if !out.aborted {
			t.Error("output not aborted after its Close failed")
		}
	})
}

func TestAbort(t *testing.T) {
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 10)
	defer rec.Release()

	out := &memOut{}
	f, err := createFile(out, s, IcebergProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Write(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	f.Abort(context.Background())
	if !out.aborted || out.closed {
		t.Errorf("aborted %v, closed %v", out.aborted, out.closed)
	}

	out = &memOut{}
	f, err = createFile(out, s, IcebergProps())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := parquetReader(t, out.buf.Bytes()).NumRows(); n != 0 {
		t.Errorf("empty file holds %d rows", n)
	}
}

func TestWriteValidation(t *testing.T) {
	s := allTypes(true)
	out := &memOut{}
	f, err := createFile(out, s, IcebergProps())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	empty := allTypesRecord(t, s, 0, 0)
	defer empty.Release()
	if err := f.Write(ctx, empty); err != nil || f.Rows() != 0 || f.Buffered() != 0 {
		t.Errorf("empty record: err %v, rows %d, buffered %d", err, f.Rows(), f.Buffered())
	}

	other := wideRecord(t, 2, 3, 0)
	defer other.Release()
	if err := f.Write(ctx, other); err == nil {
		t.Error("a record of another schema was written")
	}

	// A null in a required column: refused before any column is written, the file stays usable.
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	b.Field(0).AppendNull()
	for c := 1; c < s.NumFields(); c++ {
		b.Field(c).AppendNull()
	}
	nulls := b.NewRecordBatch()
	defer nulls.Release()
	if err := f.Write(ctx, nulls); !destination.IsWriteFailure(err) {
		t.Errorf("null in a required column: got %v, want a write failure", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	rec := allTypesRecord(t, s, 0, 20)
	defer rec.Release()
	if err := f.Write(canceled, rec); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: got %v", err)
	}
	if err := f.Write(ctx, rec); err != nil {
		t.Fatalf("the file is unusable after refused writes: %v", err)
	}
	if _, err := f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	assertSameValues(t, rec, readTable(t, out.buf.Bytes()))
}

func TestDecimalOutOfRange(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{{Name: "d", Type: &arrow.Decimal128Type{Precision: 9, Scale: 2}, Nullable: true}}, nil)
	b := array.NewDecimal128Builder(memory.DefaultAllocator, s.Field(0).Type.(*arrow.Decimal128Type))
	b.Append(decimal128.FromI64(1))
	b.Append(decimal128.FromI64(12_345_678_901)) // 11 digits in a 9-digit column
	col := b.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(s, []arrow.Array{col}, 2)
	defer rec.Release()

	out := &memOut{}
	f, err := createFile(out, s, IcebergProps())
	if err != nil {
		t.Fatal(err)
	}
	err = f.Write(context.Background(), rec)
	if !destination.IsWriteFailure(err) {
		t.Fatalf("got %v, want a write failure", err)
	}
}

func TestLocalFile(t *testing.T) {
	s := allTypes(true)
	rec := allTypesRecord(t, s, 0, 50)
	defer rec.Release()
	ctx := context.Background()
	dir := t.TempDir()

	path := filepath.Join(dir, "db", "table", "day=01", "a.parquet")
	out, err := CreateLocalFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if out.Path() != path {
		t.Errorf("path %s", out.Path())
	}
	f, err := createFile(out, s, ParquetProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Write(ctx, rec); err != nil {
		t.Fatal(err)
	}
	n, err := f.Close(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out.Abort(ctx) // after a successful close: the file stays
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(data)) != n {
		t.Errorf("file holds %d bytes, close reported %d", len(data), n)
	}
	assertSameValues(t, rec, readTable(t, data))
	if _, err := out.Write([]byte("x")); err == nil {
		t.Error("write after close succeeded")
	}

	aborted := filepath.Join(dir, "b.parquet")
	out, err = CreateLocalFile(aborted)
	if err != nil {
		t.Fatal(err)
	}
	f, err = createFile(out, s, ParquetProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Write(ctx, rec); err != nil {
		t.Fatal(err)
	}
	f.Abort(ctx)
	if _, err := os.Stat(aborted); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("aborted file still exists: %v", err)
	}
	out.Abort(ctx) // twice: nothing left to do

	if _, err := CreateLocalFile(filepath.Join(path, "under-a-file.parquet")); err == nil {
		t.Error("created a file under a file")
	}
}

func TestDefLevels(t *testing.T) {
	b := array.NewInt32Builder(memory.DefaultAllocator)
	b.AppendValues([]int32{1, 2, 3, 4, 5, 6}, []bool{true, false, true, true, false, true})
	arr := b.NewArray()
	defer arr.Release()
	slice := array.NewSlice(arr, 1, 5)
	defer slice.Release()

	buf := make([]int16, 0, 1)
	if got := defLevels(buf, slice); !slices.Equal(got, []int16{0, 1, 1, 0}) {
		t.Errorf("sliced: %v", got)
	}
	b.AppendValues([]int32{1, 2}, nil)
	full := b.NewArray()
	defer full.Release()
	if got := defLevels(buf, full); !slices.Equal(got, []int16{1, 1}) {
		t.Errorf("no nulls: %v", got)
	}
	b.AppendNulls(3)
	nulls := b.NewArray()
	defer nulls.Release()
	if got := defLevels([]int16{7, 7, 7, 7}, nulls); !slices.Equal(got, []int16{0, 0, 0}) {
		t.Errorf("all null: %v", got)
	}
}

// TestTimestampValues: every timestamp unit is stored as it is, in Iceberg's V1_0 files too, where
// pqarrow would otherwise turn nanoseconds into microseconds under a NANOS annotation.
func TestTimestampValues(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		withID(arrow.Field{Name: "us", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true}, 1),
		withID(arrow.Field{Name: "us_local", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true}, 2),
		withID(arrow.Field{Name: "ns", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}, Nullable: true}, 3),
		withID(arrow.Field{Name: "ns_local", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true}, 4),
	}, nil)
	values := []int64{1700000000123456789, -1, 0, math.MaxInt64, math.MinInt64 + 1, 1}
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for _, v := range values {
		for i := range s.NumFields() {
			if v == 1 { // the last row is null in every column
				b.Field(i).AppendNull()
				continue
			}
			b.Field(i).(*array.TimestampBuilder).Append(arrow.Timestamp(v))
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	for name, props := range map[string]Props{"iceberg": IcebergProps(), "parquet": ParquetProps()} {
		t.Run(name, func(t *testing.T) {
			tbl := readTable(t, writeFile(t, s, props, rec))
			for i, f := range s.Fields() {
				got := column(t, tbl, f.Name).(*array.Timestamp)
				if unit := got.DataType().(*arrow.TimestampType).Unit; unit != f.Type.(*arrow.TimestampType).Unit {
					t.Fatalf("%s: read back as %s", f.Name, unit)
				}
				want := rec.Column(i).(*array.Timestamp)
				for r := range want.Len() {
					if want.IsNull(r) != got.IsNull(r) || (!want.IsNull(r) && want.Value(r) != got.Value(r)) {
						t.Errorf("%s row %d: wrote %v, read %v", f.Name, r, want.Value(r), got.Value(r))
					}
				}
			}
		})
	}
}

// A min/max leaves NaN out, so a reader that sorts NaN above every number would skip matching rows: a
// plain Parquet file has none for float columns, in the footer or the page index.
func TestParquetFloatsHaveNoMinMax(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	const rowCount = 100_000 // several pages per column
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for i := range rowCount {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		switch {
		case i < rowCount/2: // whole pages of nulls
			b.Field(1).AppendNull()
			b.Field(2).AppendNull()
		case i%2 == 0:
			b.Field(1).(*array.Float32Builder).Append(float32(math.NaN()))
			b.Field(2).(*array.Float64Builder).Append(math.NaN())
		default:
			b.Field(1).(*array.Float32Builder).Append(float32(i))
			b.Field(2).(*array.Float64Builder).Append(float64(i))
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	data := writeFile(t, s, ParquetProps(), rec)

	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	index, err := r.GetPageIndexReader().RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range s.Fields() {
		chunk, err := r.MetaData().RowGroup(0).ColumnChunk(i)
		if err != nil {
			t.Fatal(err)
		}
		stats, err := chunk.Statistics()
		if err != nil {
			t.Fatal(err)
		}
		pages, err := index.GetColumnIndex(i)
		if err != nil {
			t.Fatal(err)
		}
		want := f.Name == "n"
		if got := stats != nil && stats.HasMinMax(); got != want {
			t.Errorf("%s: min/max in the footer: %v, want %v", f.Name, got, want)
		}
		if got := pages != nil; got != want {
			t.Errorf("%s: min/max in the page index: %v, want %v", f.Name, got, want)
		}
	}

	tbl := readTable(t, data)
	for _, name := range []string{"f32", "f64"} {
		if col := column(t, tbl, name); col.Len() != rowCount || col.NullN() != rowCount/2 {
			t.Errorf("%s: read %d rows and %d nulls", name, col.Len(), col.NullN())
		}
	}
}

// An output's Close is told the footer its file ends with: Iceberg's commit takes the metrics from it.
func TestCloseGetsTheWrittenFooter(t *testing.T) {
	ctx := context.Background()
	s := newStore()
	w := New(dataSpec(s))
	rec := rows(t, v2, 0, 1000, true)
	defer rec.Release()
	if _, err := w.Write(ctx, Partition{Key: "p", Path: "p"}, rec); err != nil {
		t.Fatal(err)
	}
	files, err := w.Close(ctx)
	if err != nil || len(files) != 1 {
		t.Fatalf("close: %v, %d files", err, len(files))
	}
	out := s.get(t, files[0].Path)
	footer, err := out.footer.Serialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := out.buf.Bytes() // ends with the footer, its length and "PAR1"
	end := len(data) - 8
	if n := int(binary.LittleEndian.Uint32(data[end:])); !bytes.Equal(data[end-n:end], footer) {
		t.Fatal("Close got another footer than the file holds")
	}
}
