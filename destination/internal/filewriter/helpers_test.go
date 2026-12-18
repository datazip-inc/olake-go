package filewriter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

var errInjected = errors.New("injected output failure")

// memOut is one in-memory file.
type memOut struct {
	buf       bytes.Buffer
	failAfter int // > 0: writes fail past this many bytes
	closeErr  error
	onClose   func(context.Context) error // set: Close's answer
	footer    *metadata.FileMetaData      // as Close got it
	closed    bool
	aborted   bool
}

func (m *memOut) Write(p []byte) (int, error) {
	if m.failAfter > 0 && m.buf.Len()+len(p) > m.failAfter {
		return 0, errInjected
	}
	return m.buf.Write(p)
}

func (m *memOut) Close(ctx context.Context, footer *metadata.FileMetaData) error {
	if m.onClose != nil {
		if err := m.onClose(ctx); err != nil {
			return err
		}
	}
	m.closed, m.footer = true, footer
	return m.closeErr
}

func (m *memOut) Abort(context.Context) { m.aborted = true }

// store hands out in-memory outputs and keeps them for reading back.
type store struct {
	mu        sync.Mutex
	files     map[string]*memOut
	order     []string
	openErr   error
	failAfter int
	closeErr  error
	onClose   func(ctx context.Context, p Partition) error
}

func newStore() *store { return &store{files: map[string]*memOut{}} }

func (s *store) newOutput(_ context.Context, p Partition, k Kind) (string, Output, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.openErr != nil {
		return "", nil, s.openErr
	}
	path := fmt.Sprintf("%s/%s-%05d.parquet", p.Path, k, len(s.order))
	out := &memOut{failAfter: s.failAfter, closeErr: s.closeErr}
	if s.onClose != nil {
		out.onClose = func(ctx context.Context) error { return s.onClose(ctx, p) }
	}
	s.files[path] = out
	s.order = append(s.order, path)
	return path, out, nil
}

func (s *store) get(t testing.TB, path string) *memOut {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	out, ok := s.files[path]
	if !ok {
		t.Fatalf("no file %s", path)
	}
	return out
}

func withID(f arrow.Field, id int) arrow.Field {
	f.Metadata = arrow.NewMetadata([]string{FieldIDKey}, []string{strconv.Itoa(id)})
	return f
}

var (
	idField = withID(arrow.Field{Name: "_olake_id", Type: arrow.BinaryTypes.String}, 1)
	aInt    = withID(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}, 2)
	aLong   = withID(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, 2)
	bText   = withID(arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true}, 3)
	// v1: the table's first schema. v2: b added. v3: b added and a widened to long.
	v1 = arrow.NewSchema([]arrow.Field{idField, aInt}, nil)
	v2 = arrow.NewSchema([]arrow.Field{idField, aInt, bText}, nil)
	v3 = arrow.NewSchema([]arrow.Field{idField, aLong, bText}, nil)

	posSchema = arrow.NewSchema([]arrow.Field{
		withID(arrow.Field{Name: "file_path", Type: arrow.BinaryTypes.String}, 2147483546),
		withID(arrow.Field{Name: "pos", Type: arrow.PrimitiveTypes.Int64}, 2147483545),
	}, nil)
)

// rows builds a record of s with ids start..start+n-1. a is the row number; b is set when withB.
// a and b are null on every fifth row.
func rows(t testing.TB, s *arrow.Schema, start, n int, withB bool) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for r := start; r < start+n; r++ {
		b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("id-%06d", r))
		for c := 1; c < s.NumFields(); c++ {
			fb := b.Field(c)
			if r%5 == 0 {
				fb.AppendNull()
				continue
			}
			switch fb := fb.(type) {
			case *array.Int32Builder:
				fb.Append(int32(r)) //nolint:gosec // r is a row number of a small test record
			case *array.Int64Builder:
				fb.Append(int64(r))
			case *array.StringBuilder:
				if withB {
					fb.Append(fmt.Sprintf("b-%d", r))
				} else {
					fb.AppendNull()
				}
			default:
				t.Fatalf("no value for %T", fb)
			}
		}
	}
	return b.NewRecordBatch()
}

func dataSpec(s *store) Spec {
	return Spec{Kind: Data, Props: IcebergProps(), NewOutput: s.newOutput}
}

func readTable(t testing.TB, data []byte) arrow.Table {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Release)
	return tbl
}

func readFile(t testing.TB, s *store, path string) arrow.Table {
	t.Helper()
	out := s.get(t, path)
	if !out.closed || out.aborted {
		t.Fatalf("%s: closed %v, aborted %v", path, out.closed, out.aborted)
	}
	return readTable(t, out.buf.Bytes())
}

// strings reads a string column of tbl.
func stringsOf(t testing.TB, tbl arrow.Table, name string) []string {
	t.Helper()
	idx := tbl.Schema().FieldIndices(name)
	if len(idx) != 1 {
		t.Fatalf("column %s found %d times in %s", name, len(idx), tbl.Schema())
	}
	var out []string
	for _, chunk := range tbl.Column(idx[0]).Data().Chunks() {
		arr := chunk.(*array.String)
		for i := range arr.Len() {
			out = append(out, arr.Value(i))
		}
	}
	return out
}

func int64sOf(t testing.TB, tbl arrow.Table, name string) []int64 {
	t.Helper()
	idx := tbl.Schema().FieldIndices(name)
	if len(idx) != 1 {
		t.Fatalf("column %s found %d times", name, len(idx))
	}
	var out []int64
	for _, chunk := range tbl.Column(idx[0]).Data().Chunks() {
		out = append(out, chunk.(*array.Int64).Int64Values()...)
	}
	return out
}

func fieldNames(s *arrow.Schema) []string {
	var names []string
	for _, f := range s.Fields() {
		names = append(names, f.Name)
	}
	return names
}

func base(path string) string { return filepath.Base(path) }

// allTypes is one column of every Arrow type OLake writes, plus date; _olake_id is required.
func allTypes(ids bool) *arrow.Schema {
	fields := []arrow.Field{
		{Name: "_olake_id", Type: arrow.BinaryTypes.String},
		{Name: "b", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "i32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bin", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "fixed", Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}, Nullable: true},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "dec9", Type: &arrow.Decimal128Type{Precision: 9, Scale: 2}, Nullable: true},
		{Name: "dec18", Type: &arrow.Decimal128Type{Precision: 18, Scale: 4}, Nullable: true},
		{Name: "dec25", Type: &arrow.Decimal128Type{Precision: 25, Scale: 0}, Nullable: true},
		{Name: "dec38", Type: &arrow.Decimal128Type{Precision: 38, Scale: 10}, Nullable: true},
	}
	if ids {
		for i := range fields {
			fields[i] = withID(fields[i], i+1)
		}
	}
	return arrow.NewSchema(fields, nil)
}

func pow10(n int) decimal128.Num {
	v := decimal128.FromI64(1)
	for range n {
		v = v.Mul(decimal128.FromI64(10))
	}
	return v
}

// allTypesRecord builds n rows of allTypes: every nullable column is null on rows divisible by 7,
// and the rows include each type's extremes.
func allTypesRecord(t testing.TB, s *arrow.Schema, start, n int) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	base := time.Date(2024, 5, 1, 12, 30, 15, 123456000, time.UTC)
	extremes := []struct {
		i32  int32
		i64  int64
		f32  float32
		f64  float64
		dec9 decimal128.Num
		d18  decimal128.Num
		d25  decimal128.Num
		d38  decimal128.Num
	}{
		{math.MinInt32, math.MinInt64, -math.MaxFloat32, math.Inf(-1),
			pow10(9).Sub(decimal128.FromI64(1)).Negate(), pow10(18).Sub(decimal128.FromI64(1)).Negate(),
			pow10(25).Sub(decimal128.FromI64(1)).Negate(), pow10(38).Sub(decimal128.FromI64(1)).Negate()},
		{math.MaxInt32, math.MaxInt64, math.MaxFloat32, math.Inf(1),
			pow10(9).Sub(decimal128.FromI64(1)), pow10(18).Sub(decimal128.FromI64(1)),
			pow10(25).Sub(decimal128.FromI64(1)), pow10(38).Sub(decimal128.FromI64(1))},
	}
	for r := start; r < start+n; r++ {
		b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("id-%08d", r))
		if r%7 == 0 {
			for c := 1; c < s.NumFields(); c++ {
				b.Field(c).AppendNull()
			}
			continue
		}
		i32, i64 := int32(r*31-1000), int64(r)*1_000_003-7 //nolint:gosec // r is a row number of a small test record
		f32, f64 := float32(r)/3, float64(r)*-1.25
		dec9, d18 := decimal128.FromI64(int64(r)*101-5000), decimal128.FromI64(int64(r)*1_000_000_007)
		d25, d38 := pow10(20).Mul(decimal128.FromI64(int64(r))), pow10(30).Mul(decimal128.FromI64(-int64(r)))
		if e := r % 50; e < len(extremes) {
			x := extremes[e]
			i32, i64, f32, f64, dec9, d18, d25, d38 = x.i32, x.i64, x.f32, x.f64, x.dec9, x.d18, x.d25, x.d38
		}
		b.Field(1).(*array.BooleanBuilder).Append(r%3 == 0)
		b.Field(2).(*array.Int32Builder).Append(i32)
		b.Field(3).(*array.Int64Builder).Append(i64)
		b.Field(4).(*array.Float32Builder).Append(f32)
		b.Field(5).(*array.Float64Builder).Append(f64)
		b.Field(6).(*array.StringBuilder).Append(fmt.Sprintf("value %d — ünïcödé %s", r, string(rune('a'+r%26))))
		bin := []byte{byte(r), 0, byte(r >> 8), 0xff} //nolint:gosec // test bytes wrap on purpose
		if r%11 == 0 {
			bin = []byte{}
		}
		b.Field(7).(*array.BinaryBuilder).Append(bin)
		fixed := make([]byte, 16)
		for i := range fixed {
			fixed[i] = byte(r + i) //nolint:gosec // test bytes wrap on purpose
		}
		b.Field(8).(*array.FixedSizeBinaryBuilder).Append(fixed)
		ts := base.Add(time.Duration(r) * time.Minute)
		if r%13 == 0 {
			ts = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC) // before the epoch
		}
		b.Field(9).(*array.TimestampBuilder).Append(arrow.Timestamp(ts.UnixMicro()))
		b.Field(10).(*array.Date32Builder).Append(arrow.Date32FromTime(ts))
		b.Field(11).(*array.Decimal128Builder).Append(dec9)
		b.Field(12).(*array.Decimal128Builder).Append(d18)
		b.Field(13).(*array.Decimal128Builder).Append(d25)
		b.Field(14).(*array.Decimal128Builder).Append(d38)
	}
	return b.NewRecordBatch()
}

func parquetReader(t testing.TB, data []byte) *file.Reader {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	t.Cleanup(func() { _ = rdr.Close() })
	return rdr
}

// column returns the named column of tbl as one array.
func column(t testing.TB, tbl arrow.Table, name string) arrow.Array {
	t.Helper()
	idx := tbl.Schema().FieldIndices(name)
	if len(idx) != 1 {
		t.Fatalf("column %s: found %d times", name, len(idx))
	}
	chunks := tbl.Column(idx[0]).Data().Chunks()
	arr, err := array.Concatenate(chunks, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("concatenate %s: %v", name, err)
	}
	t.Cleanup(arr.Release)
	return arr
}

// concatRecords joins records of one schema into one, for comparing with what was read back.
func concatRecords(t testing.TB, recs ...arrow.RecordBatch) arrow.RecordBatch {
	t.Helper()
	tbl := array.NewTableFromRecords(recs[0].Schema(), recs)
	defer tbl.Release()
	cols := make([]arrow.Array, tbl.NumCols())
	for i := range cols {
		arr, err := array.Concatenate(tbl.Column(i).Data().Chunks(), memory.DefaultAllocator)
		if err != nil {
			t.Fatalf("concatenate: %v", err)
		}
		t.Cleanup(arr.Release)
		cols[i] = arr
	}
	rec := array.NewRecordBatch(recs[0].Schema(), cols, tbl.NumRows())
	t.Cleanup(rec.Release)
	return rec
}

// assertSameValues checks every column of want against the column of the same name in got.
func assertSameValues(t testing.TB, want arrow.RecordBatch, got arrow.Table) {
	t.Helper()
	if got.NumRows() != want.NumRows() {
		t.Fatalf("rows: got %d, want %d", got.NumRows(), want.NumRows())
	}
	for i, f := range want.Schema().Fields() {
		g := column(t, got, f.Name)
		if !arrow.TypeEqual(g.DataType(), f.Type) {
			t.Errorf("column %s: read back as %s, written as %s", f.Name, g.DataType(), f.Type)
			continue
		}
		if !array.Equal(want.Column(i), g) {
			t.Errorf("column %s: values differ\nwant %v\ngot  %v", f.Name, want.Column(i), g)
		}
	}
}

func writeFile(t testing.TB, s *arrow.Schema, props Props, recs ...arrow.RecordBatch) []byte {
	t.Helper()
	out := &memOut{}
	f, err := createFile(out, s, props)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, rec := range recs {
		if err := f.Write(context.Background(), rec); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	n, err := f.Close(context.Background())
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	if n != int64(out.buf.Len()) || !out.closed {
		t.Fatalf("close returned %d bytes, output holds %d, closed %v", n, out.buf.Len(), out.closed)
	}
	return out.buf.Bytes()
}
