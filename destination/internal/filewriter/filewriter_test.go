package filewriter

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
)

// written is one Write: rows start..start+n-1 went to loc.
type written struct {
	loc   Location
	start int
	n     int
}

// checkLocations reads every file back and checks each written row sits where its Location says.
func checkLocations(t *testing.T, s *store, ws []written) {
	t.Helper()
	ids := map[string][]string{}
	for _, w := range ws {
		if _, ok := ids[w.loc.Path]; !ok {
			ids[w.loc.Path] = stringsOf(t, readFile(t, s, w.loc.Path), "_olake_id")
		}
		got := ids[w.loc.Path]
		for i := range w.n {
			row := w.loc.FirstRow + int64(i)
			if row >= int64(len(got)) {
				t.Fatalf("%s holds %d rows; row %d of a write at %d is past it", w.loc.Path, len(got), i, w.loc.FirstRow)
			}
			if want := fmt.Sprintf("id-%06d", w.start+i); got[row] != want {
				t.Fatalf("%s row %d: %s, want %s", w.loc.Path, row, got[row], want)
			}
		}
	}
}

func write(t *testing.T, w *FileWriter, p Partition, rec arrow.RecordBatch) Location {
	t.Helper()
	loc, err := w.WriteTo(context.Background(), p, rec)
	if err != nil {
		t.Fatalf("write to %s: %v", p.Key, err)
	}
	return loc
}

func closeAll(t *testing.T, w *FileWriter) []FileInfo {
	t.Helper()
	files, err := w.Close(context.Background())
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	return files
}

func TestNewDefaults(t *testing.T) {
	for kind, want := range map[Kind]int64{
		Data: 512 << 20, EqualityDelete: 64 << 20, PositionDelete: 64 << 20,
	} {
		w := New(Spec{Kind: kind})
		if w.spec.TargetSize != want || w.spec.Properties.RowGroupBytes != defaultRowGroupBytes {
			t.Errorf("%s: target %d, row group %d", kind, w.spec.TargetSize, w.spec.Properties.RowGroupBytes)
		}
	}
	if got := Kind(7).String(); got != "kind(7)" {
		t.Errorf("unknown kind prints %q", got)
	}
}

func TestLocationsInOneFile(t *testing.T) {
	s := newStore()
	w := New(dataSpec(s))
	p := Partition{Key: "day=2024-05-01", Values: []any{int32(19844)}, Path: "day=2024-05-01"}
	var ws []written
	start := 0
	for _, n := range []int{100, 250, 1, 37} {
		rec := rows(t, v1, start, n, false)
		ws = append(ws, written{loc: write(t, w, p, rec), start: start, n: n})
		rec.Release()
		start += n
	}
	for i, want := range []int64{0, 100, 350, 351} {
		if ws[i].loc.FirstRow != want || ws[i].loc.Path != ws[0].loc.Path {
			t.Errorf("write %d at %+v, want row %d of %s", i, ws[i].loc, want, ws[0].loc.Path)
		}
	}
	files := closeAll(t, w)
	if len(files) != 1 {
		t.Fatalf("%d files, want 1", len(files))
	}
	f := files[0]
	if f.Path != ws[0].loc.Path || f.Rows != 388 || f.Kind != Data || f.Partition.Key != p.Key ||
		!slices.Equal(f.Partition.Values, p.Values) || f.Bytes != int64(s.get(t, f.Path).buf.Len()) {
		t.Errorf("file info %+v", f)
	}
	if !strings.HasPrefix(f.Path, p.Path+"/") {
		t.Errorf("path %s is not under the partition path", f.Path)
	}
	checkLocations(t, s, ws)
	if w.buffered != 0 {
		t.Errorf("%d bytes buffered after close", w.buffered)
	}
}

func TestRollAtTargetSize(t *testing.T) {
	s := newStore()
	spec := dataSpec(s)
	spec.TargetSize = 24 << 10
	// Pages scaled to the tiny target, as 1 MB pages are to the 512 MB default: a file's size
	// counts its open pages before compression, so pages as large as the target would close files
	// far below it once the dictionary falls back to plain encoding.
	spec.Properties.PageSize = 2 << 10
	w := New(spec)
	p := Partition{Key: "p", Path: "p"}
	var ws []written
	for i := range 30 {
		rec := rows(t, v2, i*400, 400, true)
		ws = append(ws, written{loc: write(t, w, p, rec), start: i * 400, n: 400})
		rec.Release()
	}
	files := closeAll(t, w)
	if len(files) < 3 {
		t.Fatalf("%d files for 30 writes over a 24 KiB target", len(files))
	}
	var total int64
	for i, f := range files {
		total += f.Rows
		// A file closes on the write that takes it past the target, so only the last may be smaller.
		if i < len(files)-1 && f.Bytes < spec.TargetSize/4 {
			t.Errorf("file %d is %d bytes, far below the target", i, f.Bytes)
		}
	}
	if total != 30*400 {
		t.Errorf("%d rows in all files, want %d", total, 30*400)
	}
	// Each slice lands in one file; a new file starts at row 0.
	for i := 1; i < len(ws); i++ {
		if ws[i].loc.Path != ws[i-1].loc.Path && ws[i].loc.FirstRow != 0 {
			t.Errorf("write %d starts a file at row %d", i, ws[i].loc.FirstRow)
		}
	}
	checkLocations(t, s, ws)
}

func TestManyPartitionsOpenAtOnce(t *testing.T) {
	s := newStore()
	w := New(dataSpec(s))
	const parts = 300
	var ws []written
	start := 0
	for round := range 3 { // interleaved: every partition gets a slice each round
		for k := range parts {
			p := Partition{Key: fmt.Sprintf("k%03d", k), Values: []any{k}, Path: fmt.Sprintf("part=%03d", k)}
			n := 1 + (k+round)%7
			rec := rows(t, v1, start, n, false)
			ws = append(ws, written{loc: write(t, w, p, rec), start: start, n: n})
			rec.Release()
			start += n
		}
	}
	if len(w.open) != parts || len(s.order) != parts {
		t.Fatalf("%d open files, %d outputs; want one per partition (%d)", len(w.open), len(s.order), parts)
	}
	files := closeAll(t, w)
	if len(files) != parts {
		t.Fatalf("%d files, want %d", len(files), parts)
	}
	for i, f := range files {
		if f.Partition.Key != fmt.Sprintf("k%03d", i) || f.Partition.Values[0] != i {
			t.Errorf("file %d: partition %+v (files close in key order)", i, f.Partition)
		}
	}
	checkLocations(t, s, ws)
}

func TestBufferCapRowGroups(t *testing.T) {
	s := newStore()
	spec := dataSpec(s)
	spec.Properties.RowGroupBytes = 32 << 10
	limit := bufferRowGroups * spec.Properties.RowGroupBytes
	w := New(spec)
	var ws []written
	start := 0
	for range 3 {
		for k := range 40 {
			p := Partition{Key: fmt.Sprintf("k%02d", k), Path: fmt.Sprintf("k=%02d", k)}
			rec := rows(t, v2, start, 300, true)
			ws = append(ws, written{loc: write(t, w, p, rec), start: start, n: 300})
			rec.Release()
			start += 300
			if w.buffered > limit {
				t.Fatalf("%d bytes buffered, over the %d cap", w.buffered, limit)
			}
			var sum int64
			for _, f := range w.open {
				sum += f.parquet.Buffered()
			}
			if sum != w.buffered {
				t.Fatalf("open files hold %d bytes, the count says %d", sum, w.buffered)
			}
		}
	}
	files := closeAll(t, w)
	if len(files) != 40 {
		t.Fatalf("%d files; the cap flushes row groups, it never rolls files", len(files))
	}
	var groups int
	for _, f := range files {
		rdr, err := file.NewParquetReader(strings.NewReader(s.get(t, f.Path).buf.String()))
		if err != nil {
			t.Fatal(err)
		}
		groups += rdr.NumRowGroups()
		_ = rdr.Close()
	}
	if groups <= len(files) {
		t.Errorf("%d row groups in %d files: the cap flushed nothing early", groups, len(files))
	}
	checkLocations(t, s, ws)
}

// allNull builds n rows of s whose only value is the id.
func allNull(t testing.TB, s *arrow.Schema, start, n int) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for r := start; r < start+n; r++ {
		b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("id-%06d", r))
		for c := 1; c < s.NumFields(); c++ {
			b.Field(c).AppendNull()
		}
	}
	return b.NewRecordBatch()
}

func TestSchemaRule(t *testing.T) {
	type step struct {
		rec  func(t testing.TB, start, n int) arrow.RecordBatch
		roll bool
	}
	v1Equal := arrow.NewSchema([]arrow.Field{idField, aInt}, nil)
	for _, tc := range []struct {
		name  string
		steps []step
		cols  [][]string // each file's columns
	}{
		{"same pointer", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
		}, [][]string{{"_olake_id", "a"}}},
		{"equal schema, other pointer", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1Equal, s, n, false) }, false},
		}, [][]string{{"_olake_id", "a"}}},
		{"added column all null: projected", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v2, s, n, false) }, false},
		}, [][]string{{"_olake_id", "a"}}},
		{"added and widened columns all null: projected", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return allNull(t, v3, s, n) }, false},
		}, [][]string{{"_olake_id", "a"}}},
		{"added column with values: rolls", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v2, s, n, true) }, true},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v2, s, n, false) }, false},
		}, [][]string{{"_olake_id", "a"}, {"_olake_id", "a", "b"}}},
		{"widened column with values: rolls", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v2, s, n, true) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v3, s, n, true) }, true},
		}, [][]string{{"_olake_id", "a", "b"}, {"_olake_id", "a", "b"}}},
		{"column missing from the slice: rolls", []step{
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v2, s, n, true) }, false},
			{func(t testing.TB, s, n int) arrow.RecordBatch { return rows(t, v1, s, n, false) }, true},
		}, [][]string{{"_olake_id", "a", "b"}, {"_olake_id", "a"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore()
			w := New(dataSpec(s))
			p := Partition{Key: "p", Path: "p"}
			var ws []written
			for i, st := range tc.steps {
				rec := st.rec(t, i*50, 50)
				ws = append(ws, written{loc: write(t, w, p, rec), start: i * 50, n: 50})
				rec.Release()
				if i > 0 {
					rolled := ws[i].loc.Path != ws[i-1].loc.Path
					if rolled != st.roll {
						t.Fatalf("step %d: rolled %v, want %v", i, rolled, st.roll)
					}
				}
			}
			files := closeAll(t, w)
			if len(files) != len(tc.cols) {
				t.Fatalf("%d files, want %d", len(files), len(tc.cols))
			}
			for i, f := range files {
				tbl := readFile(t, s, f.Path)
				if got := fieldNames(tbl.Schema()); !slices.Equal(got, tc.cols[i]) {
					t.Errorf("file %d columns %v, want %v", i, got, tc.cols[i])
				}
			}
			checkLocations(t, s, ws)
		})
	}
}

func TestSchemaRuleIsPerFile(t *testing.T) {
	// One partition's slice with values in a new column rolls that partition's file only; another
	// partition's slices with the column all null keep writing into its old file.
	s := newStore()
	w := New(dataSpec(s))
	p, q := Partition{Key: "p", Path: "p"}, Partition{Key: "q", Path: "q"}
	var ws []written
	add := func(part Partition, rec arrow.RecordBatch, start int) Location {
		loc := write(t, w, part, rec)
		ws = append(ws, written{loc: loc, start: start, n: int(rec.NumRows())})
		rec.Release()
		return loc
	}
	p0 := add(p, rows(t, v1, 0, 10, false), 0)
	q0 := add(q, rows(t, v1, 10, 10, false), 10)
	p1 := add(p, rows(t, v2, 20, 10, true), 20)
	q1 := add(q, rows(t, v2, 30, 10, false), 30)
	if p1.Path == p0.Path {
		t.Error("p did not roll for values in a new column")
	}
	if q1.Path != q0.Path || q1.FirstRow != 10 {
		t.Errorf("q rolled for an all-null new column: %+v after %+v", q1, q0)
	}
	if files := closeAll(t, w); len(files) != 3 {
		t.Errorf("%d files, want 3", len(files))
	}
	checkLocations(t, s, ws)
}

// positions makes n positions over paths in random order.
func positions(r *rand.Rand, paths []string, n int) []Position {
	out := make([]Position, n)
	for i := range out {
		out[i] = Position{Path: paths[r.IntN(len(paths))], Row: r.Int64N(1_000_000)}
	}
	return out
}

func posSpec(s *store) Spec {
	return Spec{Kind: PositionDelete, Properties: IcebergFileProperties(), NewOutput: s.newOutput, PositionSchema: posSchema}
}

// readPositions reads a position-delete file back and checks it is sorted by (file_path, pos).
func readPositions(t *testing.T, s *store, path string) []Position {
	t.Helper()
	tbl := readFile(t, s, path)
	paths, pos := stringsOf(t, tbl, "file_path"), int64sOf(t, tbl, "pos")
	out := make([]Position, len(paths))
	for i := range out {
		out[i] = Position{Path: paths[i], Row: pos[i]}
	}
	if !slices.IsSortedFunc(out, comparePosition) {
		t.Fatalf("%s is not sorted by (file_path, pos)", path)
	}
	return out
}

func comparePosition(a, b Position) int {
	if c := strings.Compare(a.Path, b.Path); c != 0 {
		return c
	}
	return int(a.Row - b.Row)
}

func TestPositionDeletesSortedPerFile(t *testing.T) {
	// A file is sorted as a whole, not batch by batch: Iceberg requires (file_path, pos) order.
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // deterministic test data
	s := newStore()
	w := New(posSpec(s))
	ctx := context.Background()
	dataFiles := []string{"s3://b/t/data/p=2/f-9.parquet", "s3://b/t/data/p=1/f-3.parquet", "s3://b/t/data/p=1/f-1.parquet"}
	want := map[string][]Position{}
	for _, part := range []Partition{{Key: "p=2", Path: "p=2"}, {Key: "p=1", Path: "p=1"}} {
		for range 5 { // five batches per partition
			batch := positions(r, dataFiles, 2000)
			if err := w.WritePositions(ctx, part, batch); err != nil {
				t.Fatal(err)
			}
			want[part.Key] = append(want[part.Key], batch...)
		}
	}
	if len(s.order) != 0 {
		t.Fatalf("%d files written before Close; positions wait for their whole file", len(s.order))
	}
	files := closeAll(t, w)
	if len(files) != 2 {
		t.Fatalf("%d files, want one per partition", len(files))
	}
	for _, f := range files {
		got := readPositions(t, s, f.Path)
		exp := slices.Clone(want[f.Partition.Key])
		slices.SortFunc(exp, comparePosition)
		if !slices.Equal(got, exp) {
			t.Errorf("%s: positions differ from what was written", f.Path)
		}
		if f.Kind != PositionDelete || f.Rows != int64(len(exp)) {
			t.Errorf("file info %+v", f)
		}
	}
	if files[0].Partition.Key != "p=1" {
		t.Errorf("buffers close in key order: first %s", files[0].Partition.Key)
	}
}

func TestPositionsAtTargetSize(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // deterministic test data
	s := newStore()
	spec := posSpec(s)
	spec.TargetSize = 100 * positionBytes // 100 positions, counted in memory
	w := New(spec)
	ctx := context.Background()
	part := Partition{Key: "p", Path: "p"}
	paths := []string{"a", "b", "c"}
	if err := w.WritePositions(ctx, part, positions(r, paths, 60)); err != nil {
		t.Fatal(err)
	}
	if len(s.order) != 0 {
		t.Fatal("a file was written below the target")
	}
	if err := w.WritePositions(ctx, part, positions(r, paths, 70)); err != nil {
		t.Fatal(err)
	}
	if len(s.order) != 1 || w.buffered != 0 {
		t.Fatalf("%d files, %d bytes buffered; the buffer reached the target and should be a file", len(s.order), w.buffered)
	}
	if err := w.WritePositions(ctx, part, positions(r, paths, 10)); err != nil {
		t.Fatal(err)
	}
	files := closeAll(t, w)
	if len(files) != 2 || files[0].Rows != 130 || files[1].Rows != 10 {
		t.Fatalf("files %+v", files)
	}
	for _, f := range files {
		readPositions(t, s, f.Path)
	}
}

func TestPositionsBufferCap(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6)) //nolint:gosec // deterministic test data
	s := newStore()
	spec := posSpec(s)
	spec.Properties.RowGroupBytes = 25 * positionBytes // cap: 4 × 25 = 100 positions over all partitions
	limit := bufferRowGroups * spec.Properties.RowGroupBytes
	w := New(spec)
	ctx := context.Background()
	total := map[string]int{}
	for round := range 6 {
		for k := range 8 {
			part := Partition{Key: fmt.Sprintf("p%d", k), Path: fmt.Sprintf("p%d", k)}
			n := 5 + (k*3+round)%9
			if err := w.WritePositions(ctx, part, positions(r, []string{"x", "y"}, n)); err != nil {
				t.Fatal(err)
			}
			total[part.Key] += n
			if w.buffered > limit {
				t.Fatalf("%d bytes buffered, over the %d cap", w.buffered, limit)
			}
		}
	}
	if len(s.order) == 0 {
		t.Fatal("no buffer was written early")
	}
	files := closeAll(t, w)
	got := map[string]int{}
	for _, f := range files {
		got[f.Partition.Key] += len(readPositions(t, s, f.Path))
	}
	for key, n := range total {
		if got[key] != n {
			t.Errorf("%s: %d positions in files, %d written", key, got[key], n)
		}
	}
}

func TestFlush(t *testing.T) {
	s := newStore()
	w := New(dataSpec(s))
	p, q := Partition{Key: "p", Path: "p"}, Partition{Key: "q", Path: "q"}
	var ws []written
	add := func(part Partition, start, n int) Location {
		rec := rows(t, v1, start, n, false)
		defer rec.Release()
		loc := write(t, w, part, rec)
		ws = append(ws, written{loc: loc, start: start, n: n})
		return loc
	}
	p0 := add(p, 0, 20)
	q0 := add(q, 20, 20)
	if err := w.Flush(context.Background(), []string{p0.Path, "not/an/open/file.parquet"}); err != nil {
		t.Fatal(err)
	}
	if out := s.get(t, p0.Path); !out.closed {
		t.Fatal("the flushed file is not closed")
	}
	if out := s.get(t, q0.Path); out.closed {
		t.Fatal("a file that was not named was closed")
	}
	if err := w.Flush(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	p1 := add(p, 40, 20)
	if p1.Path == p0.Path || p1.FirstRow != 0 {
		t.Errorf("after the flush p wrote to %+v", p1)
	}
	if q1 := add(q, 60, 5); q1.Path != q0.Path || q1.FirstRow != 20 {
		t.Errorf("q moved to %+v", q1)
	}
	files := closeAll(t, w)
	if len(files) != 3 || files[0].Path != p0.Path {
		t.Fatalf("files %+v; the flushed one comes first", files)
	}
	checkLocations(t, s, ws)
}

func TestAbortRemovesLocalFiles(t *testing.T) {
	dir := t.TempDir()
	spec := Spec{Kind: Data, Properties: ParquetFileProperties()}
	spec.NewOutput = func(_ context.Context, p Partition, _ Kind) (string, Output, error) {
		out, err := CreateLocalFile(filepath.Join(dir, p.Path, "f.parquet"))
		if err != nil {
			return "", nil, err
		}
		return out.Path(), out, nil
	}
	w := New(spec)
	nullable := arrow.NewSchema([]arrow.Field{{Name: "_olake_id", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	var paths []string
	for k := range 3 {
		p := Partition{Key: fmt.Sprint(k), Path: fmt.Sprintf("k=%d", k)}
		rec := rows(t, nullable, k*10, 10, false)
		paths = append(paths, write(t, w, p, rec).Path)
		rec.Release()
	}
	if err := w.Flush(context.Background(), paths[:1]); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Abort runs after a cancel too
	done := w.Abort(ctx)
	if len(done) != 1 || done[0].Path != paths[0] {
		t.Fatalf("abort returned %+v, want the flushed file only", done)
	}
	if _, err := os.Stat(paths[0]); err != nil {
		t.Errorf("the closed file was deleted: %v", err)
	}
	for _, path := range paths[1:] {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("open file %s still exists after abort: %v", path, err)
		}
	}
	if again := w.Abort(context.Background()); len(again) != 1 || w.buffered != 0 || len(w.open) != 0 {
		t.Errorf("second abort: %+v, buffered %d, open %d", again, w.buffered, len(w.open))
	}
}

func TestAbortDropsPositionBuffers(t *testing.T) {
	s := newStore()
	w := New(posSpec(s))
	if err := w.WritePositions(context.Background(), Partition{Key: "p"}, []Position{{Path: "a", Row: 1}}); err != nil {
		t.Fatal(err)
	}
	if done := w.Abort(context.Background()); len(done) != 0 || w.buffered != 0 {
		t.Errorf("abort: %+v, buffered %d", done, w.buffered)
	}
	if files := closeAll(t, w); len(files) != 0 || len(s.order) != 0 {
		t.Errorf("close after abort wrote %d files", len(s.order))
	}
}

func TestOutputErrors(t *testing.T) {
	ctx := context.Background()
	p := Partition{Key: "p", Path: "p"}

	t.Run("open", func(t *testing.T) {
		s := newStore()
		s.openErr = errInjected
		rec := rows(t, v1, 0, 5, false)
		defer rec.Release()
		if _, err := New(dataSpec(s)).WriteTo(ctx, p, rec); !errors.Is(err, errInjected) {
			t.Errorf("got %v", err)
		}
		spec := dataSpec(s)
		spec.NewOutput = nil
		if _, err := New(spec).WriteTo(ctx, p, rec); err == nil {
			t.Error("no error without NewOutput")
		}
	})

	t.Run("start", func(t *testing.T) {
		s := newStore()
		s.failAfter = 2 // the magic bytes don't fit
		rec := rows(t, v1, 0, 5, false)
		defer rec.Release()
		w := New(dataSpec(s))
		if _, err := w.WriteTo(ctx, p, rec); !errors.Is(err, errInjected) {
			t.Fatalf("got %v", err)
		}
		if out := s.get(t, s.order[0]); !out.aborted {
			t.Error("output not aborted")
		}
		if len(w.open) != 0 {
			t.Error("a file that failed to start is open")
		}
	})

	t.Run("close", func(t *testing.T) {
		s := newStore()
		s.failAfter = 64
		w := New(dataSpec(s))
		rec := rows(t, v1, 0, 50, false)
		defer rec.Release()
		write(t, w, p, rec)
		write(t, w, Partition{Key: "q", Path: "q"}, rec)
		if _, err := w.Close(ctx); !errors.Is(err, errInjected) {
			t.Fatalf("got %v", err)
		}
		// The failed file's rows are lost: no later call may succeed without them.
		if _, err := w.Close(ctx); !errors.Is(err, errInjected) {
			t.Errorf("second close: got %v", err)
		}
		if _, err := w.WriteTo(ctx, p, rec); !errors.Is(err, errInjected) {
			t.Errorf("write after the failure: got %v", err)
		}
		if err := w.Flush(ctx, []string{"x"}); !errors.Is(err, errInjected) {
			t.Errorf("flush after the failure: got %v", err)
		}
		w.Abort(ctx)
		for _, path := range s.order {
			if out := s.get(t, path); !out.aborted || out.closed {
				t.Errorf("%s: aborted %v, closed %v", path, out.aborted, out.closed)
			}
		}
	})

	t.Run("output close", func(t *testing.T) {
		s := newStore()
		s.closeErr = errInjected
		w := New(dataSpec(s))
		rec := rows(t, v1, 0, 5, false)
		defer rec.Release()
		write(t, w, p, rec)
		if _, err := w.Close(ctx); !errors.Is(err, errInjected) {
			t.Errorf("got %v", err)
		}
	})

	t.Run("row group flush under the cap", func(t *testing.T) {
		rec := rows(t, v2, 0, 400, true)
		defer rec.Release()
		// Calibrate: a row-group size twice one slice's buffer, so no file closes a row group on
		// its own and only the cap over ten partitions flushes one.
		probe := New(dataSpec(newStore()))
		write(t, probe, p, rec)
		slice := probe.buffered
		probe.Abort(ctx)

		s := newStore()
		s.failAfter = 64
		spec := dataSpec(s)
		spec.Properties.RowGroupBytes = 2 * slice
		w := New(spec)
		var err error
		k := 0
		for ; k < 10 && err == nil; k++ {
			_, err = w.WriteTo(ctx, Partition{Key: fmt.Sprint(k)}, rec)
		}
		if !errors.Is(err, errInjected) || k <= bufferRowGroups*2 {
			t.Errorf("write %d: got %v, want the cap's flush to fail once over 4 row groups", k, err)
		}
	})

	t.Run("position file row group", func(t *testing.T) {
		s := newStore()
		s.failAfter = 64
		spec := posSpec(s)
		spec.Properties.RowGroupBytes = 1 << 10 // the cap writes the buffer at once; its first row group fails
		w := New(spec)
		err := w.WritePositions(ctx, p, positions(rand.New(rand.NewPCG(9, 10)), []string{"a", "b"}, 500)) //nolint:gosec // deterministic test data
		if !errors.Is(err, errInjected) {
			t.Fatalf("got %v", err)
		}
		if len(w.open) != 0 || len(w.positions) != 0 || w.buffered != 0 {
			t.Errorf("open %d, buffers %d, buffered %d after the failure", len(w.open), len(w.positions), w.buffered)
		}
		if err := w.WritePositions(ctx, p, []Position{{Path: "a"}}); !errors.Is(err, errInjected) {
			t.Errorf("positions after the failure: got %v", err)
		}
		if _, err := w.Close(ctx); !errors.Is(err, errInjected) {
			t.Errorf("close after the failure: got %v", err)
		}
		if out := s.get(t, s.order[0]); !out.aborted {
			t.Error("the failed position file's output was not aborted")
		}
	})

	t.Run("position file", func(t *testing.T) {
		s := newStore()
		s.failAfter = 64
		w := New(posSpec(s))
		r := rand.New(rand.NewPCG(7, 8)) //nolint:gosec // deterministic test data
		if err := w.WritePositions(ctx, p, positions(r, []string{"a"}, 500)); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Close(ctx); !errors.Is(err, errInjected) {
			t.Errorf("got %v", err)
		}
		if len(w.open) != 0 {
			t.Error("a failed position file stays open")
		}
	})
}

func TestKindChecks(t *testing.T) {
	s := newStore()
	ctx := context.Background()
	rec := rows(t, v1, 0, 1, false)
	defer rec.Release()
	if _, err := New(posSpec(s)).WriteTo(ctx, Partition{}, rec); err == nil {
		t.Error("a record was written to a position-delete FileWriter")
	}
	if err := New(dataSpec(s)).WritePositions(ctx, Partition{}, []Position{{Path: "a"}}); err == nil {
		t.Error("positions were written to a data FileWriter")
	}
	spec := posSpec(s)
	spec.PositionSchema = v1
	w := New(spec)
	if err := w.WritePositions(ctx, Partition{}, []Position{{Path: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Close(ctx); err == nil {
		t.Error("positions were written with a schema that isn't (file_path, pos)")
	}
	if err := New(posSpec(s)).WritePositions(ctx, Partition{}, nil); err != nil {
		t.Errorf("no positions: %v", err)
	}
}

func TestEmptyWritesAndFiles(t *testing.T) {
	s := newStore()
	w := New(dataSpec(s))
	ctx := context.Background()
	p := Partition{Key: "p", Path: "p"}
	empty := rows(t, v1, 0, 0, false)
	defer empty.Release()
	if loc, err := w.WriteTo(ctx, p, empty); err != nil || loc != (Location{}) || len(s.order) != 0 {
		t.Fatalf("empty record: %+v, %v, %d outputs", loc, err, len(s.order))
	}

	// A refused write fails the FileWriter: its file is dropped and Close returns the error.
	b := array.NewRecordBuilder(memory.DefaultAllocator, v1)
	defer b.Release()
	b.Field(0).AppendNull() // _olake_id is required
	b.Field(1).AppendNull()
	bad := b.NewRecordBatch()
	defer bad.Release()
	_, err := w.WriteTo(ctx, p, bad)
	if err == nil {
		t.Fatal("a null in a required column was written")
	}
	if _, closeErr := w.Close(ctx); !errors.Is(closeErr, err) {
		t.Errorf("close after the refused write: got %v, want %v", closeErr, err)
	}
	if out := s.get(t, s.order[0]); !out.aborted || out.closed {
		t.Errorf("dropped file: aborted %v, closed %v", out.aborted, out.closed)
	}
}

func TestEqualityDeleteFiles(t *testing.T) {
	s := newStore()
	eqSchema := arrow.NewSchema([]arrow.Field{idField}, nil)
	props := IcebergFileProperties()
	props.KeyValue = map[string]string{"iceberg.schema": "{}", "delete-type": "equality", "delete-field-ids": "1"}
	w := New(Spec{Kind: EqualityDelete, Properties: props, NewOutput: s.newOutput})
	p := Partition{Key: "p", Path: "p"}
	rec := rows(t, eqSchema, 0, 30, false)
	defer rec.Release()
	write(t, w, p, rec)
	files := closeAll(t, w)
	if len(files) != 1 || files[0].Kind != EqualityDelete || files[0].Rows != 30 {
		t.Fatalf("files %+v", files)
	}
	rdr, err := file.NewParquetReader(strings.NewReader(s.get(t, files[0].Path).buf.String()))
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close()
	if v := rdr.MetaData().KeyValueMetadata().FindValue("delete-type"); v == nil || *v != "equality" {
		t.Errorf("delete-type %v", v)
	}
	if got := stringsOf(t, readFile(t, s, files[0].Path), "_olake_id"); len(got) != 30 || got[29] != "id-000029" {
		t.Errorf("ids %v", got)
	}
}

func TestCloseAllAbortAll(t *testing.T) {
	ctx := context.Background()
	s := newStore()
	data, eq := New(dataSpec(s)), New(Spec{Kind: EqualityDelete, Properties: IcebergFileProperties(), NewOutput: s.newOutput})
	rec := rows(t, v1, 0, 3, false)
	defer rec.Release()
	write(t, data, Partition{Key: "p", Path: "p"}, rec)
	eqRec := rows(t, arrow.NewSchema([]arrow.Field{idField}, nil), 0, 3, false)
	defer eqRec.Release()
	write(t, eq, Partition{Key: "p", Path: "p"}, eqRec)
	files, err := CloseAll(ctx, data, nil, eq)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || files[0].Kind != Data || files[1].Kind != EqualityDelete {
		t.Errorf("files %+v", files)
	}
	AbortAll(ctx, nil, data, eq)

	bad := newStore()
	bad.closeErr = errInjected
	failing := New(dataSpec(bad))
	write(t, failing, Partition{Key: "p"}, rec)
	if _, err := CloseAll(ctx, failing, data); !errors.Is(err, errInjected) {
		t.Errorf("got %v", err)
	}
}

func TestConcurrentFileWriters(t *testing.T) {
	// One FileWriter per goroutine, as each engine Writer has its own; run with -race.
	wide := make([]arrow.Field, 0, 13)
	wide = append(wide, idField)
	for c := range 12 {
		wide = append(wide, withID(arrow.Field{Name: fmt.Sprintf("c%02d", c), Type: arrow.PrimitiveTypes.Int64, Nullable: true}, c+2))
	}
	sch := arrow.NewSchema(wide, nil)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	stores := make([]*store, len(errs))
	for g := range errs {
		stores[g] = newStore()
		wg.Go(func() {
			w := New(dataSpec(stores[g]))
			for i := range 6 {
				b := array.NewRecordBuilder(memory.DefaultAllocator, sch)
				for r := range 3000 {
					b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("id-%06d", i*3000+r))
					for c := 1; c < sch.NumFields(); c++ {
						b.Field(c).(*array.Int64Builder).Append(int64(r * c))
					}
				}
				rec := b.NewRecordBatch()
				b.Release()
				_, err := w.WriteTo(context.Background(), Partition{Key: fmt.Sprint(i % 2)}, rec)
				rec.Release()
				if err != nil {
					errs[g] = err
					return
				}
			}
			files, err := w.Close(context.Background())
			if err == nil && len(files) != 2 {
				err = fmt.Errorf("%d files", len(files))
			}
			errs[g] = err
		})
	}
	wg.Wait()
	for g, err := range errs {
		if err != nil {
			t.Errorf("writer %d: %v", g, err)
		}
	}
	for _, s := range stores {
		for _, path := range s.order {
			if tbl := readFile(t, s, path); tbl.NumRows() != 9000 {
				t.Errorf("%s holds %d rows", base(path), tbl.NumRows())
			}
		}
	}
}

func TestProject(t *testing.T) {
	aOtherID := withID(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}, 9)
	aRequired := withID(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32}, 2)
	for _, tc := range []struct {
		name string
		rec  func(t testing.TB) arrow.RecordBatch
		file *arrow.Schema
		ok   bool
	}{
		{"same fields", func(t testing.TB) arrow.RecordBatch { return rows(t, v1, 0, 9, false) }, v1, true},
		{"extra column all null", func(t testing.TB) arrow.RecordBatch { return rows(t, v2, 0, 9, false) }, v1, true},
		{"extra column with values", func(t testing.TB) arrow.RecordBatch { return rows(t, v2, 0, 9, true) }, v1, false},
		{"wider column all null", func(t testing.TB) arrow.RecordBatch { return allNull(t, v3, 0, 9) }, v2, true},
		{"wider column with values", func(t testing.TB) arrow.RecordBatch { return rows(t, v3, 0, 9, false) }, v2, false},
		{"narrower column all null", func(t testing.TB) arrow.RecordBatch { return allNull(t, v2, 0, 9) }, v3, true},
		{"column missing from the slice", func(t testing.TB) arrow.RecordBatch { return rows(t, v1, 0, 9, false) }, v2, false},
		{"other field ID with values", func(t testing.TB) arrow.RecordBatch { return rows(t, v1, 0, 9, false) },
			arrow.NewSchema([]arrow.Field{idField, aOtherID}, nil), false},
		{"other field ID all null", func(t testing.TB) arrow.RecordBatch { return allNull(t, v1, 0, 9) },
			arrow.NewSchema([]arrow.Field{idField, aOtherID}, nil), true},
		{"required in the file, all null in the slice", func(t testing.TB) arrow.RecordBatch { return allNull(t, v1, 0, 9) },
			arrow.NewSchema([]arrow.Field{idField, aRequired}, nil), false},
		{"duplicate column in the slice", func(t testing.TB) arrow.RecordBatch {
			return rows(t, arrow.NewSchema([]arrow.Field{idField, aInt, aInt}, nil), 0, 9, false)
		}, v1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.rec(t)
			defer rec.Release()
			out, ok := fitToFileSchema(rec, tc.file)
			if ok != tc.ok {
				t.Fatalf("ok %v, want %v", ok, tc.ok)
			}
			if !ok {
				return
			}
			defer out.Release()
			if out.Schema() != tc.file || out.NumRows() != rec.NumRows() {
				t.Fatalf("schema %v, rows %d", out.Schema(), out.NumRows())
			}
			for j, f := range tc.file.Fields() {
				col := out.Column(j)
				in := rec.Column(rec.Schema().FieldIndices(f.Name)[0])
				if rec.Schema().Field(rec.Schema().FieldIndices(f.Name)[0]).Equal(f) {
					if col.Data() != in.Data() {
						t.Errorf("%s was copied; a matching column is taken as it is", f.Name)
					}
					continue
				}
				if col.NullN() != col.Len() || !arrow.TypeEqual(col.DataType(), f.Type) {
					t.Errorf("%s: %s with %d nulls, want all-null %s", f.Name, col.DataType(), col.NullN(), f.Type)
				}
			}
		})
	}
}

func TestProjectSlice(t *testing.T) {
	// A sliced record: nulls are counted in the slice only.
	b := array.NewRecordBuilder(memory.DefaultAllocator, v2)
	defer b.Release()
	for r := range int32(10) {
		b.Field(0).(*array.StringBuilder).Append("id")
		b.Field(1).(*array.Int32Builder).Append(r)
		if r < 5 {
			b.Field(2).(*array.StringBuilder).Append("v")
		} else {
			b.Field(2).AppendNull()
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	tail := rec.NewSlice(5, 10)
	defer tail.Release()
	out, ok := fitToFileSchema(tail, v1)
	if !ok {
		t.Fatal("the slice's b is all null, yet it was not projected")
	}
	defer out.Release()
	if out.Column(1).(*array.Int32).Value(0) != 5 {
		t.Errorf("a starts at %d", out.Column(1).(*array.Int32).Value(0))
	}
	if _, ok := fitToFileSchema(rec, v1); ok {
		t.Error("the whole record has values in b, yet it was projected")
	}
}

// sliceRow is the record row of slice row i.
func sliceRow(s Slice, i int) int {
	if s.Rows == nil {
		return i
	}
	return int(s.Rows[i])
}

// intKeys partitions rows by the int64 column 0; a negative value fails its partition.
type intKeys struct {
	col   *array.Int64
	calls int // Partition calls
}

func (k *intKeys) Key(b []byte, row int) ([]byte, bool) {
	if row > 0 && k.col.Value(row) == k.col.Value(row-1) {
		return b, true
	}
	return strconv.AppendInt(b, k.col.Value(row), 10), false
}

func (k *intKeys) Partition(row int, key string) (Partition, error) {
	k.calls++
	if k.col.Value(row) < 0 {
		return Partition{}, fmt.Errorf("bad partition %s", key)
	}
	return Partition{Key: key, Path: "p=" + key}, nil
}

// splitRecord is a record of p (the partition) and id ("r<row>"), one row per value of ps.
func splitRecord(mem memory.Allocator, ps []int64) arrow.RecordBatch {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "p", Type: arrow.PrimitiveTypes.Int64},
		{Name: "id", Type: arrow.BinaryTypes.String},
	}, nil)
	b := array.NewRecordBuilder(mem, s)
	defer b.Release()
	for i, p := range ps {
		b.Field(0).(*array.Int64Builder).Append(p)
		b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("r%d", i))
	}
	return b.NewRecordBatch()
}

// wantSplit is the reference split: one row list per partition, partitions in first-seen order.
func wantSplit(ps []int64) (keys []string, rows [][]int32) {
	index := map[int64]int{}
	for i, p := range ps {
		g, ok := index[p]
		if !ok {
			g = len(keys)
			index[p] = g
			keys = append(keys, strconv.FormatInt(p, 10))
			rows = append(rows, nil)
		}
		rows[g] = append(rows[g], int32(i))
	}
	return keys, rows
}

// checkSplit checks parts against the reference: partitions, the record row of each slice row,
// and each slice row's values.
func checkSplit(t *testing.T, rec arrow.RecordBatch, ps []int64, parts []Slice) {
	t.Helper()
	keys, rows := wantSplit(ps)
	if len(parts) != len(keys) {
		t.Fatalf("got %d partitions, want %d", len(parts), len(keys))
	}
	ids := rec.Column(1).(*array.String)
	for g, s := range parts {
		if s.Partition.Key != keys[g] || s.Partition.Path != "p="+keys[g] {
			t.Fatalf("partition %d is %+v, want key %s", g, s.Partition, keys[g])
		}
		if s.Record.Schema() != rec.Schema() {
			t.Fatalf("partition %d has another schema", g)
		}
		if int(s.Record.NumRows()) != len(rows[g]) {
			t.Fatalf("partition %d has %d rows, want %d", g, s.Record.NumRows(), len(rows[g]))
		}
		gotIDs := s.Record.Column(1).(*array.String)
		gotPs := s.Record.Column(0).(*array.Int64)
		for j, want := range rows[g] {
			if sliceRow(s, j) != int(want) {
				t.Fatalf("partition %d row %d maps to %d, want %d", g, j, sliceRow(s, j), want)
			}
			if gotIDs.Value(j) != ids.Value(int(want)) || gotPs.Value(j) != ps[want] {
				t.Fatalf("partition %d row %d is %s, want %s", g, j, gotIDs.Value(j), ids.Value(int(want)))
			}
		}
	}
}

func TestSplit(t *testing.T) {
	cases := []struct {
		name   string
		ps     []int64
		whole  bool // one slice: the record itself
		shared bool // every slice is a zero-copy slice of the record
	}{
		{name: "one row", ps: []int64{4}, whole: true},
		{name: "one partition", ps: []int64{1, 1, 1}, whole: true},
		{name: "contiguous", ps: []int64{1, 1, 2, 2, 3}, shared: true},
		{name: "one row each", ps: []int64{3, 1, 2}, shared: true},
		{name: "interleaved", ps: []int64{1, 2, 1, 3, 2}},
		{name: "back to the first", ps: []int64{5, 5, 7, 5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			rec := splitRecord(mem, tc.ps)
			defer rec.Release()
			keys := &intKeys{col: rec.Column(0).(*array.Int64)}
			parts, err := Split(compute.WithAllocator(context.Background(), mem), rec, keys)
			if err != nil {
				t.Fatal(err)
			}
			defer ReleaseSlices(parts)
			checkSplit(t, rec, tc.ps, parts)
			if keys.calls != len(parts) {
				t.Fatalf("Partition called %d times for %d partitions", keys.calls, len(parts))
			}
			if tc.whole && (parts[0].Record != rec || parts[0].Rows != nil) {
				t.Fatal("one partition: want the record itself, no rows")
			}
			for _, s := range parts {
				shared := s.Record.Column(1).Data().Buffers()[2] == rec.Column(1).Data().Buffers()[2]
				if shared != (tc.whole || tc.shared) {
					t.Fatalf("partition %s shares the record's buffers: %v", s.Partition.Key, shared)
				}
			}
		})
	}
}

func TestSplitRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12)) //nolint:gosec // deterministic test data
	for range 50 {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		ps := make([]int64, 1+r.IntN(500))
		k := 1 + r.IntN(20)
		for i := range ps {
			if i > 0 && r.IntN(4) > 0 {
				ps[i] = ps[i-1] // runs, as real records have
			} else {
				ps[i] = int64(r.IntN(k))
			}
		}
		rec := splitRecord(mem, ps)
		parts, err := Split(compute.WithAllocator(context.Background(), mem), rec, &intKeys{col: rec.Column(0).(*array.Int64)})
		if err != nil {
			t.Fatal(err)
		}
		checkSplit(t, rec, ps, parts)
		ReleaseSlices(parts)
		rec.Release()
		mem.AssertSize(t, 0)
	}
}

func TestSplitEmptyAndErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	empty := splitRecord(mem, nil)
	defer empty.Release()
	parts, err := Split(ctx, empty, &intKeys{col: empty.Column(0).(*array.Int64)})
	if err != nil || parts != nil {
		t.Fatalf("no rows: got %v, %v; want no slice", parts, err)
	}

	for _, ps := range [][]int64{{-1, 1}, {1, 2, -1}, {1, -1, 1}} {
		rec := splitRecord(mem, ps)
		parts, err := Split(ctx, rec, &intKeys{col: rec.Column(0).(*array.Int64)})
		if err == nil || parts != nil {
			t.Fatalf("%v: got %v, %v; want the Partition error", ps, parts, err)
		}
		rec.Release()
	}
}

// intPartitioner partitions a record by its first column.
type intPartitioner struct{}

func (intPartitioner) Split(ctx context.Context, record arrow.RecordBatch) ([]Slice, error) {
	return Split(ctx, record, &intKeys{col: record.Column(0).(*array.Int64)})
}

// TestWrite checks that Write splits a record, fits each partition's rows with Project and reports
// where every record row went.
func TestWrite(t *testing.T) {
	for _, project := range []bool{false, true} {
		t.Run(fmt.Sprintf("project=%t", project), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)
			files := newStore()
			spec := dataSpec(files)
			spec.Partitioner = intPartitioner{}
			wantColumns := int64(2)
			if project {
				idOnly := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.BinaryTypes.String}}, nil)
				wantColumns = 1
				spec.Project = func(record arrow.RecordBatch) (arrow.RecordBatch, error) {
					return array.NewRecordBatch(idOnly, []arrow.Array{record.Column(1)}, record.NumRows()), nil
				}
			}
			writer := New(spec)
			rowsIn := map[string]int64{} // partition key → rows written so far
			for _, partitionValues := range [][]int64{{1, 2, 1, 3, 2}, {2, 2}, {}, {3, 1}} {
				record := splitRecord(mem, partitionValues)
				written, err := writer.Write(ctx, record)
				record.Release()
				if err != nil {
					t.Fatal(err)
				}
				seen := make([]bool, len(partitionValues))
				for _, part := range written {
					if part.Path == "" || part.FirstRow != rowsIn[part.Partition.Key] {
						t.Fatalf("partition %s went to %+v, want row %d", part.Partition.Key, part.Location, rowsIn[part.Partition.Key])
					}
					for partitionRow := range int(part.RowCount) {
						recordRow := part.RecordRow(partitionRow)
						if seen[recordRow] || fmt.Sprint(partitionValues[recordRow]) != part.Partition.Key {
							t.Fatalf("record row %d reported in partition %s", recordRow, part.Partition.Key)
						}
						seen[recordRow] = true
					}
					rowsIn[part.Partition.Key] += part.RowCount
				}
				if slices.Contains(seen, false) {
					t.Fatalf("rows not reported: %v", seen)
				}
			}
			closed, err := writer.Close(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(closed) != 3 {
				t.Fatalf("got %d files, want one per partition", len(closed))
			}
			for _, file := range closed {
				stored := readFile(t, files, file.Path)
				if stored.NumRows() != rowsIn[file.Partition.Key] || stored.NumCols() != wantColumns {
					t.Fatalf("partition %s holds %d rows of %d columns, want %d of %d", file.Partition.Key,
						stored.NumRows(), stored.NumCols(), rowsIn[file.Partition.Key], wantColumns)
				}
			}
		})
	}
}

func TestWriteErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	record := splitRecord(mem, []int64{1, 2})
	defer record.Release()
	if _, err := New(dataSpec(newStore())).Write(ctx, record); err == nil {
		t.Error("no error without a Partitioner")
	}
	spec := dataSpec(newStore())
	spec.Partitioner = intPartitioner{}
	bad := splitRecord(mem, []int64{1, -1})
	defer bad.Release()
	if _, err := New(spec).Write(ctx, bad); err == nil {
		t.Error("no error for a row the partition rule refuses")
	}
	spec.Project = func(arrow.RecordBatch) (arrow.RecordBatch, error) { return nil, errInjected }
	if _, err := New(spec).Write(ctx, record); !errors.Is(err, errInjected) {
		t.Errorf("got %v, want Project's error", err)
	}
}
