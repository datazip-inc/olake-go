package parquet

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/parquet/azure"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// ---- object stores -----------------------------------------------------------------------------

// testStore is a bucket of a test's own on MinIO or Azurite.
type testStore struct {
	*destinationtest.Bucket
	kind string // as storeKind names it
}

// onEachStore runs test in a bucket on MinIO and in one on Azurite.
func onEachStore(t *testing.T, name string, test func(t *testing.T, store *testStore)) {
	t.Helper()
	for kind, newBucket := range map[string]func(testing.TB) *destinationtest.Bucket{
		"s3": destinationtest.NewS3Bucket, "azure": destinationtest.NewAzureContainer,
	} {
		t.Run(strings.TrimPrefix(name+", "+kind, ", "), func(t *testing.T) {
			t.Parallel()
			test(t, &testStore{Bucket: newBucket(t), kind: kind})
		})
	}
}

// open makes a destination that writes under prefix in the bucket, from its config as the pipeline
// does. Its temp folders go under a test folder.
func (s *testStore) open(t *testing.T, prefix string) *parquetDestination {
	t.Helper()
	return s.openWithKey(t, prefix, s.Key)
}

// openWithKey opens the destination with a secret key other than the bucket's.
func (s *testStore) openWithKey(t *testing.T, prefix, key string) *parquetDestination {
	t.Helper()
	config := map[string]any{
		"s3_bucket": s.Name, "s3_region": "us-east-1", "s3_path": prefix,
		"s3_access_key": s.User, "s3_secret_key": key, "s3_endpoint": s.Endpoint,
	}
	if s.kind == "azure" {
		config = map[string]any{
			"storage_type": "Azure", "azure_auth_type": azure.AuthSharedKey, "azure_container_name": s.Name, "azure_path": prefix,
			"azure_storage_account_name": s.User, "azure_storage_account_key": key, "azure_endpoint": s.Endpoint,
		}
	}
	opened, err := newDestination(config)
	require.NoError(t, err)
	created := opened.(*parquetDestination)
	require.Equal(t, s.kind, storeKind(created.store))
	created.tempRoot = filepath.Join(t.TempDir(), "cache")
	return created
}

// wrongKey is a well-formed secret key the store does not know.
func (s *testStore) wrongKey() string {
	return base64.StdEncoding.EncodeToString([]byte("not the key"))
}

// contents are the objects under prefix, by their key below it.
func (s *testStore) contents(prefix string) map[string]string {
	contents := map[string]string{}
	for _, key := range s.Keys(prefix) {
		contents[strings.TrimPrefix(key, prefix)] = string(s.Get(key))
	}
	return contents
}

// dataKeys lists the table's committed .parquet objects: staging is left out.
func (s *testStore) dataKeys(tbl *parquetTable) []string {
	var keys []string
	for _, key := range s.Keys(tbl.store().ObjectKey(tbl.basePath) + "/") {
		if !strings.Contains(key, "/"+parquet2PCDir+"/") && path.Ext(key) == "."+constants.ParquetFileExt {
			keys = append(keys, key)
		}
	}
	return keys
}

// rows reads every committed .parquet object of the table; rows sorted by _olake_id.
func (s *testStore) rows(t *testing.T, tbl *parquetTable) []row {
	t.Helper()
	var rows []row
	for _, key := range s.dataKeys(tbl) {
		rows = append(rows, readObjectFile(t, s.Get(key)).Rows...)
	}
	sortRows(rows)
	return rows
}

// requestCount is how many requests with method the code under test sent.
func (s *testStore) requestCount(method string) int {
	count := 0
	for _, request := range s.Requests() {
		if strings.HasPrefix(request, method+" ") {
			count++
		}
	}
	return count
}

// stagedKeys are the keys the writer's files, still on disk, get in its staging folder.
func stagedKeys(t *testing.T, w *parquetWriter) []string {
	t.Helper()
	var keys []string
	for _, file := range parquetFiles(t, w.tempDir) {
		relative, err := filepath.Rel(w.tempDir, file)
		require.NoError(t, err)
		keys = append(keys, w.table.stagingPrefix(w.opts.Backfill, w.opts.ID)+filepath.ToSlash(relative))
	}
	return keys
}

// ---- destinations, tables and writers ----------------------------------------------------------

// testBasePath is the table path of testSettings.
var testBasePath = filepath.Join("namespace", "table")

// testSchema is a stream's discovered schema as the pipeline builds it: id, name and the OLake
// columns discover adds, _olake_id not nullable.
func testSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: constants.CdcTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
}

// testSettings is the settings of the table at namespace/table with testSchema.
func testSettings() destination.TableSettings {
	return destination.TableSettings{
		Ref:    destination.TableRef{Key: "namespace.table", SourceNamespace: "namespace", DestinationTableName: "table"},
		Schema: testSchema(),
	}
}

// newLocalDestination writes in place under dir.
func newLocalDestination(dir string) *parquetDestination {
	cfg := &Config{Path: dir}
	return &parquetDestination{config: cfg, maxFileBytes: cfg.maxFileBytes()}
}

func openTable(t *testing.T, d *parquetDestination, settings destination.TableSettings) *parquetTable {
	t.Helper()
	tbl, err := d.OpenTable(context.Background(), settings)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tbl.Close(context.Background())) })
	return tbl.(*parquetTable)
}

func newWriter(t *testing.T, tbl *parquetTable, id string, backfill bool) (*parquetWriter, *types.MetadataState) {
	t.Helper()
	w, state, err := tbl.NewWriter(context.Background(), destination.WriterOptions{ID: id, Backfill: backfill})
	require.NoError(t, err)
	return w.(*parquetWriter), state
}

// ---- Arrow records -----------------------------------------------------------------------------

// row is one record row: column → value, a missing column or nil is null. Values are Go values:
// time.Time for timestamps and dates, a decimal's text (string) or typeutils.Decimal for decimals.
type row map[string]any

// newRecord builds a record of s from rows.
func newRecord(t testing.TB, s *arrow.Schema, rows ...row) arrow.RecordBatch {
	t.Helper()
	rec, err := buildRecord(s, rows)
	require.NoError(t, err)
	return rec
}

// buildRecord builds a record of s from rows; it needs no testing.T, so goroutines use it.
func buildRecord(s *arrow.Schema, rows []row) (arrow.RecordBatch, error) {
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	for _, r := range rows {
		for i, f := range s.Fields() {
			if err := appendValue(b.Field(i), f, r[f.Name]); err != nil {
				return nil, err
			}
		}
	}
	return b.NewRecordBatch(), nil
}

func appendValue(b array.Builder, f arrow.Field, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	switch bb := b.(type) {
	case *array.BooleanBuilder:
		bb.Append(v.(bool))
	case *array.Int32Builder:
		bb.Append(v.(int32))
	case *array.Int64Builder:
		bb.Append(v.(int64))
	case *array.Float32Builder:
		bb.Append(v.(float32))
	case *array.Float64Builder:
		bb.Append(v.(float64))
	case *array.StringBuilder:
		bb.Append(v.(string))
	case *array.BinaryBuilder:
		bb.Append(v.([]byte))
	case *array.FixedSizeBinaryBuilder:
		bb.Append(v.([]byte))
	case *array.TimestampBuilder:
		bb.Append(arrow.Timestamp(v.(time.Time).UnixMicro()))
	case *array.Date32Builder:
		bb.Append(arrow.Date32FromTime(v.(time.Time)))
	case *array.Decimal128Builder:
		dt := f.Type.(*arrow.Decimal128Type)
		num, err := decimal128.FromString(fmt.Sprint(v), dt.Precision, dt.Scale)
		if err != nil {
			return fmt.Errorf("column %s: %w", f.Name, err)
		}
		bb.Append(num)
	default:
		return fmt.Errorf("no builder for column %s of type %s", f.Name, f.Type)
	}
	return nil
}

// testTime is the _olake_timestamp of the test rows.
var testTime = time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC)

// testRows are n rows of testSchema, ids from start.
func testRows(start, n int) []row {
	rows := make([]row, 0, n)
	for i := start; i < start+n; i++ {
		rows = append(rows, row{
			constants.OlakeID:        fmt.Sprintf("oid-%d", i),
			constants.OlakeTimestamp: testTime,
			constants.OpType:         "c",
			"id":                     int64(i),
			"name":                   fmt.Sprintf("name-%d-padding-payload-to-grow-rows", i),
		})
	}
	return rows
}

// write writes rows with the table's schema through w.
func write(t *testing.T, w *parquetWriter, rows ...row) {
	t.Helper()
	require.NoError(t, w.Write(context.Background(), newRecord(t, w.table.Schema(), rows...)))
}

// ---- reading Parquet files back ----------------------------------------------------------------

// parquetColumn is one leaf column as the file declares it.
type parquetColumn struct {
	Physical   string
	Logical    string
	Repetition string
	Length     int
}

// readFile is a Parquet file read back with pqarrow.
type readFile struct {
	Path    string
	Root    string
	Columns map[string]parquetColumn
	Order   []string // column names in file order
	Codecs  []compress.Compression
	Rows    []row
	RowsNum int64
	Groups  int
}

func readParquet(t testing.TB, filePath string) readFile {
	t.Helper()
	rdr, err := file.OpenParquetFile(filePath, false)
	require.NoError(t, err)
	defer rdr.Close()

	meta := rdr.MetaData()
	sc := meta.Schema
	out := readFile{Path: filePath, Root: sc.Root().Name(), Columns: map[string]parquetColumn{}, RowsNum: meta.NumRows, Groups: rdr.NumRowGroups()}
	for i := range sc.NumColumns() {
		c := sc.Column(i)
		col := parquetColumn{
			Physical:   c.PhysicalType().String(),
			Logical:    logicalText(c.LogicalType()),
			Repetition: c.SchemaNode().RepetitionType().String(),
		}
		if c.PhysicalType() == parquet.Types.FixedLenByteArray {
			col.Length = c.TypeLength() // other columns' type_length means nothing (parquet-go sets 64 on INT64)
		}
		out.Columns[c.Name()] = col
		out.Order = append(out.Order, c.Name())
	}
	for g := range rdr.NumRowGroups() {
		for c := range sc.NumColumns() {
			chunk, err := rdr.MetaData().RowGroup(g).ColumnChunk(c)
			require.NoError(t, err)
			out.Codecs = append(out.Codecs, chunk.Compression())
		}
	}

	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()
	out.Rows = make([]row, tbl.NumRows())
	for i := range out.Rows {
		out.Rows[i] = row{}
	}
	for c := range int(tbl.NumCols()) {
		col := tbl.Column(c)
		text := out.Columns[col.Name()].Logical == "JSON" // pqarrow reads JSON as binary
		r := 0
		for _, chunk := range col.Data().Chunks() {
			for i := range chunk.Len() {
				v := cellValue(chunk, i)
				if b, ok := v.([]byte); ok && text {
					v = string(b)
				}
				out.Rows[r][col.Name()] = v
				r++
			}
		}
	}
	return out
}

// logicalText names a logical type without the flags writers set differently: a timestamp is
// its UTC flag and unit only (parquet-go also sets the converted type).
func logicalText(lt schema.LogicalType) string {
	type timestamp interface {
		IsAdjustedToUTC() bool
		TimeUnit() schema.TimeUnitType
	}
	if ts, ok := lt.(timestamp); ok && strings.HasPrefix(lt.String(), "Timestamp(") {
		unit := map[schema.TimeUnitType]string{schema.TimeUnitMillis: "millis", schema.TimeUnitMicros: "micros", schema.TimeUnitNanos: "nanos"}[ts.TimeUnit()]
		return fmt.Sprintf("Timestamp(utc=%t, unit=%s)", ts.IsAdjustedToUTC(), unit)
	}
	return lt.String()
}

// cellValue is a read value as a comparable Go value: nil for null, a decimal as its text, a
// timestamp as a UTC time.
func cellValue(arr arrow.Array, i int) any {
	if arr.IsNull(i) {
		return nil
	}
	switch a := arr.(type) {
	case array.ExtensionArray:
		return cellValue(a.Storage(), i)
	case *array.Boolean:
		return a.Value(i)
	case *array.Int32:
		return a.Value(i)
	case *array.Int64:
		return a.Value(i)
	case *array.Float32:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.String:
		return a.Value(i)
	case *array.LargeString:
		return a.Value(i)
	case *array.Binary:
		return slices.Clone(a.Value(i))
	case *array.FixedSizeBinary:
		return slices.Clone(a.Value(i))
	case *array.Timestamp:
		return a.Value(i).ToTime(a.DataType().(*arrow.TimestampType).Unit).UTC()
	case *array.Date32:
		return a.Value(i).ToTime()
	case *array.Decimal128:
		return typeutils.DecimalText(a.Value(i), a.DataType().(*arrow.Decimal128Type).Scale)
	}
	return arr.ValueStr(i)
}

// parquetFiles lists the .parquet files under dir, sorted.
func parquetFiles(t testing.TB, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return filepath.SkipDir
			}
			return err
		}
		if !d.IsDir() && filepath.Ext(p) == "."+constants.ParquetFileExt {
			out = append(out, p)
		}
		return nil
	})
	require.NoError(t, err)
	sort.Strings(out)
	return out
}

// readAll reads every file under dir; rows sorted by _olake_id.
func readAll(t testing.TB, dir string) ([]readFile, []row) {
	t.Helper()
	var files []readFile
	var rows []row
	for _, p := range parquetFiles(t, dir) {
		f := readParquet(t, p)
		files = append(files, f)
		rows = append(rows, f.Rows...)
	}
	sortRows(rows)
	return files, rows
}

func sortRows(rows []row) {
	sort.SliceStable(rows, func(i, j int) bool {
		return fmt.Sprint(rows[i][constants.OlakeID]) < fmt.Sprint(rows[j][constants.OlakeID])
	})
}

// readObjectFile reads a stored Parquet object through a local copy.
func readObjectFile(t testing.TB, data []byte) readFile {
	t.Helper()
	p := filepath.Join(t.TempDir(), "object.parquet")
	require.NoError(t, os.WriteFile(p, data, 0o600))
	return readParquet(t, p)
}

// requireNoTempDirs checks that no unit's temp folder is left under root.
func requireNoTempDirs(t testing.TB, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return
	}
	require.NoError(t, err)
	for _, e := range entries {
		require.Falsef(t, strings.HasPrefix(e.Name(), "olake-parquet-"), "temp folder %s left behind", e.Name())
	}
}
