package parquet

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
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
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/client/metadata"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	s3store "github.com/datazip-inc/olake/destination/parquet/s3"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// ---- in-memory object stores -------------------------------------------------------------------

// memoryS3 is an in-memory S3 bucket behind the AWS SDK interface, so the real s3.Store runs on it.
// Failures are injected per operation and key: the next matching call fails once.
type memoryS3 struct {
	s3iface.S3API
	mu       sync.Mutex
	objects  map[string][]byte
	failures []injectedFailure
	calls    map[string]int // operation → calls, for tests that count store work
	// observe, when set, sees every failable operation before it runs. Set it before the store is
	// used concurrently.
	observe func(operation, key string)
	written map[string][]byte // every key ever put, with its last content: deleted objects too
}

type injectedFailure struct {
	operation string
	match     func(key string) bool
	err       error
}

const (
	memoryS3Put    = "put"
	memoryS3Copy   = "copy"
	memoryS3Delete = "delete"
	memoryS3Get    = "get"
	memoryS3List   = "list"
)

func newMemoryS3() *memoryS3 {
	return &memoryS3{objects: make(map[string][]byte), calls: make(map[string]int), written: make(map[string][]byte)}
}

// failNext makes the next operation on key fail once.
func (m *memoryS3) failNext(operation, key string) {
	m.failNextMatch(operation, func(k string) bool { return k == key })
}

// failNextMatch makes the next operation on a key that match accepts fail once.
func (m *memoryS3) failNextMatch(operation string, match func(key string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures = append(m.failures, injectedFailure{
		operation: operation,
		match:     match,
		err:       awserr.New("TestFailure", "injected s3 failure", nil),
	})
}

func (m *memoryS3) failure(operation, key string) error {
	if m.observe != nil {
		m.observe(operation, key)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[operation]++
	for i, f := range m.failures {
		if f.operation == operation && f.match(key) {
			m.failures = slices.Delete(m.failures, i, i+1)
			return f.err
		}
	}
	return nil
}

func (m *memoryS3) callCount(operation string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[operation]
}

func (m *memoryS3) put(key string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = append([]byte(nil), data...)
	m.written[key] = append([]byte(nil), data...)
}

// lastWritten is the last content put at key, whether or not it was deleted since.
func (m *memoryS3) lastWritten(key string) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]byte(nil), m.written[key]...)
}

func (m *memoryS3) get(key string) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, exists := m.objects[key]
	if !exists {
		return nil
	}
	return append([]byte(nil), data...)
}

func (m *memoryS3) remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
}

func (m *memoryS3) keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for key := range m.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func (m *memoryS3) listOutput(prefix string) *s3.ListObjectsOutput {
	keys := m.keys(prefix)
	objects := make([]*s3.Object, 0, len(keys))
	for _, key := range keys {
		objects = append(objects, &s3.Object{Key: aws.String(key)})
	}
	return &s3.ListObjectsOutput{Contents: objects, IsTruncated: aws.Bool(false)}
}

func (m *memoryS3) ListObjectsWithContext(_ aws.Context, input *s3.ListObjectsInput, _ ...request.Option) (*s3.ListObjectsOutput, error) {
	return m.listOutput(aws.StringValue(input.Prefix)), nil
}

func (m *memoryS3) ListObjectsRequest(input *s3.ListObjectsInput) (*request.Request, *s3.ListObjectsOutput) {
	out := m.listOutput(aws.StringValue(input.Prefix))
	op := &request.Operation{Name: "ListObjects", HTTPMethod: "GET", HTTPPath: "/"}
	req := request.New(aws.Config{}, metadata.ClientInfo{}, request.Handlers{}, nil, op, input, out)
	req.Handlers.Send.Clear()
	req.Handlers.Unmarshal.Clear()
	req.Handlers.UnmarshalMeta.Clear()
	req.Handlers.Validate.Clear()
	req.Handlers.Send.PushBack(func(r *request.Request) {
		listed := m.listOutput(aws.StringValue(input.Prefix))
		*out = *listed
		r.HTTPResponse = &http.Response{StatusCode: 200, Body: http.NoBody}
	})
	return req, out
}

func (m *memoryS3) ListObjectsPagesWithContext(_ aws.Context, input *s3.ListObjectsInput, fn func(*s3.ListObjectsOutput, bool) bool, _ ...request.Option) error {
	prefix := aws.StringValue(input.Prefix)
	if err := m.failure(memoryS3List, prefix); err != nil {
		return err
	}
	fn(m.listOutput(prefix), true)
	return nil
}

func (m *memoryS3) DeleteObjectsWithContext(_ aws.Context, input *s3.DeleteObjectsInput, _ ...request.Option) (*s3.DeleteObjectsOutput, error) {
	if input.Delete == nil {
		return &s3.DeleteObjectsOutput{}, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, obj := range input.Delete.Objects {
		delete(m.objects, aws.StringValue(obj.Key))
	}
	return &s3.DeleteObjectsOutput{}, nil
}

func (m *memoryS3) PutObjectWithContext(_ aws.Context, input *s3.PutObjectInput, _ ...request.Option) (*s3.PutObjectOutput, error) {
	key := aws.StringValue(input.Key)
	if err := m.failure(memoryS3Put, key); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	m.put(key, data)
	return &s3.PutObjectOutput{}, nil
}

func (m *memoryS3) GetObjectWithContext(_ aws.Context, input *s3.GetObjectInput, _ ...request.Option) (*s3.GetObjectOutput, error) {
	key := aws.StringValue(input.Key)
	if err := m.failure(memoryS3Get, key); err != nil {
		return nil, err
	}
	data := m.get(key)
	if data == nil {
		return nil, awserr.New(s3.ErrCodeNoSuchKey, "object not found", nil)
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(string(data)))}, nil
}

func (m *memoryS3) CopyObjectWithContext(_ aws.Context, input *s3.CopyObjectInput, _ ...request.Option) (*s3.CopyObjectOutput, error) {
	source := strings.TrimPrefix(aws.StringValue(input.CopySource), aws.StringValue(input.Bucket)+"/")
	source, err := url.PathUnescape(source)
	if err != nil {
		return nil, err
	}
	if err := m.failure(memoryS3Copy, source); err != nil {
		return nil, err
	}
	data := m.get(source)
	if data == nil {
		return nil, awserr.New(s3.ErrCodeNoSuchKey, "copy source not found", nil)
	}
	m.put(aws.StringValue(input.Key), data)
	return &s3.CopyObjectOutput{}, nil
}

func (m *memoryS3) DeleteObjectWithContext(_ aws.Context, input *s3.DeleteObjectInput, _ ...request.Option) (*s3.DeleteObjectOutput, error) {
	key := aws.StringValue(input.Key)
	if err := m.failure(memoryS3Delete, key); err != nil {
		return nil, err
	}
	m.remove(key)
	return &s3.DeleteObjectOutput{}, nil
}

type memoryUploader struct {
	store *memoryS3
}

func (u *memoryUploader) Upload(input *s3manager.UploadInput, _ ...func(*s3manager.Uploader)) (*s3manager.UploadOutput, error) {
	return u.UploadWithContext(context.Background(), input)
}

func (u *memoryUploader) UploadWithContext(_ aws.Context, input *s3manager.UploadInput, _ ...func(*s3manager.Uploader)) (*s3manager.UploadOutput, error) {
	key := aws.StringValue(input.Key)
	if err := u.store.failure(memoryS3Put, key); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	u.store.put(key, data)
	return &s3manager.UploadOutput{}, nil
}

// memoryStore is an objectStore of another kind (the tests use it for Azure): its missing objects
// are errObjectNotFound.
type memoryStore struct {
	kind   string
	prefix string
	inner  *memoryS3
}

func (m *memoryStore) ObjectKey(relativePath string) string {
	if m.prefix == "" {
		return relativePath
	}
	return path.Join(m.prefix, relativePath)
}

func (m *memoryStore) Put(_ context.Context, key string, data []byte) error {
	if err := m.inner.failure(memoryS3Put, key); err != nil {
		return err
	}
	m.inner.put(key, data)
	return nil
}

func (m *memoryStore) UploadFile(_ context.Context, key string, file *os.File) error {
	if err := m.inner.failure(memoryS3Put, key); err != nil {
		return err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	m.inner.put(key, data)
	return nil
}

func (m *memoryStore) Get(_ context.Context, key string) ([]byte, error) {
	if err := m.inner.failure(memoryS3Get, key); err != nil {
		return nil, err
	}
	data := m.inner.get(key)
	if data == nil {
		return nil, errObjectNotFound
	}
	return data, nil
}

func (m *memoryStore) List(_ context.Context, prefix string) ([]string, error) {
	if err := m.inner.failure(memoryS3List, prefix); err != nil {
		return nil, err
	}
	return m.inner.keys(prefix), nil
}

func (m *memoryStore) Copy(_ context.Context, srcKey, dstKey string) error {
	if err := m.inner.failure(memoryS3Copy, srcKey); err != nil {
		return err
	}
	data := m.inner.get(srcKey)
	if data == nil {
		return errObjectNotFound
	}
	m.inner.put(dstKey, data)
	return nil
}

func (m *memoryStore) Delete(_ context.Context, key string) error {
	if err := m.inner.failure(memoryS3Delete, key); err != nil {
		return err
	}
	m.inner.remove(key)
	return nil
}

func (m *memoryStore) DeletePrefix(ctx context.Context, prefix string) error {
	for _, key := range m.inner.keys(prefix) {
		if err := m.Delete(ctx, key); err != nil {
			return err
		}
	}
	return nil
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

// newS3Destination is an S3 destination on mem, with prefix, its temp folders under a test folder.
func newS3Destination(t *testing.T, mem *memoryS3, prefix string) *parquetDestination {
	t.Helper()
	cfg := &Config{Bucket: "bucket", Region: "us-east-1", Prefix: prefix}
	return &parquetDestination{
		cfg:          cfg,
		store:        s3store.NewWithClient(mem, &memoryUploader{store: mem}, "bucket", prefix),
		tempRoot:     filepath.Join(t.TempDir(), "cache"),
		maxFileBytes: cfg.maxFileBytes(),
	}
}

// newAzureDestination is an Azure-like destination on mem: a store whose not-found error is
// errObjectNotFound.
func newAzureDestination(t *testing.T, mem *memoryS3, prefix string) *parquetDestination {
	t.Helper()
	cfg := &Config{AzureStorageAccountName: "account", AzureStorageAccountKey: "key", AzureContainerName: "container", AzurePath: prefix}
	return &parquetDestination{
		cfg:          cfg,
		store:        &memoryStore{kind: "azure", prefix: strings.Trim(prefix, "/"), inner: mem},
		tempRoot:     filepath.Join(t.TempDir(), "cache"),
		maxFileBytes: cfg.maxFileBytes(),
	}
}

// newLocalDestination writes in place under dir.
func newLocalDestination(dir string) *parquetDestination {
	cfg := &Config{Path: dir}
	return &parquetDestination{cfg: cfg, maxFileBytes: cfg.maxFileBytes()}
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

// ---- object store views ------------------------------------------------------------------------

// finalParquetObjects counts the table's committed .parquet objects (staging left out).
func finalParquetObjects(tbl *parquetTable, mem *memoryS3) int {
	prefix := tbl.store().ObjectKey(tbl.basePath) + "/"
	var count int
	for _, key := range mem.keys(prefix) {
		if strings.Contains(key, "/"+parquet2PCDir+"/") {
			continue
		}
		if path.Ext(key) == "."+constants.ParquetFileExt {
			count++
		}
	}
	return count
}

// readObjectFile reads a stored Parquet object through a local copy.
func readObjectFile(t testing.TB, data []byte) readFile {
	t.Helper()
	p := filepath.Join(t.TempDir(), "object.parquet")
	require.NoError(t, os.WriteFile(p, data, 0o600))
	return readParquet(t, p)
}

// finalRows reads every committed .parquet object of the table; rows sorted by _olake_id.
func finalRows(t testing.TB, tbl *parquetTable, mem *memoryS3) []row {
	t.Helper()
	prefix := tbl.store().ObjectKey(tbl.basePath) + "/"
	var rows []row
	for _, key := range mem.keys(prefix) {
		if strings.Contains(key, "/"+parquet2PCDir+"/") || path.Ext(key) != "."+constants.ParquetFileExt {
			continue
		}
		rows = append(rows, readObjectFile(t, mem.get(key)).Rows...)
	}
	sortRows(rows)
	return rows
}

func writeMetadataObject(t testing.TB, tbl *parquetTable, mem *memoryS3, state *types.MetadataState) {
	t.Helper()
	data, err := json.Marshal(state)
	require.NoError(t, err)
	mem.put(tbl.metadataObjectKey(), data)
}

func requireKeysUnder(t testing.TB, mem *memoryS3, prefix string) {
	t.Helper()
	keys := mem.keys("")
	require.NotEmpty(t, keys)
	for _, key := range keys {
		require.Truef(t, strings.HasPrefix(key, prefix), "key %q is outside configured prefix %q", key, prefix)
	}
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
