package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	protobuf "google.golang.org/protobuf/proto"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
)

func TestOpenTableRequest(t *testing.T) {
	f := newFakeJava()
	f.description.PartitionFields = []*proto.PartitionSpecField{
		{SourceColumn: "s", SourceId: 5, Transform: "bucket[4]", FieldId: 1000, Name: "s_bucket"},
		{SourceColumn: constants.OlakeTimestamp, SourceId: 2, Transform: "day", FieldId: 1001, Name: "ts_day"},
	}
	d := fakeDestination(t, f)
	settings := fakeSettings(types.UpdateTypeEquality)
	settings.Partition = []destination.PartitionField{
		{Column: "s", Source: "s", Args: []string{"bucket[4]"}},
		{Column: constants.OlakeTimestamp, Source: constants.OlakeTimestamp, Args: []string{"day"}},
		{Column: "n", Source: "n"}, // no transform: not a partition field
	}
	table := openFake(t, d, settings)

	opens := f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)
	require.Len(t, opens, 1)
	m := opens[0]
	assert.Equal(t, "db-t", m.GetThreadId(), "OpenTable's session is the stream's key")
	assert.Equal(t, "db", m.GetNamespace())
	assert.Equal(t, "t", m.GetDestTableName())
	assert.Equal(t, constants.OlakeID, m.GetIdentifierField())
	assert.True(t, m.GetDeclareIdentifierFields())
	assert.True(t, m.GetUpsert())
	assert.True(t, m.GetDescribeTable())
	assert.Equal(t, proto.IcebergPayload_DELETE_MODE_EQUALITY, m.GetDeleteMode())
	types := map[string]string{}
	for _, c := range m.GetSchema() {
		types[c.GetKey()] = c.GetIceType()
	}
	assert.Equal(t, map[string]string{constants.CdcTimestamp: "timestamptz", constants.OlakeID: "string",
		constants.OlakeTimestamp: "timestamptz", constants.OpType: "string", "n": "int", "s": "string"}, types)
	require.Len(t, m.GetPartitionFields(), 2)
	assert.Equal(t, "s", m.GetPartitionFields()[0].GetField())
	assert.Equal(t, "bucket[4]", m.GetPartitionFields()[0].GetTransform())
	assert.Equal(t, []string{"db-t"}, f.callsOf(closeSession), "the short session is closed at once")

	// The table's schema, with its field IDs and version.
	s := table.Schema()
	require.Equal(t, 5, s.NumFields())
	for i, f := range s.Fields() {
		id, ok := fieldID(f)
		require.True(t, ok)
		assert.Equal(t, i+1, id)
	}
	assert.False(t, s.Field(0).Nullable, "_olake_id is required")
	schemaID, ids := schemaVersion(s)
	assert.Zero(t, schemaID)
	assert.Equal(t, []int32{1}, ids)
	assert.Equal(t, 0, table.idCol)
	assert.Equal(t, 2, table.opCol)
	assert.Nil(t, table.index, "equality mode keeps no row index")
	assert.Len(t, table.part.fields, 2, "the table's spec")
}

func TestOpenTableSettings(t *testing.T) {
	t.Run("append", func(t *testing.T) {
		f := newFakeJava()
		d := fakeDestination(t, f)
		settings := fakeSettings(types.UpdateTypePosition)
		settings.Append = true
		table := openFake(t, d, settings)
		assert.False(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[0].GetUpsert())
		assert.Nil(t, table.index, "append mode keeps no row index")
	})
	t.Run("no identifier fields in the config", func(t *testing.T) {
		f := newFakeJava()
		d := fakeDestination(t, f)
		d.cfg.NoIdentifierFields = true
		openFake(t, d, fakeSettings(types.UpdateTypePosition))
		assert.False(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[0].GetDeclareIdentifierFields())
	})
	t.Run("equality without identifier fields falls back to append", func(t *testing.T) {
		f := newFakeJava()
		f.description.HasIdentifierFields = false
		d := fakeDestination(t, f)
		table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
		assert.True(t, table.settings.Append)
		w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
		assert.False(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[1].GetUpsert())
		assert.Nil(t, w.eq)
		assert.Nil(t, w.pos)
		require.NoError(t, w.Abort(context.Background()))
	})
	t.Run("deletion vectors open the row index", func(t *testing.T) {
		f := newFakeJava()
		f.description.FormatVersion = 3 // Java creates or upgrades the table to v3 for this mode
		d := fakeDestination(t, f)
		table := openFake(t, d, fakeSettings(types.UpdateTypeDeletionVector))
		assert.NotNil(t, table.index)
	})
	t.Run("database", func(t *testing.T) {
		f := newFakeJava()
		d := fakeDestination(t, f)
		d.cfg.IcebergDatabase = "lake"
		settings := fakeSettings(types.UpdateTypePosition)
		settings.Ref.DestinationDatabase = ""
		table := openFake(t, d, settings)
		assert.Equal(t, "lake", f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[0].GetNamespace(),
			"the destination's database when the stream sets none")
		assert.Equal(t, "lake.t", table.ident)
		// The row index directory is under the stream's own database, else the source namespace.
		entries, err := os.ReadDir(filepath.Join(os.Getenv(constants.IndexDBDir), "db"))
		require.NoError(t, err)
		assert.Len(t, entries, 1)
	})
}

func TestOpenTableErrors(t *testing.T) {
	ctx := context.Background()
	t.Run("Java unreachable", func(t *testing.T) {
		f := newFakeJava()
		f.fail[getOrCreate] = status.Error(codes.Unavailable, "down")
		d := fakeDestination(t, f)
		_, err := d.OpenTable(ctx, fakeSettings(types.UpdateTypeEquality))
		require.ErrorContains(t, err, "down")
		assert.Equal(t, []string{"db-t"}, f.callsOf(closeSession))
	})
	t.Run("no description from an old jar", func(t *testing.T) {
		f := newFakeJava()
		f.description = nil
		d := fakeDestination(t, f)
		_, err := d.OpenTable(ctx, fakeSettings(types.UpdateTypeEquality))
		assert.ErrorContains(t, err, "the jar is older than this release")
	})
	for name, mutate := range map[string]func(s *proto.IcebergSchema){
		"no _op_type":            func(s *proto.IcebergSchema) { s.Fields = append(s.Fields[:2], s.Fields[3:]...) },
		"_olake_id not a string": func(s *proto.IcebergSchema) { s.Fields[0].Type = "long" },
		"nested column": func(s *proto.IcebergSchema) {
			s.Fields[4].Type, s.Fields[4].Fields = "struct", []*proto.IcebergField{{Id: 9, Name: "x", Type: "int"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeJava()
			mutate(f.schema)
			d := fakeDestination(t, f)
			_, err := d.OpenTable(ctx, fakeSettings(types.UpdateTypeEquality))
			require.Error(t, err)
			failure := errs.From(err)
			assert.Equal(t, errs.SchemaUnsupported, failure.Category)
			assert.Equal(t, codeTableSchemaInvalid, failure.Code)
		})
	}
	t.Run("partition source missing from the table", func(t *testing.T) {
		f := newFakeJava()
		f.description.PartitionFields = []*proto.PartitionSpecField{{SourceColumn: "gone", SourceId: 99, Transform: "identity", FieldId: 1000}}
		d := fakeDestination(t, f)
		_, err := d.OpenTable(ctx, fakeSettings(types.UpdateTypeEquality))
		require.Error(t, err)
	})
}

// Check validates every table's settings, then creates or loads the test table. Nothing is
// written or committed.
func TestCheck(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	ctx := context.Background()
	ok := fakeSettings(types.UpdateTypeEquality)
	ok.PartitionRegex = "/{s, identity}"
	require.NoError(t, d.Check(ctx, []destination.TableSettings{ok}))
	open := f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)
	require.Len(t, open, 1)
	assert.Equal(t, "test_olake", open[0].GetNamespace())
	assert.Equal(t, "test_olake", open[0].GetDestTableName())
	assert.False(t, open[0].GetUpsert())
	assert.Empty(t, f.commits(), "no test row is committed")
	assert.Empty(t, f.uploads(), "no test file is uploaded")

	cases := map[string]struct {
		settings func() destination.TableSettings
		code     string
	}{
		"unknown update type": {func() destination.TableSettings { return fakeSettings("upsert") }, codeUpdateTypeInvalid},
		"regex without blocks": {func() destination.TableSettings {
			s := fakeSettings(types.UpdateTypeEquality)
			s.PartitionRegex = "s/identity"
			return s
		}, codePartitionRegexNoMatch},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := d.Check(ctx, []destination.TableSettings{tc.settings()})
			require.Error(t, err)
			failure := errs.From(err)
			assert.Equal(t, errs.ConfigInvalid, failure.Category)
			assert.Equal(t, tc.code, failure.Code)
		})
	}
	assert.Len(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE), 1, "bad settings fail before Java")

	f.fail[getOrCreate] = status.Error(codes.PermissionDenied, "no")
	err := d.Check(ctx, nil)
	assert.ErrorContains(t, err, "failed to create or get table")
}

func TestDropTables(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	ctx := context.Background()
	settings := fakeSettings(types.UpdateTypePosition)
	table := openFake(t, d, settings)
	require.NoError(t, table.Close(ctx))
	dir := filepath.Join(os.Getenv(constants.IndexDBDir), "db")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	other := settings.Ref
	other.Key, other.DestinationTableName, other.DestinationDatabase = "src-u", "u", ""
	other.SourceNamespace = "src"
	require.NoError(t, d.DropTables(ctx, []destination.TableRef{settings.Ref, other}))
	assert.NoDirExists(t, filepath.Join(dir, entries[0].Name()))
	drops := f.requests(proto.IcebergPayload_DROP_TABLE)
	require.Len(t, drops, 2)
	assert.Equal(t, "db.t", drops[0].GetDestTableName())
	assert.Equal(t, "src.u", drops[1].GetDestTableName(), "no database: the source namespace")
	assert.Equal(t, dropSessionID, drops[0].GetThreadId())

	require.NoError(t, d.DropTables(ctx, nil))
	assert.Len(t, f.requests(proto.IcebergPayload_DROP_TABLE), 2)

	f.fail["DROP_TABLE"] = javaFailure(t, "ForbiddenException", "")
	assert.Error(t, d.DropTables(ctx, []destination.TableRef{settings.Ref}))
}

func TestTableProps(t *testing.T) {
	schema, err := publishedSchema(newFakeJava().schema)
	require.NoError(t, err)

	p, err := newTableProps("db.t", nil, schema)
	require.NoError(t, err)
	assert.Zero(t, p.dataTarget, "the FileWriter's default")
	assert.Equal(t, compress.Codecs.Zstd, p.data.Codec)
	assert.Equal(t, p.data.Codec, p.deletes.Codec)
	assert.Equal(t, "equality", p.equalityKeyValue["delete-type"])
	assert.Equal(t, "1", p.equalityKeyValue["delete-field-ids"])
	assert.Contains(t, p.positionKeyValue["iceberg.schema"], `"pos"`)

	p, err = newTableProps("db.t", &proto.TableWriteProperties{
		TargetFileSizeBytes:           protobuf.Int64(1 << 20),
		DeleteTargetFileSizeBytes:     protobuf.Int64(1 << 10),
		ParquetCompressionCodec:       protobuf.String("snappy"),
		DeleteParquetCompressionCodec: protobuf.String("gzip"),
		DeleteParquetCompressionLevel: protobuf.Int32(5),
		ParquetRowGroupSizeBytes:      protobuf.Int64(8 << 20),
		ParquetPageSizeBytes:          protobuf.Int64(64 << 10),
		ParquetPageRowLimit:           protobuf.Int32(1000),
		ParquetDictSizeBytes:          protobuf.Int64(1 << 20),
	}, schema)
	require.NoError(t, err)
	assert.Equal(t, int64(1<<20), p.dataTarget)
	assert.Equal(t, int64(1<<10), p.deleteTarget)
	assert.Equal(t, compress.Codecs.Snappy, p.data.Codec)
	assert.Zero(t, p.data.Level, "a codec without a level gets the codec's default")
	assert.Equal(t, compress.Codecs.Gzip, p.deletes.Codec)
	assert.Equal(t, 5, p.deletes.Level)
	assert.Equal(t, int64(8<<20), p.data.RowGroupBytes)
	assert.Equal(t, int64(8<<20), p.deletes.RowGroupBytes, "a delete file's row group defaults to the data file's")
	assert.Equal(t, int64(64<<10), p.data.PageSize)
	assert.Len(t, p.data.Base, len(p.deletes.Base))

	for name, want := range map[string]compress.Compression{
		"ZSTD": compress.Codecs.Zstd, "snappy": compress.Codecs.Snappy, "gzip": compress.Codecs.Gzip,
		"brotli": compress.Codecs.Brotli, "lz4_raw": compress.Codecs.Lz4Raw, "uncompressed": compress.Codecs.Uncompressed,
		"none": compress.Codecs.Uncompressed, "lz4": compress.Codecs.Zstd, "lzo": compress.Codecs.Zstd,
	} {
		assert.Equal(t, want, codecOf("db.t", name), name)
	}
}

func TestPartitionRequest(t *testing.T) {
	got := partitionRequest([]destination.PartitionField{
		{Column: "a", Args: []string{"identity"}},
		{Column: "b"},
		{Column: "c", Args: []string{"truncate", "4"}},
	})
	require.Len(t, got, 2)
	assert.Equal(t, "identity", got[0].GetTransform())
	assert.Equal(t, "c", got[1].GetField())
	assert.Equal(t, "truncate, 4", got[1].GetTransform())
}

func TestPartitionFilePath(t *testing.T) {
	assert.Equal(t, "s3://b/t/data/f.parquet", partitionFilePath("s3://b/t/data/f.parquet", ""))
	assert.Equal(t, "s3://b/t/data/day=2026-01-02/f.parquet", partitionFilePath("s3://b/t/data/f.parquet", "day=2026-01-02"))
}

func TestDestinationIdent(t *testing.T) {
	d := &icebergDestination{cfg: &Config{}}
	ref := destination.TableRef{Key: "k", SourceNamespace: "src", DestinationTableName: "t"}
	assert.Equal(t, "src.t", d.ident(ref))
	assert.Equal(t, "src", indexDatabase(ref))
	d.cfg.IcebergDatabase = "lake"
	assert.Equal(t, "lake.t", d.ident(ref))
	assert.Equal(t, "src", indexDatabase(ref), "the index never uses the destination's database")
	ref.DestinationDatabase = "own"
	assert.Equal(t, "own.t", d.ident(ref))
	assert.Equal(t, "own", indexDatabase(ref))
}

func TestDestinationRegistered(t *testing.T) {
	assert.NotNil(t, destination.Registered[types.Iceberg])
	d := &icebergDestination{}
	assert.Error(t, d.Close(context.Background()))
}

// fakeJava stands in for the Java sidecar's three gRPC services: it answers from one table it
// keeps, records every call, and fails a call kind on demand. Safe for concurrent use.
type fakeJava struct {
	mu sync.Mutex

	// The table, as GET_OR_CREATE_TABLE describes it.
	schema       *proto.IcebergSchema
	description  *proto.TableDescription
	state        string // olake_2pc
	snapshot     int64  // the tip; 0 when the table has none
	hasEqDeletes bool

	calls    []string // "<kind> <session>", in order
	records  []*proto.IcebergPayload
	arrow    []*proto.ArrowPayload
	files    map[string][]byte // UPLOAD_FILE: path → the file, stored with its last part
	parts    map[string][]byte // UPLOAD_FILE: path → the parts of a file that has no last one yet
	scans    []*proto.TableIndexScanRequest
	migrates []*proto.MigrateEqualityDeletesRequest
	paths    int

	fail       map[string]error // call kind → error to answer with
	evolve     func(*proto.IcebergPayload) (*proto.IcebergSchema, error)
	commitSnap func(*proto.ArrowPayload) *int64 // REGISTER_AND_COMMIT's answer; default: a new snapshot when files
	scanRows   []*proto.TableIndexScanBatch_Entry
	canceled   []string // calls that arrived with a canceled context
}

// Call kinds for fakeJava.fail beyond the payload type names.
const (
	failUpload  = "UPLOAD_FILE" // the payload type: UPLOAD_FILE answers with the error
	failScan    = "SCAN"
	failMigrate = "MIGRATE"
)

func newFakeJava() *fakeJava {
	return &fakeJava{
		schema: &proto.IcebergSchema{
			SchemaId: 0,
			Fields: []*proto.IcebergField{
				{Id: 1, Name: constants.OlakeID, Type: "string", Required: true},
				{Id: 2, Name: constants.OlakeTimestamp, Type: "timestamptz"},
				{Id: 3, Name: constants.OpType, Type: "string"},
				{Id: 4, Name: "n", Type: "int"},
				{Id: 5, Name: "s", Type: "string"},
			},
			IdentifierFieldIds: []int32{1},
		},
		description: &proto.TableDescription{FormatVersion: 2, HasIdentifierFields: true,
			WriteProperties: &proto.TableWriteProperties{}},
		files: map[string][]byte{},
		parts: map[string][]byte{},
		fail:  map[string]error{},
	}
}

func (f *fakeJava) record(ctx context.Context, kind, session string) error {
	f.calls = append(f.calls, kind+" "+session)
	if ctx.Err() != nil {
		f.canceled = append(f.canceled, kind+" "+session)
		return status.FromContextError(ctx.Err()).Err()
	}
	return f.fail[kind]
}

func (f *fakeJava) SendRecords(ctx context.Context, in *proto.IcebergPayload, _ ...grpc.CallOption,
) (*proto.RecordIngestResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, in)
	if err := f.record(ctx, in.GetType().String(), in.GetMetadata().GetThreadId()); err != nil {
		return nil, err
	}
	switch in.GetType() {
	case proto.IcebergPayload_GET_OR_CREATE_TABLE:
		resp := &proto.RecordIngestResponse{Olake_2PcState: f.state, SnapshotId: f.snapshot,
			HasEqualityDeletes: f.hasEqDeletes}
		if in.GetMetadata().GetDescribeTable() {
			resp.TableSchema, resp.TableDescription = f.schema, f.description
		}
		return resp, nil
	case proto.IcebergPayload_EVOLVE_SCHEMA:
		if f.evolve == nil {
			return nil, status.Error(codes.Unimplemented, "no schema change expected")
		}
		s, err := f.evolve(in)
		if err != nil {
			return nil, err
		}
		f.schema = s
		return &proto.RecordIngestResponse{TableSchema: s}, nil
	}
	return &proto.RecordIngestResponse{}, nil
}

func (f *fakeJava) IcebergAPI(ctx context.Context, in *proto.ArrowPayload, _ ...grpc.CallOption,
) (*proto.ArrowIngestResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.arrow = append(f.arrow, in)
	if err := f.record(ctx, in.GetType().String(), in.GetMetadata().GetThreadId()); err != nil {
		return nil, err
	}
	switch in.GetType() {
	case proto.ArrowPayload_UPLOAD_FILE:
		up := in.GetMetadata().GetFileUpload()
		if up.GetFilePath() == "" {
			return nil, status.Error(codes.InvalidArgument, "the upload names no file")
		}
		path := up.GetFilePath()
		f.parts[path] = append(f.parts[path], up.GetFileData()...)
		if size := up.GetFileSize(); size > 0 {
			if int64(len(f.parts[path])) != size {
				return nil, status.Errorf(codes.Internal, "received %d of %d bytes", len(f.parts[path]), size)
			}
			f.files[path] = f.parts[path]
			delete(f.parts, path)
		}
		return &proto.ArrowIngestResponse{Result: path}, nil
	case proto.ArrowPayload_FILEPATH:
		f.paths++
		return &proto.ArrowIngestResponse{Result: fmt.Sprintf("s3://warehouse/db/t/data/%05d.parquet", f.paths)}, nil
	case proto.ArrowPayload_REGISTER_AND_COMMIT:
		var snap *int64
		if f.commitSnap != nil {
			snap = f.commitSnap(in)
		} else if len(in.GetMetadata().GetFileMetadata()) > 0 || f.hasDVs(in.GetMetadata().GetThreadId()) {
			next := f.snapshot + 1
			snap = &next
		}
		if snap != nil && *snap != 0 {
			f.snapshot = *snap
		}
		if p := in.GetMetadata().GetPayload(); p != "" {
			f.state = p
		}
		return &proto.ArrowIngestResponse{SnapshotId: snap}, nil
	}
	return &proto.ArrowIngestResponse{}, nil
}

// hasDVs reports whether the session sent deletion vectors. Called under mu.
func (f *fakeJava) hasDVs(session string) bool {
	return slices.Contains(f.calls, proto.ArrowPayload_DELETION_VECTORS.String()+" "+session)
}

func (f *fakeJava) ScanTableForIndexing(ctx context.Context, in *proto.TableIndexScanRequest, _ ...grpc.CallOption,
) (grpc.ServerStreamingClient[proto.TableIndexScanBatch], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scans = append(f.scans, in)
	if err := f.record(ctx, failScan, in.GetThreadId()); err != nil {
		return nil, err
	}
	var batches []*proto.TableIndexScanBatch
	for chunk := range slices.Chunk(f.scanRows, 2) {
		batches = append(batches, &proto.TableIndexScanBatch{Entries: chunk, SnapshotId: f.snapshot})
	}
	return &fakeScan{batches: batches}, nil
}

func (f *fakeJava) MigrateEqualityDeletes(ctx context.Context, in *proto.MigrateEqualityDeletesRequest,
	_ ...grpc.CallOption) (*proto.MigrateEqualityDeletesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.migrates = append(f.migrates, in)
	if err := f.record(ctx, failMigrate, in.GetThreadId()); err != nil {
		return nil, err
	}
	f.hasEqDeletes = false
	f.snapshot++
	return &proto.MigrateEqualityDeletesResponse{SnapshotId: f.snapshot, RewrittenDeleteFiles: 1}, nil
}

func (f *fakeJava) ReadRows(context.Context, *proto.ReadRowsRequest, ...grpc.CallOption,
) (grpc.ServerStreamingClient[proto.ReadRowsBatch], error) {
	return nil, status.Error(codes.Unimplemented, "the fake reads no rows")
}

// callsOf lists the recorded calls of one kind, by session.
func (f *fakeJava) callsOf(kind string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if k, session, _ := strings.Cut(c, " "); k == kind {
			out = append(out, session)
		}
	}
	return out
}

// commits lists the REGISTER_AND_COMMIT requests.
func (f *fakeJava) commits() []*proto.ArrowPayload_Metadata {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*proto.ArrowPayload_Metadata
	for _, p := range f.arrow {
		if p.GetType() == proto.ArrowPayload_REGISTER_AND_COMMIT {
			out = append(out, p.GetMetadata())
		}
	}
	return out
}

// requests lists the SendRecords requests of one type.
func (f *fakeJava) requests(kind proto.IcebergPayload_PayloadType) []*proto.IcebergPayload_Metadata {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*proto.IcebergPayload_Metadata
	for _, p := range f.records {
		if p.GetType() == kind {
			out = append(out, p.GetMetadata())
		}
	}
	return out
}

// stored is every file Java stored: path → bytes.
func (f *fakeJava) stored() map[string][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][]byte, len(f.files))
	for path, data := range f.files {
		out[path] = data
	}
	return out
}

// uploads is every UPLOAD_FILE request, in order.
func (f *fakeJava) uploads() []*proto.ArrowPayload {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*proto.ArrowPayload
	for _, in := range f.arrow {
		if in.GetType() == proto.ArrowPayload_UPLOAD_FILE {
			out = append(out, in)
		}
	}
	return out
}

// fakeScan is a ScanTableForIndexing stream of canned batches.
type fakeScan struct {
	grpc.ClientStream
	batches []*proto.TableIndexScanBatch
}

func (s *fakeScan) Recv() (*proto.TableIndexScanBatch, error) {
	if len(s.batches) == 0 {
		return nil, io.EOF
	}
	b := s.batches[0]
	s.batches = s.batches[1:]
	return b, nil
}

// javaFailure is a failed Java call as the sidecar reports one: INTERNAL with the exception's
// class in an ErrorInfo of the writer's domain.
func javaFailure(t testing.TB, exception, code string) error {
	t.Helper()
	info := &errdetails.ErrorInfo{Domain: javaErrorDomain, Reason: "org.apache.iceberg.exceptions." + exception}
	if code != "" {
		info.Metadata = map[string]string{javaMetadataCode: code}
	}
	s, err := status.New(codes.Internal, exception+": refused").WithDetails(info)
	require.NoError(t, err)
	return s.Err()
}

// fakeDestination is an icebergDestination whose Java is f, with the row index under a temporary
// directory.
func fakeDestination(t *testing.T, f *fakeJava) *icebergDestination {
	t.Helper()
	t.Setenv(constants.IndexDBDir, t.TempDir())
	return &icebergDestination{cfg: &Config{}, java: &serverInstance{clients: f}}
}

// fakeSettings is a table's settings over fakeJava's default schema.
func fakeSettings(mode types.UpdateType) destination.TableSettings {
	return testSettings("db", "t", mode, intCol("n"), strCol("s"))
}

// openFake opens the table, closing it at the end of the test.
func openFake(t *testing.T, d *icebergDestination, settings destination.TableSettings) *icebergTable {
	t.Helper()
	table, err := d.OpenTable(context.Background(), settings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = table.Close(context.Background()) })
	return table.(*icebergTable)
}

// newFakeWriter starts a unit on the table.
func newFakeWriter(t *testing.T, table *icebergTable, opts destination.WriterOptions) (*icebergWriter, *types.MetadataState) {
	t.Helper()
	w, state, err := table.NewWriter(context.Background(), opts)
	require.NoError(t, err)
	return w.(*icebergWriter), state
}

// fakeRows is rows "id:op:n" written to the table's schema.
func fakeRows(t *testing.T, table *icebergTable, rows ...string) arrow.RecordBatch {
	t.Helper()
	out := make([]testRow, 0, len(rows))
	for _, r := range rows {
		parts := strings.Split(r, ":")
		require.Len(t, parts, 3, r)
		var n int
		_, err := fmt.Sscan(parts[2], &n)
		require.NoError(t, err)
		out = append(out, testRow{constants.OlakeID: parts[0], constants.OpType: parts[1], "n": n, "s": "p" + parts[2]})
	}
	return recordOf(t, table.Schema(), out...)
}

// readParquet reads a stored file back: its rows and key-value metadata.
func readParquet(t *testing.T, data []byte) (arrow.Table, map[string]string) {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer r.Close()
	kv := map[string]string{}
	for _, e := range r.MetaData().KeyValueMetadata() {
		if e.Value != nil {
			kv[e.Key] = *e.Value
		}
	}
	fr, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	return tbl, kv
}

// columnStrings is one column of a read-back table as text, row by row.
func columnStrings(t *testing.T, tbl arrow.Table, name string) []string {
	t.Helper()
	idx := tbl.Schema().FieldIndices(name)
	require.Len(t, idx, 1, name)
	var out []string
	for _, chunk := range tbl.Column(idx[0]).Data().Chunks() {
		for i := range chunk.Len() {
			out = append(out, chunk.ValueStr(i))
		}
	}
	return out
}

// stateJSON is olake_2pc as Java stores it.
func stateJSON(t *testing.T, s types.MetadataState) string {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	return string(b)
}

var _ javaClients = (*fakeJava)(nil)

// protoClone deep-copies a message the fake keeps, so a test can change its copy.
func protoClone[M protobuf.Message](m M) M { return protobuf.Clone(m).(M) }

// Builders shared by the unit and live tests.

// testRow is one row to write: column → value. _op_type defaults to "r", _olake_timestamp to now.
type testRow map[string]any

// recordOf builds a record with the table's schema from rows; a column a row lacks is null.
func recordOf(t *testing.T, s *arrow.Schema, rows ...testRow) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	now := time.Now().UTC()
	for _, row := range rows {
		for i, f := range s.Fields() {
			v, ok := row[f.Name]
			if !ok {
				switch f.Name {
				case constants.OpType:
					v, ok = "r", true
				case constants.OlakeTimestamp:
					v, ok = now, true
				}
			}
			fb := b.Field(i)
			if !ok || v == nil {
				fb.AppendNull()
				continue
			}
			switch fb := fb.(type) {
			case *array.StringBuilder:
				fb.Append(v.(string))
			case *array.Int32Builder:
				fb.Append(int32(v.(int))) // #nosec G115 -- test values fit in int32
			case *array.Int64Builder:
				fb.Append(int64(v.(int)))
			case *array.Float64Builder:
				fb.Append(v.(float64))
			case *array.BooleanBuilder:
				fb.Append(v.(bool))
			case *array.TimestampBuilder:
				ts, err := arrow.TimestampFromTime(v.(time.Time), f.Type.(*arrow.TimestampType).Unit)
				require.NoError(t, err)
				fb.Append(ts)
			default:
				t.Fatalf("recordOf: no builder for column %s (%s)", f.Name, f.Type)
			}
		}
	}
	return b.NewRecordBatch()
}

// testSettings is a normalized stream's settings: _olake_id, _op_type, _olake_timestamp,
// _cdc_timestamp and the given columns.
func testSettings(ns, name string, mode types.UpdateType, columns ...arrow.Field) destination.TableSettings {
	fields := []arrow.Field{
		{Name: constants.CdcTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
	}
	fields = append(fields, columns...)
	return destination.TableSettings{
		Ref:           destination.TableRef{Key: ns + "-" + name, DestinationDatabase: ns, SourceNamespace: ns, DestinationTableName: name},
		Schema:        arrow.NewSchema(fields, nil),
		ResolveColumn: utils.Reformat,
		UpdateType:    mode,
	}
}

// cdcState is a CDC unit's final state with the insert window as given.
func cdcState(dedup bool, pos string) *types.MetadataState {
	return &types.MetadataState{State: fmt.Sprintf(`{"lsn":%q}`, pos), DedupInserts: &dedup}
}

func intCol(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int32, Nullable: true}
}

func strCol(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true}
}
