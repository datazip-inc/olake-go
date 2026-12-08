package arrowwriter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/internal"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
)

// committedFile is a file an earlier sync committed, holding row 0.
const committedFile = "s3://b/t/data/committed.parquet"

// committedIndex is the index as the last sync committed it.
type committedIndex struct{ types.StreamIndex }

func (committedIndex) Lookup(id string) (types.RowLocation, bool, error) {
	if id == "0" {
		return types.RowLocation{FilePath: committedFile}, true, nil
	}
	return types.RowLocation{}, false, nil
}
func (committedIndex) LastCommittedSnapshot() (int64, error)         { return 0, nil }
func (committedIndex) Commit(*types.StreamIndexThread, *int64) error { return nil }

// uploadServer stands in for the Java server: it hands out file paths and keeps the files uploaded.
type uploadServer struct {
	paths    int
	uploaded map[string][]byte
}

func (s *uploadServer) SendClientRequest(_ context.Context, req any) (any, error) {
	payload := req.(*proto.ArrowPayload)
	switch payload.GetType() {
	case proto.ArrowPayload_JSONSCHEMA:
		return &proto.ArrowIngestResponse{IcebergSchemas: map[string]string{
			fileTypeData:             `{"fields":[{"id":1,"name":"_olake_id"},{"id":2,"name":"_op_type"},{"id":3,"name":"_olake_timestamp"},{"id":4,"name":"payload"}]}`,
			fileTypeEqualityDelete:   `{"fields":[{"id":1,"name":"_olake_id"}]}`,
			fileTypePositionalDelete: `{"fields":[]}`,
		}}, nil
	case proto.ArrowPayload_FILEPATH:
		s.paths++
		return &proto.ArrowIngestResponse{Result: fmt.Sprintf("s3://b/t/data/f%d.parquet", s.paths)}, nil
	case proto.ArrowPayload_UPLOAD_FILE:
		up := payload.GetMetadata().GetFileUpload()
		s.uploaded[up.GetFilePath()] = append([]byte(nil), up.GetFileData()...)
		return &proto.ArrowIngestResponse{}, nil
	case proto.ArrowPayload_REGISTER_AND_COMMIT:
		return &proto.ArrowIngestResponse{}, nil
	}
	return nil, fmt.Errorf("unexpected %v", payload.GetType())
}

// newTestWriter returns a writer on a fake server, and its index thread (nil in eq or append mode).
func newTestWriter(t *testing.T, updateType types.UpdateType, upsertMode bool, partitionInfo []internal.PartitionInfo) (*ArrowWriter, *uploadServer, *types.StreamIndexThread) {
	t.Helper()

	server := &uploadServer{uploaded: map[string][]byte{}}
	streamUpdateType := string(updateType)
	stream := &types.ConfiguredStream{Stream: &types.Stream{Name: "t", Namespace: "n"}, StreamMetadata: types.StreamMetadata{UpdateType: &streamUpdateType}}
	var tableIndex types.StreamIndex
	if upsertMode && updateType.NeedsTableIndex(types.Iceberg) {
		tableIndex = committedIndex{}
	}
	index := types.NewStreamIndexThread(tableIndex)
	schema := map[string]string{"_olake_id": "string", "_op_type": "string", "_olake_timestamp": "timestamptz", "payload": "string"}
	w, err := New(context.Background(), &destination.Options{ThreadID: "th", TableIndex: tableIndex}, partitionInfo, schema, stream, server, upsertMode, index)
	require.NoError(t, err)
	return w, server, index
}

func testRecord(id, op, payload string) types.RawRecord {
	return types.RawRecord{Data: map[string]any{"payload": payload}, OlakeColumns: map[string]any{
		constants.OlakeID: id, constants.OpType: op, constants.OlakeTimestamp: time.Now().UTC()}}
}

// parquetRows reads the named columns of an uploaded parquet file as text, one slice per row.
func parquetRows(t *testing.T, data []byte, columns ...string) [][]string {
	t.Helper()

	table, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	defer table.Release()

	rows := make([][]string, table.NumRows())
	for _, name := range columns {
		indices := table.Schema().FieldIndices(name)
		require.Len(t, indices, 1, "column %s", name)
		row := 0
		for _, chunk := range table.Column(indices[0]).Data().Chunks() {
			for idx := range chunk.Len() {
				rows[row] = append(rows[row], chunk.ValueStr(idx))
				row++
			}
		}
	}
	return rows
}

// assertPageIndex checks every column chunk of an uploaded parquet file has the page index Java
// reads single rows by.
func assertPageIndex(t *testing.T, data []byte) {
	t.Helper()

	reader, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	for group := range reader.NumRowGroups() {
		rowGroup := reader.MetaData().RowGroup(group)
		for column := range rowGroup.NumColumns() {
			chunk, err := rowGroup.ColumnChunk(column)
			require.NoError(t, err)
			assert.NotNil(t, chunk.GetOffsetIndexLocation(), "offset index of row group %d column %d", group, column)
			assert.NotNil(t, chunk.GetColumnIndexLocation(), "column index of row group %d column %d", group, column)
		}
	}
}

// Every location the index hands out holds its row's latest version, whether or not a read closed
// the open file between two batches, and the positional deletes point at the versions replaced.
func TestEnsureReadableKeepsPositions(t *testing.T) {
	testCases := []struct {
		name          string
		read          string           // the row a read asks for between the two batches
		wantFiles     int              // data files at Close
		wantPositions map[string]int64 // each row's position in its file at Close
	}{
		{
			name:          "reading a row in the open file closes it, and the next batch starts a new one",
			read:          "1",
			wantFiles:     2,
			wantPositions: map[string]int64{"1": 0, "2": 1, "3": 2, "4": 2},
		},
		{
			name:          "reading a row in a committed file leaves the open file taking the next batch",
			read:          "0",
			wantFiles:     1,
			wantPositions: map[string]int64{"1": 3, "2": 4, "3": 2, "4": 5},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w, server, index := newTestWriter(t, types.UpdateTypePosition, true, nil)
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "c", "a"), testRecord("2", "c", "b"), testRecord("3", "c", "c")}))
			read, found, err := index.Lookup(tc.read)
			require.NoError(t, err)
			require.True(t, found, "row %s is indexed", tc.read)
			require.NoError(t, w.EnsureReadable(ctx, []string{read.FilePath}))
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "u", "a2"), testRecord("2", "u", "b2"), testRecord("4", "c", "d")}))

			require.NoError(t, w.Close(ctx, nil))

			var dataFiles, deleteFiles []string
			for _, files := range w.createdFiles {
				for _, data := range files.DataFiles {
					dataFiles = append(dataFiles, data.FilePath)
				}
				for _, deletes := range files.PosDeleteFiles {
					deleteFiles = append(deleteFiles, deletes.FilePath)
				}
			}
			assert.Len(t, dataFiles, tc.wantFiles)
			stored := map[types.RowLocation][]string{} // each data file row's _olake_id and payload
			for _, path := range dataFiles {
				assertPageIndex(t, server.uploaded[path])
				for position, row := range parquetRows(t, server.uploaded[path], constants.OlakeID, "payload") {
					stored[types.RowLocation{FilePath: path, Position: int64(position)}] = row
				}
			}
			for id, payload := range map[string]string{"1": "a2", "2": "b2", "3": "c", "4": "d"} {
				location, found, err := index.Lookup(id)
				require.NoError(t, err)
				require.True(t, found, "row %s is indexed", id)
				assert.Equal(t, tc.wantPositions[id], location.Position, "position of row %s", id)
				assert.Equal(t, []string{id, payload}, stored[location], "row %s at its location", id)
			}
			var deleted [][]string
			for _, path := range deleteFiles {
				for _, row := range parquetRows(t, server.uploaded[path], "file_path", "pos") {
					position, err := strconv.ParseInt(row[1], 10, 64)
					require.NoError(t, err)
					deleted = append(deleted, stored[types.RowLocation{FilePath: row[0], Position: position}])
				}
			}
			assert.ElementsMatch(t, [][]string{{"1", "a"}, {"2", "b"}}, deleted, "the versions rows 1 and 2 replaced")
		})
	}
}

// Only the open files a read names are uploaded: other partitions keep writing to theirs, and a
// file that is not open, or a partition left without one by schema evolution, uploads nothing.
func TestEnsureReadableUploadsNamedOpenFiles(t *testing.T) {
	testCases := []struct {
		name         string
		evolve       bool     // schema evolution uploads every open file before the read
		read         []string // ids of the rows the read asks for
		wantUploaded []string // ids of the rows whose files are uploaded once EnsureReadable returns
	}{
		{
			name:         "only the named partition's file is uploaded",
			read:         []string{"1"},
			wantUploaded: []string{"1"},
		},
		{
			name:         "every named file is uploaded",
			read:         []string{"1", "2"},
			wantUploaded: []string{"1", "2"},
		},
		{
			name: "a row in a file an earlier sync committed uploads nothing",
			read: []string{"0"},
		},
		{
			name:         "a partition schema evolution left without an open file is skipped",
			evolve:       true,
			read:         []string{"1"},
			wantUploaded: []string{"1", "2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w, server, index := newTestWriter(t, types.UpdateTypePosition, true, []internal.PartitionInfo{{Field: "payload", SchemaField: "payload", Transform: "identity"}})
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "c", "a"), testRecord("2", "c", "b")}))
			filesOf := func(ids []string) []string {
				var paths []string
				for _, id := range ids {
					location, found, err := index.Lookup(id)
					require.NoError(t, err)
					require.True(t, found, "row %s is indexed", id)
					paths = append(paths, location.FilePath)
				}
				return paths
			}
			if tc.evolve {
				require.NoError(t, w.EvolveSchema(ctx, w.schema))
			}

			require.NoError(t, w.EnsureReadable(ctx, filesOf(tc.read)))

			assert.ElementsMatch(t, filesOf(tc.wantUploaded), slices.Collect(maps.Keys(server.uploaded)))
		})
	}
}

// In eq mode a row's first change in a sync gets an equality delete ("c" gets none), and a repeat deletes the previous row by position.
func TestExtractEqModeDeletes(t *testing.T) {
	type change struct{ op, id string }
	const dataFile = "s3://b/t/data/f1.parquet" // the first path the uploadServer hands out

	testCases := []struct {
		name              string
		upsertMode        bool
		ops               []change
		equalityDeletes   []string
		positionalDeletes []PositionalDelete
	}{
		{
			name:       "steady-state inserts write no deletes",
			upsertMode: true,
			ops:        []change{{"c", "1"}, {"c", "2"}},
		},
		{
			name:              "repeated insert of same id in same sync deletes the earlier insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"c", "1"}},
			positionalDeletes: []PositionalDelete{{FilePath: dataFile, Position: 0}},
		},
		{
			name:              "insert then update in same sync deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"u", "1"}},
			positionalDeletes: []PositionalDelete{{FilePath: dataFile, Position: 0}},
		},
		{
			name:              "insert then delete in same sync deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"d", "1"}},
			positionalDeletes: []PositionalDelete{{FilePath: dataFile, Position: 0}},
		},
		{
			name:            "overlap-window insert writes equality delete",
			upsertMode:      true,
			ops:             []change{{"i", "1"}},
			equalityDeletes: []string{"1"},
		},
		{
			name:              "overlap-window insert then update keeps equality delete and deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"i", "1"}, {"u", "1"}},
			equalityDeletes:   []string{"1"},
			positionalDeletes: []PositionalDelete{{FilePath: dataFile, Position: 0}},
		},
		{
			name:            "update and delete write equality deletes",
			upsertMode:      true,
			ops:             []change{{"u", "1"}, {"d", "2"}},
			equalityDeletes: []string{"1", "2"},
		},
		{
			name:              "delete then re-insert in same sync keeps only the re-insert",
			upsertMode:        true,
			ops:               []change{{"d", "1"}, {"c", "1"}},
			equalityDeletes:   []string{"1"},
			positionalDeletes: []PositionalDelete{{FilePath: dataFile, Position: 0}},
		},
		{
			name:            "repeated updates keep only the latest by position",
			upsertMode:      true,
			ops:             []change{{"u", "1"}, {"u", "1"}, {"u", "1"}},
			equalityDeletes: []string{"1"},
			positionalDeletes: []PositionalDelete{
				{FilePath: dataFile, Position: 0},
				{FilePath: dataFile, Position: 1},
			},
		},
		{
			name:       "interleaved changes to inserted ids delete each previous occurrence",
			upsertMode: true,
			ops:        []change{{"c", "1"}, {"c", "2"}, {"u", "1"}, {"d", "2"}, {"u", "1"}},
			positionalDeletes: []PositionalDelete{
				{FilePath: dataFile, Position: 0},
				{FilePath: dataFile, Position: 1},
				{FilePath: dataFile, Position: 2},
			},
		},
		{
			name:       "snapshot rows are not tracked",
			upsertMode: true,
			ops:        []change{{"r", "1"}, {"r", "1"}},
		},
		{
			name: "append mode writes no deletes",
			ops:  []change{{"u", "1"}, {"u", "1"}, {"d", "2"}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			w, _, _ := newTestWriter(t, types.UpdateTypeEquality, tc.upsertMode, nil)
			records := make([]types.RawRecord, 0, len(tc.ops))
			for _, c := range tc.ops {
				records = append(records, testRecord(c.id, c.op, ""))
			}

			require.NoError(t, w.extract(context.Background(), records))

			writer := w.writers[""] // unpartitioned, so extract uses the writer under key ""
			assert.ElementsMatch(t, tc.equalityDeletes, writer.equalityDeletes)
			assert.ElementsMatch(t, tc.positionalDeletes, writer.positionalDeletes)
			for _, rec := range records {
				assert.NotEqual(t, "i", rec.OlakeColumns[constants.OpType], "op type i must be normalised to c")
			}
		})
	}
}

// A duplicate arriving after the data file rolled points its positional delete at the earlier file and row.
func TestExtractDuplicateAcrossDataFiles(t *testing.T) {
	ctx := context.Background()
	w, _, _ := newTestWriter(t, types.UpdateTypeEquality, true, nil)
	writer, err := w.getOrCreateWriter(ctx, "", nil)
	require.NoError(t, err)
	writer.dataWriter.currentRowCount = 5 // rows earlier batches wrote to the file
	firstFile := writer.dataWriter.filePath

	require.NoError(t, w.extract(ctx, []types.RawRecord{testRecord("1", "c", "a")}))

	// clear the batch as Write does, and drop the data file so the next extract opens a new one
	writer.data = writer.data[:0]
	writer.dataWriter = nil

	require.NoError(t, w.extract(ctx, []types.RawRecord{testRecord("1", "u", "b")}))
	assert.NotEqual(t, firstFile, writer.dataWriter.filePath)
	assert.Empty(t, writer.equalityDeletes)
	assert.Equal(t, []PositionalDelete{{FilePath: firstFile, Position: 5}}, writer.positionalDeletes)
	assert.Equal(t, PositionalDelete{FilePath: writer.dataWriter.filePath, Position: 0}, writer.olakeIDPosition["1"])
}

// fileServer stands in for the Java server: it hands out file paths, keeps what the writer sends it,
// commits at snapshot 7, and fails every request whose type is in failing.
type fileServer struct {
	// columns are the table's columns, numbered in order in the data file schema.
	columns []string
	// schemas replace the file schemas the server sends, by file type.
	schemas  map[string]string
	failing  map[proto.ArrowPayload_PayloadType]bool
	paths    int
	uploaded map[string][]byte
	vectors  []*proto.ArrowPayload_DeletionVectorBatch_Entry
	commit   *proto.ArrowPayload_Metadata
}

func (s *fileServer) SendClientRequest(_ context.Context, req any) (any, error) {
	payload := req.(*proto.ArrowPayload)
	if s.failing[payload.GetType()] {
		return nil, fmt.Errorf("server failed %v", payload.GetType())
	}
	switch payload.GetType() {
	case proto.ArrowPayload_JSONSCHEMA:
		fields := make([]string, 0, len(s.columns))
		for idx, column := range s.columns {
			fields = append(fields, fmt.Sprintf(`{"id":%d,"name":%q}`, idx+1, column))
		}
		schemas := map[string]string{
			fileTypeData:             `{"fields":[` + strings.Join(fields, ",") + `]}`,
			fileTypeEqualityDelete:   `{"fields":[{"id":1,"name":"_olake_id"}]}`,
			fileTypePositionalDelete: `{"fields":[]}`,
		}
		maps.Copy(schemas, s.schemas)
		return &proto.ArrowIngestResponse{IcebergSchemas: schemas}, nil
	case proto.ArrowPayload_FILEPATH:
		s.paths++
		return &proto.ArrowIngestResponse{Result: fmt.Sprintf("s3://b/t/data/f%d.parquet", s.paths)}, nil
	case proto.ArrowPayload_UPLOAD_FILE:
		if s.uploaded == nil {
			s.uploaded = map[string][]byte{}
		}
		upload := payload.GetMetadata().GetFileUpload()
		s.uploaded[upload.GetFilePath()] = append([]byte(nil), upload.GetFileData()...)
		return &proto.ArrowIngestResponse{}, nil
	case proto.ArrowPayload_DELETION_VECTORS:
		s.vectors = append(s.vectors, payload.GetMetadata().GetDeletionVectors().GetEntries()...)
		return &proto.ArrowIngestResponse{}, nil
	case proto.ArrowPayload_REGISTER_AND_COMMIT:
		s.commit = payload.GetMetadata()
		snapshot := int64(7)
		return &proto.ArrowIngestResponse{SnapshotId: &snapshot}, nil
	}
	return nil, fmt.Errorf("unexpected %v", payload.GetType())
}

// committedRows reads the named columns of every committed file of fileType, in commit order.
func (s *fileServer) committedRows(t *testing.T, fileType string, columns ...string) [][]string {
	t.Helper()
	var rows [][]string
	for _, file := range s.commit.GetFileMetadata() {
		if file.GetFileType() == fileType {
			rows = append(rows, parquetRows(t, s.uploaded[file.GetFilePath()], columns...)...)
		}
	}
	return rows
}

var errIndexUnavailable = errors.New("stream index unavailable")

// recordingIndex is the index as the last sync committed it; it keeps the rows and snapshot a
// commit applies, and fails the method named in failing.
type recordingIndex struct {
	committedIndex
	failing  string
	applied  map[string]types.RowLocation
	snapshot int64
}

func (r *recordingIndex) Lookup(id string) (types.RowLocation, bool, error) {
	if r.failing == "Lookup" {
		return types.RowLocation{}, false, errIndexUnavailable
	}
	return r.committedIndex.Lookup(id)
}

func (r *recordingIndex) LastCommittedSnapshot() (int64, error) {
	if r.failing == "LastCommittedSnapshot" {
		return 0, errIndexUnavailable
	}
	return r.snapshot, nil
}

func (r *recordingIndex) Commit(batch *types.StreamIndexThread, snapshotID *int64) error {
	if r.failing == "Commit" {
		return errIndexUnavailable
	}
	r.snapshot = *snapshotID
	r.applied = map[string]types.RowLocation{}
	return batch.Range(func(key string, loc types.RowLocation) error {
		r.applied[key] = loc
		return nil
	})
}

// arrowColumns are the columns of the tables the writer tests write: the olake columns and payload.
var arrowColumns = map[string]string{"_olake_id": "string", "_op_type": "string", "_olake_timestamp": "timestamptz", "payload": "string"}

// syncedRecord is the record of row id with op and data, synced at a fixed time.
func syncedRecord(id, op string, data map[string]any) types.RawRecord {
	return types.RawRecord{Data: data, OlakeColumns: map[string]any{
		constants.OlakeID: id, constants.OpType: op, constants.OlakeTimestamp: time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC)}}
}

// openWriter opens a writer on server for the stream t.n of updateType, with index as its stream index when set.
func openWriter(t *testing.T, server *fileServer, updateType types.UpdateType, upsert bool, dedupKeys []string, columns map[string]string, partitionInfo []internal.PartitionInfo, index *recordingIndex) (*ArrowWriter, error) {
	t.Helper()
	schema := maps.Clone(arrowColumns)
	maps.Copy(schema, columns)
	server.columns = slices.Sorted(maps.Keys(schema))
	streamUpdateType := string(updateType)
	stream := &types.ConfiguredStream{
		Stream:         &types.Stream{Name: "t", Namespace: "n"},
		StreamMetadata: types.StreamMetadata{UpdateType: &streamUpdateType, DedupKeys: dedupKeys},
	}
	var tableIndex types.StreamIndex
	if index != nil {
		tableIndex = index
	}
	return New(t.Context(), &destination.Options{ThreadID: "th", TableIndex: tableIndex}, partitionInfo, schema, stream, server, upsert, types.NewStreamIndexThread(tableIndex))
}

// failingRequests is the set of request types a fileServer fails.
func failingRequests(payloadTypes ...proto.ArrowPayload_PayloadType) map[proto.ArrowPayload_PayloadType]bool {
	failing := map[proto.ArrowPayload_PayloadType]bool{}
	for _, payloadType := range payloadTypes {
		failing[payloadType] = true
	}
	return failing
}

func TestNew(t *testing.T) {
	testCases := []struct {
		name    string
		upsert  bool
		schemas map[string]string
		failing []proto.ArrowPayload_PayloadType
		wantErr string
	}{
		{
			name:   "opens an upsert writer on the server's file schemas",
			upsert: true,
		},
		{
			name:    "a server that cannot send the file schemas fails",
			failing: []proto.ArrowPayload_PayloadType{proto.ArrowPayload_JSONSCHEMA},
			wantErr: "failed to initialize",
		},
		{
			name:    "a data file schema that is no JSON fails",
			schemas: map[string]string{fileTypeData: "{"},
			wantErr: "failed to parse data schema field IDs",
		},
		{
			name:    "an equality delete schema that is no JSON fails",
			upsert:  true,
			schemas: map[string]string{fileTypeEqualityDelete: "{"},
			wantErr: "failed to parse delete schema field IDs",
		},
		{
			name:    "an equality delete schema without the olake id fails",
			upsert:  true,
			schemas: map[string]string{fileTypeEqualityDelete: `{"fields":[]}`},
			wantErr: "_olake_id field not found in delete schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := &fileServer{schemas: tc.schemas, failing: failingRequests(tc.failing...)}

			_, err := openWriter(t, server, types.UpdateTypeEquality, tc.upsert, nil, nil, nil, nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// partitionValue is the Go value a committed partition value carries; nil when it is unset.
func partitionValue(value *proto.ArrowPayload_FileMetadata_PartitionValue) any {
	switch v := value.GetValue().(type) {
	case *proto.ArrowPayload_FileMetadata_PartitionValue_IntValue:
		return v.IntValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_LongValue:
		return v.LongValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_FloatValue:
		return v.FloatValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_DoubleValue:
		return v.DoubleValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_StringValue:
		return v.StringValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_BoolValue:
		return v.BoolValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_BytesValue:
		return v.BytesValue
	case *proto.ArrowPayload_FileMetadata_PartitionValue_DecimalValue:
		return v.DecimalValue
	default:
		return nil
	}
}

func TestArrowWriterWrite(t *testing.T) {
	typedColumns := map[string]string{
		"flag":    "boolean",
		"small":   "int",
		"big":     "long",
		"ratio":   "float",
		"share":   "double",
		"label":   "string",
		"blob":    "binary",
		"price":   "decimal(10, 2)",
		"missing": "long",
	}
	identity := func(columns ...string) []internal.PartitionInfo {
		partitions := make([]internal.PartitionInfo, 0, len(columns))
		for _, column := range columns {
			partitions = append(partitions, internal.PartitionInfo{Field: column, SchemaField: column, Transform: "identity"})
		}
		return partitions
	}
	testCases := []struct {
		name          string
		updateType    types.UpdateType
		upsert        bool
		dedupKeys     []string
		index         *recordingIndex
		columns       map[string]string
		partitionInfo []internal.PartitionInfo
		records       []types.RawRecord
		failing       []proto.ArrowPayload_PayloadType
		// wantData are the id and op of each committed data row; wantEqDeletes the ids equality deleted.
		wantData      [][]string
		wantEqDeletes [][]string
		// wantPosDeletes are the file and position of each positional delete.
		wantPosDeletes [][]string
		wantVectors    map[string][]int64
		// wantPartition are the values the data file is partitioned by.
		wantPartition []any
		wantIndexed   map[string]types.RowLocation
		wantErr       string
	}{
		{
			name:       "an equality upsert deletes the committed version of each changed row by its id",
			updateType: types.UpdateTypeEquality,
			upsert:     true,
			records: []types.RawRecord{
				testRecord("1", "u", "a"),
				testRecord("2", "d", "b"),
				testRecord("3", "c", "c"),
			},
			wantData:      [][]string{{"1", "u"}, {"2", "d"}, {"3", "c"}},
			wantEqDeletes: [][]string{{"1"}, {"2"}},
		},
		{
			name:       "an equality upsert deletes an earlier row of the thread by its position",
			updateType: types.UpdateTypeEquality,
			upsert:     true,
			records: []types.RawRecord{
				testRecord("1", "u", "a"),
				testRecord("1", "u", "b"),
			},
			wantData:       [][]string{{"1", "u"}, {"1", "u"}},
			wantEqDeletes:  [][]string{{"1"}},
			wantPosDeletes: [][]string{{"s3://b/t/data/f1.parquet", "0"}},
		},
		{
			name:       "a positional upsert deletes each earlier version of a row by its position, in file order",
			updateType: types.UpdateTypePosition,
			upsert:     true,
			index:      &recordingIndex{},
			records: []types.RawRecord{
				testRecord("0", "u", "a"),
				testRecord("0", "u", "b"),
			},
			wantData:       [][]string{{"0", "u"}, {"0", "u"}},
			wantPosDeletes: [][]string{{committedFile, "0"}, {"s3://b/t/data/f1.parquet", "0"}},
			wantIndexed:    map[string]types.RowLocation{"0": {FilePath: "s3://b/t/data/f1.parquet", Position: 1}},
		},
		{
			name:        "a positional upsert stores an update of a row the index lacks as an insert when the stream dedups",
			updateType:  types.UpdateTypePosition,
			upsert:      true,
			dedupKeys:   []string{"id"},
			index:       &recordingIndex{},
			records:     []types.RawRecord{testRecord("5", "u", "a")},
			wantData:    [][]string{{"5", "c"}},
			wantIndexed: map[string]types.RowLocation{"5": {FilePath: "s3://b/t/data/f1.parquet", Position: 0}},
		},
		{
			name:        "a deletion vector upsert sends the indexed version's position to the server",
			updateType:  types.UpdateTypeDeletionVector,
			upsert:      true,
			index:       &recordingIndex{},
			records:     []types.RawRecord{testRecord("0", "u", "a")},
			wantData:    [][]string{{"0", "u"}},
			wantVectors: map[string][]int64{committedFile: {0}},
			wantIndexed: map[string]types.RowLocation{"0": {FilePath: "s3://b/t/data/f1.parquet", Position: 0}},
		},
		{
			name:       "an append writes every record and deletes none",
			updateType: types.UpdateTypeEquality,
			records: []types.RawRecord{
				testRecord("1", "c", "a"),
				testRecord("1", "u", "b"),
			},
			wantData: [][]string{{"1", "c"}, {"1", "u"}},
		},
		{
			name:          "partitions a data file by the value of each column type and the sync day",
			updateType:    types.UpdateTypeEquality,
			columns:       typedColumns,
			partitionInfo: append(identity("flag", "small", "big", "ratio", "share", "label", "blob", "price", "missing"), internal.PartitionInfo{Field: constants.OlakeTimestamp, SchemaField: constants.OlakeTimestamp, Transform: "day"}),
			records: []types.RawRecord{
				syncedRecord("1", "c", map[string]any{
					"payload": "a",
					"flag":    true,
					"small":   int32(7),
					"big":     int64(42),
					"ratio":   float32(1.5),
					"share":   2.5,
					"label":   "abc",
					"blob":    []byte{1, 2},
					"price":   "12.34",
				}),
			},
			wantData:      [][]string{{"1", "c"}},
			wantPartition: []any{true, int32(7), int64(42), float32(1.5), 2.5, "abc", []byte{1, 2}, "12.34", nil, int32(19787)},
		},
		{
			name:          "a partition column the table lacks fails",
			updateType:    types.UpdateTypeEquality,
			partitionInfo: identity("region"),
			records:       []types.RawRecord{testRecord("1", "c", "a")},
			wantErr:       "not in schema",
		},
		{
			name:          "a partition value its transform cannot read fails",
			updateType:    types.UpdateTypeEquality,
			columns:       map[string]string{"small": "int"},
			partitionInfo: identity("small"),
			records:       []types.RawRecord{syncedRecord("1", "c", map[string]any{"small": "seven"})},
			wantErr:       "failed to get transformed value",
		},
		{
			name:       "a value its column's type cannot hold fails",
			updateType: types.UpdateTypeEquality,
			columns:    map[string]string{"small": "int"},
			records:    []types.RawRecord{syncedRecord("1", "c", map[string]any{"small": "seven"})},
			wantErr:    "failed to create arrow record",
		},
		{
			name:       "a server that hands out no file path fails",
			updateType: types.UpdateTypeEquality,
			records:    []types.RawRecord{testRecord("1", "c", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_FILEPATH},
			wantErr:    "failed to allocate file path",
		},
		{
			name:       "a stream index that cannot look a row up fails",
			updateType: types.UpdateTypePosition,
			upsert:     true,
			index:      &recordingIndex{failing: "Lookup"},
			records:    []types.RawRecord{testRecord("0", "u", "a")},
			wantErr:    "failed to look up row",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := &fileServer{failing: failingRequests(tc.failing...)}
			w, err := openWriter(t, server, tc.updateType, tc.upsert, tc.dedupKeys, tc.columns, tc.partitionInfo, tc.index)
			require.NoError(t, err)

			err = w.Write(t.Context(), tc.records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Close(t.Context(), nil))
			require.Equal(t, tc.wantData, server.committedRows(t, fileTypeData, constants.OlakeID, constants.OpType))
			require.Equal(t, tc.wantEqDeletes, server.committedRows(t, fileTypeEqualityDelete, constants.OlakeID))
			require.Equal(t, tc.wantPosDeletes, server.committedRows(t, fileTypePositionalDelete, "file_path", "pos"))
			var vectors map[string][]int64
			for _, entry := range server.vectors {
				if vectors == nil {
					vectors = map[string][]int64{}
				}
				vectors[entry.GetDataFilePath()] = append(vectors[entry.GetDataFilePath()], entry.GetPositions()...)
			}
			require.Equal(t, tc.wantVectors, vectors)
			if tc.wantPartition != nil {
				var partition []any
				for _, file := range server.commit.GetFileMetadata() {
					for _, value := range file.GetPartitionValues() {
						partition = append(partition, partitionValue(value))
					}
				}
				require.Equal(t, tc.wantPartition, partition)
			}
			if tc.index != nil {
				require.Equal(t, tc.wantIndexed, tc.index.applied)
			}
		})
	}
}

func TestArrowWriterClose(t *testing.T) {
	testCases := []struct {
		name       string
		updateType types.UpdateType
		upsert     bool
		index      *recordingIndex
		records    []types.RawRecord
		// state is the sync's state the close commits with the files.
		state   any
		failing []proto.ArrowPayload_PayloadType
		// wantFiles are the types of the committed files, in commit order.
		wantFiles   []string
		wantPayload string
		wantErr     string
	}{
		{
			name:       "commits the equality delete, data and positional delete files in that order",
			updateType: types.UpdateTypeEquality,
			upsert:     true,
			records: []types.RawRecord{
				testRecord("1", "u", "a"),
				testRecord("1", "u", "b"),
			},
			wantFiles: []string{fileTypeEqualityDelete, fileTypeData, fileTypePositionalDelete},
		},
		{
			name:        "commits the sync's state with the files",
			updateType:  types.UpdateTypeEquality,
			records:     []types.RawRecord{testRecord("1", "c", "a")},
			state:       map[string]any{"lsn": "0/16"},
			wantFiles:   []string{fileTypeData},
			wantPayload: `{"lsn":"0/16"}`,
		},
		{
			name:       "a server that cannot take an equality delete file fails",
			updateType: types.UpdateTypeEquality,
			upsert:     true,
			records:    []types.RawRecord{testRecord("1", "u", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_UPLOAD_FILE},
			wantErr:    "failed to close arrow writers",
		},
		{
			name:       "a server that cannot take a positional delete file fails",
			updateType: types.UpdateTypePosition,
			upsert:     true,
			index:      &recordingIndex{},
			records:    []types.RawRecord{testRecord("0", "u", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_UPLOAD_FILE},
			wantErr:    "failed to close arrow writers",
		},
		{
			name:       "a server that cannot take a data file fails",
			updateType: types.UpdateTypeEquality,
			records:    []types.RawRecord{testRecord("1", "c", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_UPLOAD_FILE},
			wantErr:    "failed to close arrow writers",
		},
		{
			name:       "a server that cannot take the deletion vectors fails",
			updateType: types.UpdateTypeDeletionVector,
			upsert:     true,
			index:      &recordingIndex{},
			records:    []types.RawRecord{testRecord("0", "u", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_DELETION_VECTORS},
			wantErr:    "failed to send deletion vector rows",
		},
		{
			name:       "a server that cannot commit fails",
			updateType: types.UpdateTypeEquality,
			records:    []types.RawRecord{testRecord("1", "c", "a")},
			failing:    []proto.ArrowPayload_PayloadType{proto.ArrowPayload_REGISTER_AND_COMMIT},
			wantErr:    "failed to commit arrow files",
		},
		{
			name:       "a stream index that cannot report its checkpoint fails",
			updateType: types.UpdateTypePosition,
			upsert:     true,
			index:      &recordingIndex{failing: "LastCommittedSnapshot"},
			records:    []types.RawRecord{testRecord("4", "c", "a")},
			wantErr:    "failed to get last committed snapshot ID",
		},
		{
			name:       "a stream index that cannot take the thread's rows fails",
			updateType: types.UpdateTypePosition,
			upsert:     true,
			index:      &recordingIndex{failing: "Commit"},
			records:    []types.RawRecord{testRecord("4", "c", "a")},
			wantErr:    "failed to apply stream index",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := &fileServer{}
			w, err := openWriter(t, server, tc.updateType, tc.upsert, nil, nil, nil, tc.index)
			require.NoError(t, err)
			require.NoError(t, w.Write(t.Context(), tc.records))
			server.failing = failingRequests(tc.failing...)

			err = w.Close(t.Context(), tc.state)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			var files []string
			for _, file := range server.commit.GetFileMetadata() {
				files = append(files, file.GetFileType())
			}
			require.Equal(t, tc.wantFiles, files)
			require.Equal(t, tc.wantPayload, server.commit.GetPayload())
		})
	}
}

func TestArrowWriterEvolveSchema(t *testing.T) {
	testCases := []struct {
		name string
		// failing are the requests the server fails once the first batch is written.
		failing []proto.ArrowPayload_PayloadType
		// wantEmails are the id and email of the rows in data files that hold the new column.
		wantEmails [][]string
		wantErr    string
	}{
		{
			name:       "writes the records after an evolution to a new file with the new column",
			wantEmails: [][]string{{"2", "b@example.com"}},
		},
		{
			name:    "a server that cannot take the open files fails",
			failing: []proto.ArrowPayload_PayloadType{proto.ArrowPayload_UPLOAD_FILE},
			wantErr: "failed to flush writers during schema evolution",
		},
		{
			name:    "a server that cannot send the evolved file schemas fails",
			failing: []proto.ArrowPayload_PayloadType{proto.ArrowPayload_JSONSCHEMA},
			wantErr: "failed to reinitialize with evolved schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := &fileServer{}
			w, err := openWriter(t, server, types.UpdateTypeEquality, false, nil, nil, nil, nil)
			require.NoError(t, err)
			require.NoError(t, w.Write(t.Context(), []types.RawRecord{testRecord("1", "c", "a")}))
			server.failing = failingRequests(tc.failing...)
			evolved := maps.Clone(arrowColumns)
			evolved["email"] = "string"
			server.columns = slices.Sorted(maps.Keys(evolved))

			err = w.EvolveSchema(t.Context(), evolved)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Write(t.Context(), []types.RawRecord{syncedRecord("2", "c", map[string]any{"payload": "b", "email": "b@example.com"})}))
			require.NoError(t, w.Close(t.Context(), nil))
			var emails [][]string
			for _, file := range server.commit.GetFileMetadata() {
				data := server.uploaded[file.GetFilePath()]
				reader, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
				require.NoError(t, err)
				hasEmail := len(reader.Schema().FieldIndices("email")) == 1
				reader.Release()
				if hasEmail {
					emails = append(emails, parquetRows(t, data, constants.OlakeID, "email")...)
				}
			}
			require.Equal(t, tc.wantEmails, emails)
		})
	}
}
