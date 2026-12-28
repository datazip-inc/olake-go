package iceberg

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/pipeline"
	"github.com/datazip-inc/olake/types"
)

// These tests run the engine against the writer JVM, the JDBC catalog and the MinIO that
// make testutils.iceberg-writer.start starts, and read each table back from its files. The cases of
// a test share that JVM, each in a namespace of its own.

// TestMain keeps the row indexes of the tests on the shared JVM in one temporary folder: each has a
// namespace, so a folder, of its own.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "olake-index-*")
	if err == nil {
		err = os.Setenv(constants.IndexDBDir, dir)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	stopLive()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// updateTypes are the ways a stream deletes the earlier copy of a row.
var updateTypes = []types.UpdateType{types.UpdateTypeEquality, types.UpdateTypePosition, types.UpdateTypeDeletionVector}

// sharedJVM connects a test to the writer JVM every unit test shares. Get the JVM ready first with testhandler's
// Destination(destinationtest.IcebergJVM), which also gives the test a namespace.
func sharedJVM(t *testing.T) *serverInstance {
	conn := destinationtest.IcebergJVMConn(t)
	return &serverInstance{
		conn: conn,
		clients: grpcClients{
			RecordIngestServiceClient: proto.NewRecordIngestServiceClient(conn),
			ArrowIngestServiceClient:  proto.NewArrowIngestServiceClient(conn),
			TableIndexServiceClient:   proto.NewTableIndexServiceClient(conn),
		},
	}
}

// sharedTable is a test's own table on the shared JVM. Its IcebergTable reads back what the JVM stored.
type sharedTable struct {
	*destinationtest.IcebergTable
	destination *icebergDestination
	settings    destination.TableSettings
}

// newSharedTable names a table of the olake columns and columns; the first open creates it.
func newSharedTable(t *testing.T, mode types.UpdateType, columns ...arrow.Field) *sharedTable {
	t.Helper()
	stored := destinationtest.NewIcebergTable(t, nil)
	return &sharedTable{
		IcebergTable: stored,
		destination:  &icebergDestination{config: &Config{}, java: sharedJVM(t)},
		settings:     testSettings(stored.Namespace, stored.Name, mode, columns...),
	}
}

// open opens the table with the settings as they are now, and closes it when the test ends.
func (s *sharedTable) open(t *testing.T) *icebergTable {
	t.Helper()
	table, err := s.destination.OpenTable(t.Context(), s.settings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = table.Close(context.Background()) })
	return table.(*icebergTable)
}

// openIndexed opens the table with index in place of its row index on disk.
func (s *sharedTable) openIndexed(t *testing.T, index *destinationtest.MemoryIndex) *icebergTable {
	t.Helper()
	table := s.open(t)
	require.NoError(t, table.index.Close())
	table.index = index
	return table
}

// openAsOther opens the same table as another sync does, with a row index of its own.
func (s *sharedTable) openAsOther(t *testing.T) *icebergTable {
	t.Helper()
	other := *s
	other.settings.Ref.Key += "-other"
	return other.open(t)
}

// unitID is the ID of the test's unit name: the JVM keys its sessions by it, for every test.
func (s *sharedTable) unitID(name string) string { return s.Namespace + "_" + name }

// writer starts a unit on table, and aborts it when the test ends before its commit.
func (s *sharedTable) writer(t *testing.T, table *icebergTable, name string, backfill bool) (*icebergWriter, *types.MetadataState) {
	t.Helper()
	writer, state, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: s.unitID(name), Backfill: backfill})
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Abort(context.Background()) })
	return writer.(*icebergWriter), state
}

// backfill commits rows as one backfill chunk.
func (s *sharedTable) backfill(t *testing.T, table *icebergTable, name string, rows ...testRow) {
	t.Helper()
	writer, _ := s.writer(t, table, name, true)
	require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), rows...)))
	require.NoError(t, writer.Commit(t.Context(), nil))
}

// change commits rows as one CDC unit, with state.
func (s *sharedTable) change(t *testing.T, table *icebergTable, name string, state *types.MetadataState, rows ...testRow) {
	t.Helper()
	writer, _ := s.writer(t, table, name, false)
	require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), rows...)))
	require.NoError(t, writer.Commit(t.Context(), state))
}

// describe is what the catalog says of the table now: its snapshot, schema and olake_2pc state.
func (s *sharedTable) describe(t *testing.T) *openedTable {
	t.Helper()
	request, err := s.destination.createTableRequest(s.settings)
	require.NoError(t, err)
	session, opened, err := s.destination.java.OpenSession(t.Context(), s.unitID("describe"), request, false)
	require.NoError(t, err)
	require.NoError(t, s.destination.java.CloseSession(t.Context(), session))
	return opened
}

// requireIndexed checks that the table's row index is at the table's snapshot and has every live row
// where it is stored.
func (s *sharedTable) requireIndexed(t *testing.T, table *icebergTable) {
	t.Helper()
	checkpoint, err := table.index.LastCommittedSnapshot()
	require.NoError(t, err)
	require.Equal(t, s.describe(t).snapshotID, checkpoint)
	for id, want := range s.Files(t).Locations {
		location, found, err := table.index.Lookup(id)
		require.NoError(t, err)
		require.True(t, found, "row %s is indexed", id)
		require.Equal(t, want, location, "row %s", id)
	}
}

// liveRows are the table's rows once its deletes apply, each as its _olake_id, _op_type and columns.
func (s *sharedTable) liveRows(t *testing.T, columns ...string) []string {
	t.Helper()
	return rowTexts(s.Files(t).Live, append([]string{constants.OlakeID, constants.OpType}, columns...)...)
}

// rowTexts is each row's columns joined by colons, sorted.
func rowTexts(rows []map[string]any, columns ...string) []string {
	texts := make([]string, 0, len(rows))
	for _, stored := range rows {
		values := make([]string, 0, len(columns))
		for _, column := range columns {
			switch value := stored[column].(type) {
			case nil:
				values = append(values, "null")
			case float64: // every number of a row read back
				values = append(values, strconv.FormatFloat(value, 'f', -1, 64))
			default:
				values = append(values, fmt.Sprint(value))
			}
		}
		texts = append(texts, strings.Join(values, ":"))
	}
	slices.Sort(texts)
	return texts
}

// partitionBy is one partition field per column, each with transform.
func partitionBy(transform string, columns ...string) []destination.PartitionField {
	fields := make([]destination.PartitionField, 0, len(columns))
	for _, column := range columns {
		fields = append(fields, destination.PartitionField{Column: column, Source: column, Args: []string{transform}})
	}
	return fields
}

// canceledContext is a context canceled before its first use.
func canceledContext(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

// fieldOf is the named field of schema.
func fieldOf(t *testing.T, schema *arrow.Schema, name string) arrow.Field {
	t.Helper()
	found := schema.FieldIndices(name)
	require.Len(t, found, 1, "column %s in %s", name, schema)
	return schema.Field(found[0])
}

// withFields is schema with fields added, or in place of its fields of the same name.
func withFields(schema *arrow.Schema, fields ...arrow.Field) *arrow.Schema {
	merged := slices.Clone(schema.Fields())
	for _, field := range fields {
		if found := schema.FieldIndices(field.Name); len(found) > 0 {
			merged[found[0]].Type = field.Type
			continue
		}
		merged = append(merged, field)
	}
	return arrow.NewSchema(merged, nil)
}

// tsCol is a timestamptz column.
func tsCol(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true}
}

func longCol(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64, Nullable: true}
}

// lossyJava sits between the engine and the JVM: it forwards every call, and on demand drops the
// answer of the next commit after the JVM applied it.
type lossyJava struct {
	javaClients
	mu         sync.Mutex
	loseCommit bool
}

func (l *lossyJava) loseNextCommitAnswer() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.loseCommit = true
}

func (l *lossyJava) IcebergAPI(ctx context.Context, in *proto.ArrowPayload, opts ...grpc.CallOption,
) (*proto.ArrowIngestResponse, error) {
	response, err := l.javaClients.IcebergAPI(ctx, in, opts...)
	l.mu.Lock()
	lose := l.loseCommit && in.GetType() == proto.ArrowPayload_REGISTER_AND_COMMIT
	if lose {
		l.loseCommit = false
	}
	l.mu.Unlock()
	if lose && err == nil {
		return nil, status.Error(codes.DeadlineExceeded, "the commit's answer was lost")
	}
	return response, err
}

// TestIcebergOpenTable opens a new table and reads back the schema the catalog created.
func TestIcebergOpenTable(t *testing.T) {
	testCases := []struct {
		name      string
		columns   []arrow.Field
		raw       bool
		partition []destination.PartitionField
		mode      types.UpdateType
		canceled  bool
		// want is the table's schema besides the olake columns, as the writer reports it back.
		want map[string]arrow.DataType
		// wantPartition are the names of the table's partition fields.
		wantPartition []string
		wantErr       string
	}{
		{
			name:    "creates a table that keeps each record in one data column",
			columns: []arrow.Field{strCol(constants.StringifiedData)},
			raw:     true,
			want:    map[string]arrow.DataType{constants.StringifiedData: arrow.BinaryTypes.String},
		},
		{
			name:    "creates a column for each field when normalization is on",
			columns: []arrow.Field{longCol("id"), strCol("name")},
			want:    map[string]arrow.DataType{"id": arrow.PrimitiveTypes.Int64, "name": arrow.BinaryTypes.String},
		},
		{
			name:          "a table partitioned without normalization keeps its partition column",
			columns:       []arrow.Field{strCol(constants.StringifiedData), longCol("id")},
			raw:           true,
			partition:     partitionBy("identity", "id"),
			want:          map[string]arrow.DataType{constants.StringifiedData: arrow.BinaryTypes.String, "id": arrow.PrimitiveTypes.Int64},
			wantPartition: []string{"id"},
		},
		{
			name:          "partitions a normalized table by a transform of the sync time",
			columns:       []arrow.Field{longCol("id"), strCol("name")},
			partition:     slices.Concat(partitionBy("day", constants.OlakeTimestamp), partitionBy("bucket[4]", "name")),
			want:          map[string]arrow.DataType{"id": arrow.PrimitiveTypes.Int64, "name": arrow.BinaryTypes.String},
			wantPartition: []string{"_olake_timestamp_day", "name_bucket"},
		},
		{
			name:     "a canceled open fails",
			columns:  []arrow.Field{longCol("id")},
			canceled: true,
			wantErr:  "failed to load or create table",
		},
		{
			name:    "an update type the writer does not know fails",
			columns: []arrow.Field{longCol("id")},
			mode:    "unknown",
			wantErr: "failed to load or create table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mode := tc.mode
			if mode == "" {
				mode = types.UpdateTypeEquality
			}
			shared := newSharedTable(t, mode, tc.columns...)
			shared.settings.Raw, shared.settings.Partition = tc.raw, tc.partition
			if tc.wantErr != "" {
				ctx := t.Context()
				if tc.canceled {
					ctx = canceledContext(t)
				}
				_, err := shared.destination.OpenTable(ctx, shared.settings)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			table := shared.open(t)
			want := map[string]arrow.DataType{
				constants.OlakeID:        arrow.BinaryTypes.String,
				constants.OpType:         arrow.BinaryTypes.String,
				constants.OlakeTimestamp: arrow.FixedWidthTypes.Timestamp_us,
				constants.CdcTimestamp:   arrow.FixedWidthTypes.Timestamp_us,
			}
			maps.Copy(want, tc.want)
			got := map[string]arrow.DataType{}
			for _, field := range table.Schema().Fields() {
				got[field.Name] = field.Type
				_, hasID := fieldID(field)
				require.True(t, hasID, "column %s has a field ID", field.Name)
			}
			require.Len(t, got, len(want))
			for name, dataType := range want {
				require.Contains(t, got, name)
				require.Equal(t, dataType.ID(), got[name].ID(), "column %s is %s, want %s", name, got[name], dataType)
			}
			require.False(t, fieldOf(t, table.Schema(), constants.OlakeID).Nullable, "_olake_id is the identifier: required")
			var partition []string
			for _, field := range shared.describe(t).description.GetPartitionFields() {
				partition = append(partition, field.GetName())
			}
			require.Equal(t, tc.wantPartition, partition)
			// Opening an existing table keeps its schema and field IDs.
			require.True(t, shared.open(t).Schema().Equal(table.Schema()))
		})
	}
}

// TestIcebergCheck: a check makes its table and commits nothing to it.
func TestIcebergCheck(t *testing.T) {
	stored := destinationtest.NewIcebergTable(t, nil)
	ownCheckTable(t, stored.Namespace)
	dest := &icebergDestination{config: &Config{}, java: sharedJVM(t)}

	require.ErrorContains(t, dest.Check(canceledContext(t)), "failed to create or get table")

	name := stored.Namespace + "_test_olake"
	checked := &destinationtest.IcebergTable{Namespace: name, Name: name}
	for range 2 { // the second check finds the table of the first
		require.NoError(t, dest.Check(t.Context()))
		require.Empty(t, checked.Files(t).Data)
	}
}

// TestIcebergDropTables drops tables with their row index; a table opened again after a drop starts
// over, without the column and the rows it had.
func TestIcebergDropTables(t *testing.T) {
	testCases := []struct {
		name string
		// created makes the table, with a row, before the drop.
		created bool
		// dropped names the table to DropTables; otherwise it gets none.
		dropped  bool
		canceled bool
		// wantKept is whether the table still has its extra column and its row.
		wantKept bool
		wantErr  string
	}{
		{name: "drops the table and its row index", created: true, dropped: true},
		{name: "no tables drop nothing", created: true, wantKept: true},
		{name: "dropping a table that does not exist succeeds", dropped: true},
		{name: "a canceled drop fails and keeps the table", created: true, dropped: true, canceled: true, wantKept: true, wantErr: "failed to drop table"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, types.UpdateTypePosition, intCol("n"), strCol("extra"))
			if tc.created {
				table := shared.open(t)
				shared.backfill(t, table, "chunk", testRow{constants.OlakeID: "a", "n": 1})
				require.NoError(t, table.Close(t.Context()))
				require.Len(t, indexFolders(t, shared.Namespace), 1)
			}
			var refs []destination.TableRef
			if tc.dropped {
				refs = append(refs, shared.settings.Ref)
			}
			ctx := t.Context()
			if tc.canceled {
				ctx = canceledContext(t)
			}

			err := shared.destination.DropTables(ctx, refs)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			if tc.dropped {
				require.Empty(t, indexFolders(t, shared.Namespace))
			}
			shared.settings.Schema = testSettings("", "", "", intCol("n")).Schema
			table := shared.open(t)
			require.Equal(t, tc.wantKept, table.Schema().HasField("extra"))
			require.Equal(t, tc.wantKept, shared.describe(t).snapshotID != 0)
			if tc.wantKept {
				// The next unit indexes the table again when the drop took its index.
				shared.writer(t, table, "next", false)
				shared.requireIndexed(t, table)
			}
		})
	}
}

// indexFolders lists the row indexes on disk of a namespace.
func indexFolders(t *testing.T, namespace string) []string {
	t.Helper()
	folders, err := filepath.Glob(filepath.Join(os.Getenv(constants.IndexDBDir), namespace, "*"))
	require.NoError(t, err)
	return folders
}

// TestIcebergReconcileTableIndex starts a unit on a table whose row index is behind it, or whose
// equality deletes the stream's new update type cannot use.
func TestIcebergReconcileTableIndex(t *testing.T) {
	testCases := []struct {
		name string
		mode types.UpdateType
		// previousMode is the update type of the syncs before this one, when it differs.
		previousMode types.UpdateType
		// committed is whether earlier syncs committed rows a and b, and changed whether one then changed a and added c.
		committed bool
		changed   bool
		// indexed has the row index hold the rows of the first commit already.
		indexed bool
		// wantRebuilt is whether the index is emptied first, and wantDeleted how many rows are deleted by position.
		wantRebuilt bool
		wantDeleted int
	}{
		{name: "leaves the index of an empty table as it is", mode: types.UpdateTypePosition},
		{name: "leaves an index at the table's snapshot as it is", mode: types.UpdateTypePosition, committed: true, indexed: true},
		{name: "rebuilds an index that has none of the table's rows", mode: types.UpdateTypePosition, committed: true, wantRebuilt: true},
		{name: "adds only the rows committed since the index's snapshot", mode: types.UpdateTypePosition, committed: true, changed: true, indexed: true, wantDeleted: 1},
		{name: "the same with deletion vectors", mode: types.UpdateTypeDeletionVector, committed: true, changed: true, indexed: true, wantDeleted: 1},
		{name: "a stream that moves to positional deletes rewrites the table's equality deletes", mode: types.UpdateTypePosition, previousMode: types.UpdateTypeEquality, committed: true, changed: true, wantRebuilt: true, wantDeleted: 1},
		{name: "a stream that moves to deletion vectors rewrites the table's equality deletes", mode: types.UpdateTypeDeletionVector, previousMode: types.UpdateTypeEquality, committed: true, changed: true, wantRebuilt: true, wantDeleted: 1},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, tc.mode, intCol("n"))
			index := &destinationtest.MemoryIndex{}
			if tc.previousMode != "" {
				shared.settings.UpdateType = tc.previousMode
			}
			if tc.committed {
				earlier := shared.open(t)
				if tc.indexed {
					require.NoError(t, earlier.index.Close())
					earlier.index = index
				}
				shared.backfill(t, earlier, "chunk", testRow{constants.OlakeID: "a", "n": 1}, testRow{constants.OlakeID: "b", "n": 2})
				require.NoError(t, earlier.Close(t.Context()))
				index.Truncated = false
			}
			if tc.changed {
				other := shared.openAsOther(t)
				shared.change(t, other, "changes", cdcState(false, "1"),
					testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 10}, testRow{constants.OlakeID: "c", constants.OpType: "c", "n": 3})
			}
			if tc.previousMode != "" {
				// Right after a backfill an insert deletes by key too: the backfill may have read its row.
				require.ElementsMatch(t, []string{"a", "c"}, shared.Files(t).DeletedIDs)
			}

			shared.settings.UpdateType = tc.mode
			table := shared.openIndexed(t, index)
			writer, state := shared.writer(t, table, "cdc", false)

			require.Equal(t, tc.wantRebuilt, index.Truncated)
			if !tc.committed {
				require.Empty(t, index.Rows)
				require.Zero(t, index.SnapshotID)
				return
			}
			want := []string{"a:r:1", "b:r:2"}
			if tc.changed {
				want = []string{"a:u:10", "b:r:2", "c:c:3"}
				require.Equal(t, `{"lsn":"1"}`, state.State, "a rewrite keeps the sync's state")
			}
			files := shared.Files(t)
			require.Equal(t, want, rowTexts(files.Live, constants.OlakeID, constants.OpType, "n"))
			require.Len(t, files.DeletedRows, tc.wantDeleted)
			require.Empty(t, files.DeletedIDs)
			require.Equal(t, files.Locations, index.Rows)
			require.Equal(t, shared.describe(t).snapshotID, index.SnapshotID)

			// The unit finds the rows of every earlier commit through the index.
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(),
				testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 11}, testRow{constants.OlakeID: "b", constants.OpType: "d", "n": 2})))
			require.NoError(t, writer.Commit(t.Context(), cdcState(false, "2")))
			require.Equal(t, append([]string{"a:u:11", "b:d:2"}, want[2:]...), shared.liveRows(t, "n"))
			shared.requireIndexed(t, table)
		})
	}
}

// TestIcebergBrokenIndex runs units on a row index that fails: a unit fails before its commit, never
// after it, and the next unit finds the index as the table is.
func TestIcebergBrokenIndex(t *testing.T) {
	testCases := []struct {
		name string
		// atStart fails the index before the unit starts; otherwise once it has.
		atStart bool
		failing string
		// wantErr is the start's error, wantWriteErr the write's and wantCommitErr the commit's.
		wantErr       string
		wantWriteErr  string
		wantCommitErr string
	}{
		{name: "an index that cannot report its snapshot fails the start", atStart: true, failing: "LastCommittedSnapshot", wantErr: "failed to read stream index checkpoint"},
		{name: "an index that cannot be emptied fails the start", atStart: true, failing: "Truncate", wantErr: "failed to empty stream index"},
		{name: "an index that cannot take the table's rows fails the start", atStart: true, failing: "Commit", wantErr: "failed to checkpoint stream index"},
		{name: "an index that cannot look a row up fails the write", failing: "Lookup", wantWriteErr: "failed to look up row[a]"},
		{name: "an index that cannot report its snapshot fails the commit", failing: "LastCommittedSnapshot", wantCommitErr: "failed to read the row index checkpoint"},
		{name: "an index that cannot take the unit's rows keeps the commit", failing: "Commit"},
	}
	for _, mode := range []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		for _, tc := range testCases {
			t.Run(string(mode)+": "+tc.name, func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, mode, intCol("n"))
				earlier := shared.open(t)
				shared.backfill(t, earlier, "chunk", testRow{constants.OlakeID: "a", "n": 1})
				require.NoError(t, earlier.Close(t.Context()))
				snapshot := shared.describe(t).snapshotID
				index := &destinationtest.MemoryIndex{}
				table := shared.openIndexed(t, index)
				update := testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 2}

				if tc.atStart {
					index.Failing = tc.failing
					_, _, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: shared.unitID("cdc")})
					require.ErrorIs(t, err, destinationtest.ErrIndexUnavailable)
					require.ErrorContains(t, err, tc.wantErr)
				} else {
					writer, _ := shared.writer(t, table, "cdc", false)
					index.Failing = tc.failing
					err := writer.Write(t.Context(), recordOf(t, table.Schema(), update))
					if tc.wantWriteErr != "" {
						require.ErrorContains(t, err, tc.wantWriteErr)
					} else {
						require.NoError(t, err)
						err = writer.Commit(t.Context(), cdcState(false, "1"))
						if tc.wantCommitErr != "" {
							require.ErrorContains(t, err, tc.wantCommitErr)
						} else {
							require.NoError(t, err, "the data is committed")
							require.Equal(t, []string{"a:u:2"}, shared.liveRows(t, "n"))
							require.Equal(t, snapshot, index.SnapshotID, "the index stayed behind")
							snapshot = shared.describe(t).snapshotID
						}
					}
					require.NoError(t, writer.Abort(t.Context()))
				}
				require.Equal(t, snapshot, shared.describe(t).snapshotID, "a failed unit commits nothing")

				index.Failing = ""
				writer, _ := shared.writer(t, table, "retry", false)
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 3})))
				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "2")))
				require.Equal(t, []string{"a:u:3"}, shared.liveRows(t, "n"))
				shared.requireIndexed(t, table)
			})
		}
	}

	t.Run("a backfill does not look its rows up", func(t *testing.T) {
		t.Parallel()
		shared := newSharedTable(t, types.UpdateTypePosition, intCol("n"))
		table := shared.openIndexed(t, &destinationtest.MemoryIndex{Failing: "Lookup"})
		shared.backfill(t, table, "chunk", testRow{constants.OlakeID: "a", "n": 1}, testRow{constants.OlakeID: "b", "n": 2})
		require.Equal(t, []string{"a:r:1", "b:r:2"}, shared.liveRows(t, "n"))
	})
}

// TestIcebergThread pushes records through the pipeline to a table: a backfill whose second batch
// brings a column, then the changes of a CDC unit. The check's table has a global name, so the test
// does not run in parallel.
func TestIcebergThread(t *testing.T) {
	for _, mode := range updateTypes {
		t.Run(string(mode), func(t *testing.T) {
			stored := destinationtest.NewIcebergTable(t, nil)
			ownCheckTable(t, stored.Namespace)
			stream := usersStream(stored.Namespace, true, usersColumns)
			updateType := string(mode)
			stream.StreamMetadata.UpdateType = &updateType
			dest := &icebergDestination{config: &Config{}, java: sharedJVM(t)}
			// Two records a batch: a Thread writes full batches as they fill, and Close the rest.
			pool, err := pipeline.NewPool(t.Context(), dest, []types.StreamInterface{stream}, 2)
			require.NoError(t, err)
			defer func() { assert.NoError(t, pool.Close(context.Background())) }()
			push := func(name string, backfill bool, state *types.MetadataState, records ...types.RawRecord) {
				thread, _, err := pool.NewThread(t.Context(), stream, pipeline.ThreadOptions{ThreadID: stored.Namespace + name, Backfill: backfill})
				require.NoError(t, err)
				for _, record := range records {
					require.NoError(t, thread.Push(t.Context(), record, 0))
				}
				require.NoError(t, thread.Close(t.Context(), state))
			}
			record := func(id, op string, data map[string]any) types.RawRecord {
				return types.CreateRawRecord(data, map[string]any{constants.OlakeID: id, constants.OpType: op,
					constants.OlakeTimestamp: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)}, nil)
			}

			push("_chunk", true, nil,
				record("1", "r", map[string]any{"id": int64(1), "name": "ada", "address": map[string]any{"city": "x", "zip": []any{1, 2}}}),
				record("2", "r", map[string]any{"id": int64(2), "name": "bo", "address": nil}),
				record("3", "r", map[string]any{"id": int64(3), "name": "cy", "Joined At": "last week"}), // a column the second batch adds
				record("4", "r", map[string]any{"id": int64(4), "address": map[string]any{"city": "y"}}),
				record("5", "r", map[string]any{"id": int64(5), "name": "eve"}))
			columns := []string{constants.OlakeID, constants.OpType, "id", "name", "address", "joined_at"}
			require.Equal(t, []string{
				`1:r:1:ada:{"city":"x","zip":[1,2]}:null`,
				`2:r:2:bo:null:null`,
				`3:r:3:cy:null:last week`,
				`4:r:4:null:{"city":"y"}:null`,
				`5:r:5:eve:null:null`,
			}, rowTexts(stored.Files(t).Live, columns...), "each pushed record is stored once")

			push("_cdc", false, cdcState(false, "1"),
				record("1", "u", map[string]any{"id": int64(1), "name": "ada 2"}),
				record("6", "c", map[string]any{"id": int64(6), "name": "flo"}),
				record("1", "u", map[string]any{"id": int64(1), "name": "ada 3"}), // again, in the next batch
				record("2", "d", map[string]any{"id": int64(2), "name": "bo"}),
				record("6", "u", map[string]any{"id": int64(6), "name": "flo 2"}))
			require.Equal(t, []string{
				`1:u:1:ada 3:null:null`,
				`2:d:2:bo:null:null`,
				`3:r:3:cy:null:last week`,
				`4:r:4:null:{"city":"y"}:null`,
				`5:r:5:eve:null:null`,
				`6:u:6:flo 2:null:null`,
			}, rowTexts(stored.Files(t).Live, columns...))
			require.Equal(t, int64(10), pool.GetStats().ReadCount.Load())
		})
	}
}
