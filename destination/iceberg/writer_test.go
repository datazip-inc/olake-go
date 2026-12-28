package iceberg

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	protobuf "google.golang.org/protobuf/proto"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

const (
	closeSession = "CLOSE_SESSION"
	getOrCreate  = "GET_OR_CREATE_TABLE"
	commitCall   = "REGISTER_AND_COMMIT"
	dvCall       = "DELETION_VECTORS"
	filePath     = "FILEPATH"
)

// committedFile is one FileMetadata of a commit, read back from what Java stored.
func committedFile(t *testing.T, f *fakeJava, m *proto.ArrowPayload_FileMetadata) (arrow.Table, map[string]string) {
	t.Helper()
	data, ok := f.stored()[m.GetFilePath()]
	require.True(t, ok, "%s was uploaded", m.GetFilePath())
	return readParquet(t, data)
}

// filesOf lists a commit's files of one type.
func filesOf(meta *proto.ArrowPayload_Metadata, fileType string) []*proto.ArrowPayload_FileMetadata {
	var out []*proto.ArrowPayload_FileMetadata
	for _, m := range meta.GetFileMetadata() {
		if m.GetFileType() == fileType {
			out = append(out, m)
		}
	}
	return out
}

func TestWriterBackfillCommit(t *testing.T) {
	f := newFakeJava()
	f.description.PartitionFields = []*proto.PartitionSpecField{{SourceColumn: "s", SourceId: 5, Transform: "identity", FieldId: 1000, Name: "s"}}
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))

	w, state := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	assert.Empty(t, state.FullRefreshCommittedIDs)
	ctx := context.Background()
	rec := recordOf(t, table.Schema(),
		testRow{constants.OlakeID: "a", constants.OpType: "r", "n": 1, "s": "x"},
		testRow{constants.OlakeID: "b", constants.OpType: "c", "n": 2, "s": "y"},
		testRow{constants.OlakeID: "c", constants.OpType: "r", "n": 3, "s": "x"},
	)
	require.NoError(t, w.Write(ctx, rec))
	require.NoError(t, w.Commit(ctx, nil))

	// The unit's session opened without upsert (a backfill), committed once, then closed.
	assert.Equal(t, []string{"db-t", "chunk-1"}, f.callsOf(getOrCreate))
	assert.False(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[1].GetUpsert())
	assert.Equal(t, []string{"db-t", "chunk-1"}, f.callsOf(closeSession))
	commits := f.commits()
	require.Len(t, commits, 1)
	c := commits[0]
	assert.Equal(t, "chunk-1", c.GetThreadId())
	assert.Nil(t, c.BaseSnapshotId, "equality mode commits without a base")
	assert.Empty(t, c.GetPayload())

	// One data file per partition, each in its partition's directory, with its values.
	data := filesOf(c, "data")
	require.Len(t, data, 2)
	byPartition := map[string]*proto.ArrowPayload_FileMetadata{}
	for _, m := range data {
		require.Len(t, m.GetPartitionValues(), 1)
		byPartition[m.GetPartitionValues()[0].GetStringValue()] = m
	}
	assert.Equal(t, int64(2), byPartition["x"].GetRecordCount())
	assert.Contains(t, byPartition["x"].GetFilePath(), "/data/s=x/")
	assert.Equal(t, int64(1), byPartition["y"].GetRecordCount())

	rows, kv := committedFile(t, f, byPartition["x"])
	assert.Equal(t, []string{"a", "c"}, columnStrings(t, rows, constants.OlakeID))
	assert.Contains(t, kv["iceberg.schema"], `"identifier-field-ids":[1]`)
	rows, _ = committedFile(t, f, byPartition["y"])
	assert.Equal(t, []string{"c"}, columnStrings(t, rows, constants.OpType))

	// Every file went up whole, once, on the unit's session.
	uploads := f.uploads()
	require.NotEmpty(t, uploads)
	for _, u := range uploads {
		assert.Equal(t, "chunk-1", u.GetMetadata().GetThreadId())
		assert.Contains(t, f.stored(), u.GetMetadata().GetFileUpload().GetFilePath())
	}
}

// A position-mode table: the backfill's rows reach the row index; a CDC unit's update deletes the
// committed copy with a position delete that names its data file, and commits with the index
// checkpoint as base and the unit's state.
func TestWriterPositionDeletes(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypePosition))
	ctx := context.Background()

	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1", "b:r:2")))
	require.NoError(t, w.Commit(ctx, nil))
	backfill := f.commits()[0]
	require.NotNil(t, backfill.BaseSnapshotId, "index modes commit with a base")
	assert.Equal(t, int64(0), backfill.GetBaseSnapshotId())
	checkpoint, err := table.index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, int64(1), checkpoint, "the index moved to the commit's snapshot")
	dataPath := filesOf(backfill, "data")[0].GetFilePath()

	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	assert.True(t, f.requests(proto.IcebergPayload_GET_OR_CREATE_TABLE)[2].GetUpsert())
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "b:u:20", "z:d:0")))
	state := cdcState(false, "1")
	require.NoError(t, w.Commit(ctx, state))

	c := f.commits()[1]
	require.NotNil(t, c.BaseSnapshotId)
	assert.Equal(t, int64(1), c.GetBaseSnapshotId())
	assert.JSONEq(t, stateJSON(t, *state), c.GetPayload())
	pos := filesOf(c, "positionalDelete")
	require.Len(t, pos, 1)
	assert.Equal(t, int64(1), pos[0].GetRecordCount())
	rows, kv := committedFile(t, f, pos[0])
	assert.Equal(t, []string{dataPath}, columnStrings(t, rows, "file_path"))
	assert.Equal(t, []string{"1"}, columnStrings(t, rows, "pos"))
	assert.Contains(t, kv["iceberg.schema"], `"file_path"`)
	require.Len(t, filesOf(c, "data"), 1)
	assert.Empty(t, filesOf(c, "equalityDelete"))

	checkpoint, err = table.index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, int64(2), checkpoint)
	loc, ok, err := table.index.Lookup("b")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, filesOf(c, "data")[0].GetFilePath(), loc.FilePath, "the index points at the new copy")
}

// Equality mode: a key the table may hold gets an equality delete; a key this unit wrote earlier
// gets a position delete of its own row instead.
func TestWriterEqualityDeletes(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()
	f.state = stateJSON(t, types.MetadataState{DedupInserts: new(false)})

	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:u:1", "b:d:2")))
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:u:10", "c:c:3"))) // a again: this unit's own copy
	require.NoError(t, w.Commit(ctx, cdcState(false, "9")))

	c := f.commits()[0]
	assert.Nil(t, c.BaseSnapshotId)
	data := filesOf(c, "data")
	require.Len(t, data, 1)
	assert.Equal(t, int64(4), data[0].GetRecordCount())
	eq := filesOf(c, "equalityDelete")
	require.Len(t, eq, 1)
	rows, kv := committedFile(t, f, eq[0])
	assert.Equal(t, []string{"a", "b"}, columnStrings(t, rows, constants.OlakeID), "c is an insert: window closed")
	assert.Equal(t, "equality", kv["delete-type"])
	assert.Equal(t, "1", kv["delete-field-ids"])
	pos := filesOf(c, "positionalDelete")
	require.Len(t, pos, 1)
	rows, _ = committedFile(t, f, pos[0])
	assert.Equal(t, []string{"0"}, columnStrings(t, rows, "pos"), "a's first copy, row 0 of this unit's file")
}

// One unit changes two keys twice, with a new data file in between, so its deletes hit two data
// files of one partition: equality mode writes a delete file per data file, position mode one per
// partition, deletion-vector mode a vector per data file.
func TestWriterPositionDeleteGranularity(t *testing.T) {
	for mode, perDataFile := range map[types.UpdateType]bool{
		types.UpdateTypeEquality: true, types.UpdateTypePosition: false, types.UpdateTypeDeletionVector: true,
	} {
		t.Run(string(mode), func(t *testing.T) {
			f := newFakeJava()
			if mode == types.UpdateTypeDeletionVector {
				f.description.FormatVersion = 3
			}
			table := openFake(t, fakeDestination(t, f), fakeSettings(mode))
			ctx := context.Background()
			w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
			require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:u:1")))
			first, _, err := w.earlier("a", false)
			require.NoError(t, err)
			require.NoError(t, w.dataFiles.Flush(ctx, []string{first.location.FilePath}))
			require.NoError(t, w.Write(ctx, fakeRows(t, table, "b:u:2")))
			require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:u:10", "b:u:20")))
			require.NoError(t, w.Commit(ctx, cdcState(false, "9")))

			c := f.commits()[0]
			var data []string
			for _, m := range filesOf(c, "data") {
				data = append(data, m.GetFilePath())
			}
			slices.Sort(data)
			require.Len(t, data, 2)
			var deletes [][]string // the data files each delete file, or vector, points at
			for _, m := range filesOf(c, "positionalDelete") {
				rows, _ := committedFile(t, f, m)
				deletes = append(deletes, columnStrings(t, rows, "file_path"))
			}
			for _, p := range f.arrow {
				for _, e := range p.GetMetadata().GetDeletionVectors().GetEntries() {
					deletes = append(deletes, []string{e.GetDataFilePath()})
				}
			}
			want := [][]string{data}
			if perDataFile {
				want = [][]string{{data[0]}, {data[1]}}
			}
			assert.ElementsMatch(t, want, deletes)
		})
	}
}

// The insert window: open, a c of a key the table holds replaces it; an unmatched update is
// stored as an insert when the stream asks for it.
func TestWriterOpPatching(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	settings := fakeSettings(types.UpdateTypePosition)
	settings.UnmatchedUpdateAsInsert = true
	table := openFake(t, d, settings)
	ctx := context.Background()

	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1")))
	require.NoError(t, w.Commit(ctx, nil))

	w, state := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	assert.Nil(t, state.DedupInserts, "no window state yet: open")
	assert.True(t, w.rules.insertWindowOpen)
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:c:2", "u:u:3")))
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))

	c := f.commits()[1]
	rows, _ := committedFile(t, f, filesOf(c, "data")[0])
	assert.Equal(t, []string{"a", "u"}, columnStrings(t, rows, constants.OlakeID))
	assert.Equal(t, []string{"c", "c"}, columnStrings(t, rows, constants.OpType), "the unmatched u is stored as c")
	require.Len(t, filesOf(c, "positionalDelete"), 1, "a's backfilled copy is deleted")

	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-2"})
	assert.False(t, w.rules.insertWindowOpen, "the last unit closed the window")
	require.NoError(t, w.Abort(ctx))
}

func TestWriterDeletionVectors(t *testing.T) {
	f := newFakeJava()
	f.description.FormatVersion = 3
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeDeletionVector))
	ctx := context.Background()

	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1", "b:r:2", "c:r:3")))
	require.NoError(t, w.Commit(ctx, nil))
	dataPath := filesOf(f.commits()[0], "data")[0].GetFilePath()

	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "c:d:3", "a:u:10")))
	assert.Empty(t, f.callsOf(dvCall), "positions wait for the batch size or the commit")
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))

	assert.Equal(t, []string{"cdc-1"}, f.callsOf(dvCall))
	var batch *proto.ArrowPayload_DeletionVectorBatch
	for _, p := range f.arrow {
		if p.GetType() == proto.ArrowPayload_DELETION_VECTORS {
			batch = p.GetMetadata().GetDeletionVectors()
		}
	}
	require.Len(t, batch.GetEntries(), 1)
	assert.Equal(t, dataPath, batch.GetEntries()[0].GetDataFilePath())
	assert.Equal(t, []int64{2, 0}, batch.GetEntries()[0].GetPositions())
	c := f.commits()[1]
	assert.Empty(t, filesOf(c, "positionalDelete"))
	assert.Empty(t, filesOf(c, "equalityDelete"))
	assert.Equal(t, int64(1), c.GetBaseSnapshotId())

	// A unit whose only change is deletion vectors still commits.
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-2"})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "b:d:2")))
	require.NoError(t, w.Commit(ctx, nil))
	require.Len(t, f.commits(), 3)
}

func TestDVPositionsBatches(t *testing.T) {
	f := newFakeJava()
	java := &serverInstance{clients: f}
	ctx := context.Background()
	dvs := newDVPositions(java, javaSession{id: "w"})
	assert.True(t, dvs.empty())
	var nilDVs *dvPositions
	assert.True(t, nilDVs.empty())
	require.NoError(t, nilDVs.flush(ctx))

	p1 := filewriter.Partition{Key: "1", Values: []any{"x"}}
	p2 := filewriter.Partition{Key: "2", Values: []any{"y"}}
	for i := range deletionVectorBatchSize - 1 {
		path := "s3://b/f2.parquet"
		part := p2
		if i%2 == 0 {
			path, part = "s3://b/f1.parquet", p1
		}
		require.NoError(t, dvs.add(ctx, rowReference{location: types.RowLocation{FilePath: path, Position: int64(i)}, partition: part}))
	}
	assert.Empty(t, f.callsOf(dvCall))
	assert.False(t, dvs.empty())
	// The first partition a file's positions came with is the one its entry carries.
	require.NoError(t, dvs.add(ctx, rowReference{location: types.RowLocation{FilePath: "s3://b/f1.parquet", Position: 1}, partition: p2}))
	require.Equal(t, []string{"w"}, f.callsOf(dvCall), "sent at the batch size")
	entries := f.arrow[0].GetMetadata().GetDeletionVectors().GetEntries()
	require.Len(t, entries, 2)
	assert.Equal(t, "s3://b/f1.parquet", entries[0].GetDataFilePath(), "sorted by path")
	assert.Equal(t, "x", entries[0].GetPartitionValues()[0].GetStringValue())
	assert.Len(t, entries[0].GetPositions(), deletionVectorBatchSize/2+1)
	assert.Equal(t, "y", entries[1].GetPartitionValues()[0].GetStringValue())

	require.NoError(t, dvs.flush(ctx))
	assert.Len(t, f.callsOf(dvCall), 1, "nothing left to send")
	assert.False(t, dvs.empty(), "Java holds this unit's positions")

	require.NoError(t, dvs.add(ctx, rowReference{location: types.RowLocation{FilePath: "s3://b/f3.parquet"}}))
	f.fail[dvCall] = status.Error(codes.Unavailable, "down")
	err := dvs.flush(ctx)
	require.Error(t, err)
}

// A unit that has nothing to commit makes no commit call; a CDC unit with only state commits the
// state alone.
func TestWriterEmptyUnits(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()

	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table)))
	require.NoError(t, w.Commit(ctx, cdcState(true, "ignored")))
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-0"})
	require.NoError(t, w.Commit(ctx, nil))
	assert.Empty(t, f.commits())
	assert.Empty(t, f.callsOf(filePath))

	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	state := cdcState(false, "7")
	require.NoError(t, w.Commit(ctx, state))
	require.Len(t, f.commits(), 1)
	c := f.commits()[0]
	assert.Empty(t, c.GetFileMetadata())
	assert.JSONEq(t, stateJSON(t, *state), c.GetPayload())
	assert.Equal(t, []string{"db-t", "chunk-1", "cdc-0", "cdc-1"}, f.callsOf(closeSession))
}

// A retried backfill chunk whose ID olake_2pc holds writes and commits nothing.
func TestWriterCommittedChunk(t *testing.T) {
	f := newFakeJava()
	f.state = stateJSON(t, types.MetadataState{FullRefreshCommittedIDs: []string{"chunk-1"}, DedupInserts: new(true)})
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypePosition))
	ctx := context.Background()

	w, state := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	assert.Equal(t, []string{"chunk-1"}, state.FullRefreshCommittedIDs)
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1")))
	require.NoError(t, w.Commit(ctx, nil))
	assert.Empty(t, f.callsOf(filePath))
	assert.Empty(t, f.commits())

	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-2", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "b:r:1")))
	require.NoError(t, w.Commit(ctx, nil))
	assert.Len(t, f.commits(), 1, "another chunk commits")
}

// A failed commit: the error carries its class; Abort keeps the uploaded files, closes the session
// once, and the row index stays where it was.
func TestWriterCommitFailure(t *testing.T) {
	cases := []struct {
		name string
		err  func(t *testing.T) error
	}{
		{"concurrent commit", func(t *testing.T) error { return javaFailure(t, "CommitFailedException", "") }},
		{"validation against the base", func(t *testing.T) error { return javaFailure(t, "ValidationException", "") }},
		{"JVM unreachable", func(*testing.T) error { return status.Error(codes.Unavailable, "down") }},
		{"lost answer", func(*testing.T) error { return status.Error(codes.DeadlineExceeded, "late") }},
		{"catalog state unknown", func(t *testing.T) error { return javaFailure(t, "CommitStateUnknownException", "") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeJava()
			d := fakeDestination(t, f)
			table := openFake(t, d, fakeSettings(types.UpdateTypePosition))
			ctx := context.Background()
			w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
			require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:c:1")))
			f.fail[commitCall] = tc.err(t)

			err := w.Commit(ctx, cdcState(false, "1"))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "table[db.t]")
			assert.Equal(t, []string{"db-t"}, f.callsOf(closeSession), "the session stays open for Abort")

			require.NoError(t, w.Abort(ctx))
			require.NoError(t, w.Abort(ctx))
			assert.Equal(t, []string{"db-t", "cdc-1"}, f.callsOf(closeSession))
			assert.Len(t, f.stored(), 1, "the uploaded file is kept: the commit may have applied")
			checkpoint, err := table.index.LastCommittedSnapshot()
			require.NoError(t, err)
			assert.Zero(t, checkpoint)
			_, found, err := table.index.Lookup("a")
			require.NoError(t, err)
			assert.False(t, found, "the unit's rows never reach the index")
			assert.ErrorIs(t, w.Commit(ctx, nil), errWriterDone)
			assert.ErrorIs(t, w.Write(ctx, fakeRows(t, table, "b:c:1")), errWriterDone)
		})
	}
}

// Java answers a commit without a snapshot (nothing committed, or a snapshot whose parent is not
// the base): the row index stays at its checkpoint, so the next unit scans the gap.
func TestWriterCommitWithoutSnapshotLeavesIndex(t *testing.T) {
	f := newFakeJava()
	f.commitSnap = func(*proto.ArrowPayload) *int64 { return new(int64(0)) }
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypePosition))
	ctx := context.Background()
	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1")))
	require.NoError(t, w.Commit(ctx, nil))
	checkpoint, err := table.index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Zero(t, checkpoint)
	_, found, err := table.index.Lookup("a")
	require.NoError(t, err)
	assert.False(t, found)
}

// CLOSE_SESSION runs after a commit and after an abort, on a context of its own, so a canceled
// unit still closes; its failure never fails the unit.
func TestWriterClosesSession(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()

	f.fail[closeSession] = status.Error(codes.Unavailable, "down")
	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1")))
	require.NoError(t, w.Commit(ctx, nil), "a failed CLOSE_SESSION does not fail a committed unit")
	delete(f.fail, closeSession)

	canceled, cancel := context.WithCancel(ctx)
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:u:2")))
	cancel()
	require.Error(t, w.Commit(canceled, cdcState(false, "1")))
	require.NoError(t, w.Abort(canceled))
	assert.Equal(t, []string{"db-t", "chunk-1", "cdc-1"}, f.callsOf(closeSession))
	assert.NotContains(t, f.canceled, closeSession+" cdc-1", "CLOSE_SESSION ignores the cancel")
	assert.Len(t, f.commits(), 1, "a canceled Commit stops before the commit call")
}

func TestWriterKeyColumns(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()
	s := table.Schema()

	cases := []struct {
		name         string
		rec          func() arrow.RecordBatch
		writeFailure bool
	}{
		{"null _olake_id", func() arrow.RecordBatch {
			return recordOf(t, s, testRow{constants.OlakeID: nil, constants.OpType: "c", "n": 1})
		}, true},
		{"two-byte _op_type", func() arrow.RecordBatch {
			return recordOf(t, s, testRow{constants.OlakeID: "a", constants.OpType: "cu", "n": 1})
		}, true},
		{"empty _op_type", func() arrow.RecordBatch {
			return recordOf(t, s, testRow{constants.OlakeID: "a", constants.OpType: "", "n": 1})
		}, true},
		{"columns out of place", func() arrow.RecordBatch {
			fields := slices.Clone(s.Fields())
			fields[table.idColumn], fields[table.opTypeColumn] = fields[table.opTypeColumn], fields[table.idColumn]
			return recordOf(t, arrow.NewSchema(fields, nil), testRow{constants.OlakeID: "a", constants.OpType: "c"})
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-" + tc.name})
			defer func() { _ = w.Abort(ctx) }()
			err := w.Write(ctx, tc.rec())
			require.Error(t, err)
			assert.Equal(t, tc.writeFailure, destination.IsWriteFailure(err), "%v", err)
		})
	}
	assert.Empty(t, f.callsOf(filePath), "nothing was written")
}

// EvolveSchema sends only the new or wider columns, on the Writer's own session; the answer is
// published; a second Writer asking for the same finds nothing to do; a refused change is a
// SchemaConflict, from Go's own check or from Java.
func TestWriterEvolveSchema(t *testing.T) {
	f := newFakeJava()
	f.evolve = func(in *proto.IcebergPayload) (*proto.IcebergSchema, error) {
		next := protoClone(f.schema)
		next.SchemaId++
		for _, c := range in.GetMetadata().GetSchema() {
			if c.GetKey() == "n" {
				next.Fields[3].Type = c.GetIceType()
				continue
			}
			next.Fields = append(next.Fields, &proto.IcebergField{Id: next.Fields[len(next.Fields)-1].GetId() + 1, Name: c.GetKey(), Type: c.GetIceType()})
		}
		return next, nil
	}
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()
	old := table.Schema()

	fields := slices.Clone(old.Fields())
	fields[old.FieldIndices("n")[0]].Type = arrow.PrimitiveTypes.Int64
	fields = append(fields, arrow.Field{Name: "extra", Type: arrow.PrimitiveTypes.Float64, Nullable: true})
	proposed := arrow.NewSchema(fields, nil)

	const writers = 8
	ws := make([]*icebergWriter, writers)
	for i := range ws {
		ws[i], _ = newFakeWriter(t, table, destination.WriterOptions{ID: "w" + string(rune('a'+i))})
	}
	got := make([]*arrow.Schema, writers)
	var wg sync.WaitGroup
	for i, w := range ws {
		wg.Go(func() {
			s, err := w.EvolveSchema(ctx, proposed)
			assert.NoError(t, err)
			got[i] = s
		})
	}
	wg.Wait()
	evolves := f.requests(proto.IcebergPayload_EVOLVE_SCHEMA)
	require.Len(t, evolves, 1, "one Writer evolves; the others find the change made")
	assert.True(t, evolves[0].GetSchemaOnly())
	sent := map[string]string{}
	for _, c := range evolves[0].GetSchema() {
		sent[c.GetKey()] = c.GetIceType()
	}
	assert.Equal(t, map[string]string{"n": "long", "extra": "double"}, sent)
	evolved := table.Schema()
	for _, s := range got {
		assert.Same(t, evolved, s)
	}
	id, ok := fieldID(evolved.Field(evolved.FieldIndices("extra")[0]))
	assert.True(t, ok)
	assert.Equal(t, 6, id)
	schemaID, _ := schemaVersion(evolved)
	assert.Equal(t, int32(1), schemaID)

	// A narrower proposal fits the column: nothing to do. An incompatible one Go refuses without
	// asking Java.
	narrower := slices.Clone(evolved.Fields())
	narrower[evolved.FieldIndices("n")[0]].Type = arrow.PrimitiveTypes.Int32
	s, err := ws[0].EvolveSchema(ctx, arrow.NewSchema(narrower, nil))
	require.NoError(t, err)
	assert.Same(t, evolved, s)
	bad := slices.Clone(evolved.Fields())
	bad[evolved.FieldIndices("n")[0]].Type = arrow.BinaryTypes.String
	_, err = ws[0].EvolveSchema(ctx, arrow.NewSchema(bad, nil))
	require.Error(t, err)
	assert.Len(t, f.requests(proto.IcebergPayload_EVOLVE_SCHEMA), 1)

	// Java refuses: still a SchemaConflict, and the published schema stays.
	f.evolve = func(*proto.IcebergPayload) (*proto.IcebergSchema, error) {
		return nil, javaFailure(t, "IllegalArgumentException", "")
	}
	more := append(slices.Clone(evolved.Fields()), strCol("another"))
	_, err = ws[1].EvolveSchema(ctx, arrow.NewSchema(more, nil))
	require.Error(t, err)
	assert.Same(t, evolved, table.Schema())

	// A record of the older schema is still written as it is, next to the new one.
	w := ws[2]
	require.NoError(t, w.Write(ctx, recordOf(t, old, testRow{constants.OlakeID: "a", constants.OpType: "c", "n": 1})))
	require.NoError(t, w.Write(ctx, recordOf(t, evolved, testRow{constants.OlakeID: "b", constants.OpType: "c", "n": 2})))
	require.NoError(t, w.Commit(ctx, nil))
	data := filesOf(f.commits()[0], "data")
	require.Len(t, data, 2, "a file per schema")
	for _, m := range data {
		_, kv := committedFile(t, f, m)
		assert.Contains(t, kv["iceberg.schema"], `"schema-id"`)
	}
	for _, w := range ws {
		require.NoError(t, w.Abort(ctx))
	}
	_, err = ws[0].EvolveSchema(ctx, proposed)
	assert.ErrorIs(t, err, errWriterDone)
}

func TestNewWriterCatchesUpTheIndex(t *testing.T) {
	ctx := context.Background()
	entries := func(keys ...string) []*proto.TableIndexScanBatch_Entry {
		var out []*proto.TableIndexScanBatch_Entry
		for i, k := range keys {
			out = append(out, &proto.TableIndexScanBatch_Entry{OlakeId: k, FilePath: "s3://b/f.parquet", Position: int64(i)})
		}
		return out
	}
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypePosition))

	// An empty table and an empty index agree: no scan.
	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "u1"})
	require.NoError(t, w.Abort(ctx))
	assert.Empty(t, f.scans)

	// The table moved and the index has no checkpoint: a full scan into an emptied index.
	f.snapshot, f.scanRows = 5, entries("a", "b", "c")
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "u2"})
	require.NoError(t, w.Abort(ctx))
	require.Len(t, f.scans, 1)
	assert.Nil(t, f.scans[0].FromSnapshotId)
	assert.Equal(t, "u2", f.scans[0].GetThreadId(), "on the new Writer's session")
	checkpoint, err := table.index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, int64(5), checkpoint)
	loc, ok, err := table.index.Lookup("c")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, int64(2), loc.Position)

	// Equal: nothing.
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "u3"})
	require.NoError(t, w.Abort(ctx))
	assert.Len(t, f.scans, 1)

	// Behind: an incremental scan from the checkpoint.
	f.snapshot, f.scanRows = 7, entries("d")
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "u4"})
	require.NoError(t, w.Abort(ctx))
	require.Len(t, f.scans, 2)
	require.NotNil(t, f.scans[1].FromSnapshotId)
	assert.Equal(t, int64(5), f.scans[1].GetFromSnapshotId())
	_, ok, err = table.index.Lookup("a")
	require.NoError(t, err)
	assert.True(t, ok, "an incremental scan keeps what the index had")

	// Equality deletes left by an equality-mode run: migrated into this mode first, then scanned.
	f.hasEqDeletes, f.scanRows = true, entries("e")
	w, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "u5"})
	require.NoError(t, w.Abort(ctx))
	require.Len(t, f.migrates, 1)
	assert.Equal(t, proto.IcebergPayload_DELETE_MODE_POSITION, f.migrates[0].GetTargetMode())
	require.Len(t, f.scans, 3)

	// A failed scan fails NewWriter and closes the session it opened.
	f.snapshot++
	f.fail[failScan] = status.Error(codes.Unavailable, "down")
	_, _, err = table.NewWriter(ctx, destination.WriterOptions{ID: "u6"})
	require.Error(t, err)
	assert.Contains(t, f.callsOf(closeSession), "u6")
}

func TestNewWriterErrors(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()

	_, _, err := table.NewWriter(ctx, destination.WriterOptions{})
	require.Error(t, err)

	f.fail[getOrCreate] = status.Error(codes.Unavailable, "down")
	_, _, err = table.NewWriter(ctx, destination.WriterOptions{ID: "w"})
	require.Error(t, err)
	assert.Contains(t, f.callsOf(closeSession), "w", "a failed open leaves no session")
	delete(f.fail, getOrCreate)

	f.state = "{not json"
	_, _, err = table.NewWriter(ctx, destination.WriterOptions{ID: "w2"})
	require.Error(t, err)
}

// Abort drops open files and their uploads but keeps files already uploaded.
func TestWriterAbortKeepsUploadedFiles(t *testing.T) {
	f := newFakeJava()
	f.description.WriteProperties.TargetFileSizeBytes = protobuf.Int64(1) // every write rolls
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()
	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "a:r:1")))
	require.NoError(t, w.Write(ctx, fakeRows(t, table, "b:r:2")))
	require.Len(t, f.stored(), 2, "both files rolled and uploaded")
	require.NoError(t, w.Abort(ctx))
	assert.Len(t, f.stored(), 2)
	assert.Empty(t, f.commits())
	assert.Equal(t, []string{"db-t", "chunk-1"}, f.callsOf(closeSession))
}

// RecoverUnavailableValues: a Writer without a row index has nothing to fill from.
func TestWriterRecoverWithoutIndex(t *testing.T) {
	f := newFakeJava()
	d := fakeDestination(t, f)
	table := openFake(t, d, fakeSettings(types.UpdateTypeEquality))
	ctx := context.Background()
	w, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
	records := []types.RawRecord{{Data: map[string]any{"s": constants.UnavailableValue}}}
	n, err := w.RecoverUnavailableValues(ctx, records, 1)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	require.NoError(t, w.Abort(ctx))
	_, err = w.RecoverUnavailableValues(ctx, records, 1)
	assert.ErrorIs(t, err, errWriterDone)
}

// fileMetadata turns the unit's files into REGISTER_AND_COMMIT's FileMetadata.
func TestFileMetadata(t *testing.T) {
	files := []filewriter.FileInfo{
		{Path: "d1", Kind: filewriter.Data, Rows: 3, NaNs: map[int32]int64{4: 2, 5: 0},
			Partition: filewriter.Partition{Values: []any{int32(7), "x", nil}}},
		{Path: "e1", Kind: filewriter.EqualityDelete, Rows: 2},
		{Path: "p1", Kind: filewriter.PositionDelete, Rows: 1},
	}
	out, err := fileMetadata(files)
	require.NoError(t, err)
	require.Len(t, out, 3)
	assert.Equal(t, []string{"data", "equalityDelete", "positionalDelete"},
		[]string{out[0].GetFileType(), out[1].GetFileType(), out[2].GetFileType()})
	assert.Equal(t, int64(3), out[0].GetRecordCount())
	assert.Equal(t, map[int32]int64{4: 2, 5: 0}, out[0].GetNanValueCounts(), "a zero count is sent too")
	require.Len(t, out[0].GetPartitionValues(), 3)
	assert.Equal(t, int32(7), out[0].GetPartitionValues()[0].GetIntValue())
	assert.Nil(t, out[0].GetPartitionValues()[2].GetValue(), "a null partition value is unset")
}

func TestRegisterAndCommitRequest(t *testing.T) {
	f := newFakeJava()
	java := &serverInstance{clients: f}
	ctx := context.Background()
	base := int64(42)
	state := &types.MetadataState{State: `{"lsn":"1"}`, DedupInserts: new(false)}
	_, err := java.RegisterAndCommit(ctx, javaSession{id: "w"}, commitRequest{state: state, base: &base})
	require.NoError(t, err)
	_, err = java.RegisterAndCommit(ctx, javaSession{id: "w"}, commitRequest{}) // a backfill: no payload
	require.NoError(t, err)
	c := f.commits()
	assert.Equal(t, int64(42), c[0].GetBaseSnapshotId())
	var sent types.MetadataState
	require.NoError(t, json.Unmarshal([]byte(c[0].GetPayload()), &sent))
	assert.Equal(t, *state, sent)
	assert.Nil(t, c[1].BaseSnapshotId)
	assert.Empty(t, c[1].GetPayload())
}

// TestWriterDeletesAcrossPartitions writes records whose partitions interleave and resolves every
// deleted position to the row it points at: a committed row, a row of an earlier record, and a row
// of the same record.
func TestWriterDeletesAcrossPartitions(t *testing.T) {
	ownCopies := []string{"a:u:2", "b:u:1", "x:c:1", "y:c:2", "y:u:2"}
	// Rows whose new copy is in another partition. The row index has no partition, so in index modes
	// their deletes carry the new copy's.
	moved := []string{"b:u:1", "x:c:1"}
	for mode, want := range map[types.UpdateType]struct{ positions, keys []string }{
		types.UpdateTypeEquality:       {positions: ownCopies, keys: []string{"a in 2", "b in 1"}},
		types.UpdateTypePosition:       {positions: append([]string{"a:r:2", "b:r:1"}, ownCopies...)},
		types.UpdateTypeDeletionVector: {positions: append([]string{"a:r:2", "b:r:1"}, ownCopies...)},
	} {
		t.Run(string(mode), func(t *testing.T) {
			java := newFakeJava()
			java.state = stateJSON(t, types.MetadataState{DedupInserts: new(false)})
			java.description.PartitionFields = []*proto.PartitionSpecField{
				{SourceColumn: "n", SourceId: 4, Transform: "identity", FieldId: 1000, Name: "n"}}
			if mode == types.UpdateTypeDeletionVector {
				java.description.FormatVersion = 3
			}
			settings := fakeSettings(mode)
			settings.Partition = []destination.PartitionField{{Column: "n", Source: "n", Args: []string{"identity"}}}
			table := openFake(t, fakeDestination(t, java), settings)
			ctx := context.Background()

			writer, _ := newFakeWriter(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true})
			require.NoError(t, writer.Write(ctx, fakeRows(t, table, "b:r:1", "k:r:2", "a:r:2")))
			require.NoError(t, writer.Commit(ctx, nil))
			writer, _ = newFakeWriter(t, table, destination.WriterOptions{ID: "cdc-1"})
			require.NoError(t, writer.Write(ctx, fakeRows(t, table, "a:u:2", "x:c:1", "b:u:1", "y:c:2", "a:d:3")))
			require.NoError(t, writer.Write(ctx, fakeRows(t, table, "x:u:2", "b:u:3", "y:u:2")))
			require.NoError(t, writer.Write(ctx, fakeRows(t, table, "y:d:2")))
			require.NoError(t, writer.Commit(ctx, cdcState(false, "9")))

			rowsOf := map[string][]string{} // data file → its rows as "id:op:n"
			partitionOf := map[string]int32{}
			for _, commit := range java.commits() {
				for _, dataFile := range filesOf(commit, "data") {
					rows, _ := committedFile(t, java, dataFile)
					opTypes, values := columnStrings(t, rows, constants.OpType), columnStrings(t, rows, "n")
					for row, id := range columnStrings(t, rows, constants.OlakeID) {
						rowsOf[dataFile.GetFilePath()] = append(rowsOf[dataFile.GetFilePath()], id+":"+opTypes[row]+":"+values[row])
					}
					partitionOf[dataFile.GetFilePath()] = dataFile.GetPartitionValues()[0].GetIntValue()
				}
			}
			var deleted, deletedKeys []string
			deletePosition := func(path string, position int64, partition []*proto.ArrowPayload_FileMetadata_PartitionValue) {
				require.Less(t, position, int64(len(rowsOf[path])), path)
				row := rowsOf[path][position]
				deleted = append(deleted, row)
				require.Len(t, partition, 1)
				if mode == types.UpdateTypeEquality || !slices.Contains(moved, row) {
					assert.Equal(t, partitionOf[path], partition[0].GetIntValue(), "partition of the delete of %s", row)
				}
			}
			cdcCommit := java.commits()[1]
			for _, deleteFile := range filesOf(cdcCommit, "positionalDelete") {
				rows, _ := committedFile(t, java, deleteFile)
				positions := columnStrings(t, rows, "pos")
				for row, path := range columnStrings(t, rows, "file_path") {
					position, err := strconv.ParseInt(positions[row], 10, 64)
					require.NoError(t, err)
					deletePosition(path, position, deleteFile.GetPartitionValues())
				}
			}
			for _, payload := range java.arrow {
				for _, vector := range payload.GetMetadata().GetDeletionVectors().GetEntries() {
					for _, position := range vector.GetPositions() {
						deletePosition(vector.GetDataFilePath(), position, vector.GetPartitionValues())
					}
				}
			}
			for _, deleteFile := range filesOf(cdcCommit, "equalityDelete") {
				rows, _ := committedFile(t, java, deleteFile)
				for _, id := range columnStrings(t, rows, constants.OlakeID) {
					deletedKeys = append(deletedKeys, fmt.Sprintf("%s in %d", id, deleteFile.GetPartitionValues()[0].GetIntValue()))
				}
			}
			assert.ElementsMatch(t, want.positions, deleted)
			assert.ElementsMatch(t, want.keys, deletedKeys)
		})
	}
}
