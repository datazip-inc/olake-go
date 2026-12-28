package parquet

// metadata.json and finish.json must read both ways: earlier versions read both through
// types.MetadataState and write metadata.json back through it, so this writer must write nothing
// that struct doesn't hold, and must read what earlier versions wrote.

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/types"
)

// todayMetadata is metadata.json as earlier versions leave it after a backfill chunk and a CDC
// run: json.Marshal of types.MetadataState.
const todayMetadata = `{"id":"cdc-thread","state":"{\"lsn\":\"1/9\"}","full_refresh_committed_ids":["chunk-a","chunk-b"],"dedup_inserts":false}`

func TestMetadataReadsTodaysFile(t *testing.T) {
	onEachStore(t, "", testMetadataReadsTodaysFile)
}

func testMetadataReadsTodaysFile(t *testing.T, store *testStore) {
	ctx := t.Context()
	tbl := openTable(t, store.open(t, ""), testSettings())
	store.Put(tbl.metadataObjectKey(), []byte(todayMetadata))

	no := false
	want := &types.MetadataState{ID: "cdc-thread", State: `{"lsn":"1/9"}`, FullRefreshCommittedIDs: []string{"chunk-a", "chunk-b"}, DedupInserts: &no}
	w, state := newWriter(t, tbl, "chunk-b", true)
	require.Equal(t, want, state)
	require.True(t, w.committed, "a chunk today's writer committed is committed for v2")
	require.NoError(t, w.Commit(ctx, nil))
	require.Equal(t, []byte(todayMetadata), store.Get(tbl.metadataObjectKey()), "an empty retry rewrites nothing")

	// A CDC unit merges its state into that file and keeps the rest.
	cdc, _ := newWriter(t, tbl, "cdc-2", false)
	write(t, cdc, testRows(0, 1)...)
	require.NoError(t, cdc.Commit(ctx, &types.MetadataState{ID: "cdc-2", State: `{"lsn":"1/10"}`, DedupInserts: &no}))
	state, err := tbl.readMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, &types.MetadataState{ID: "cdc-2", State: `{"lsn":"1/10"}`, FullRefreshCommittedIDs: []string{"chunk-a", "chunk-b"}, DedupInserts: &no}, state)
}

// TestMetadataUnknownFields: a field neither side knows (a later version's) is no error. It is
// dropped on the next write, as earlier versions drop it.
func TestMetadataUnknownFields(t *testing.T) {
	ctx := t.Context()
	store := &testStore{Bucket: destinationtest.NewS3Bucket(t), kind: "s3"}
	tbl := openTable(t, store.open(t, ""), testSettings())
	store.Put(tbl.metadataObjectKey(), []byte(`{"state":"s","full_refresh_committed_ids":["x"],"added_later":{"k":[1,2]}}`))

	w, state := newWriter(t, tbl, "chunk", true)
	require.Equal(t, &types.MetadataState{State: "s", FullRefreshCommittedIDs: []string{"x"}}, state)
	require.NoError(t, w.Commit(ctx, nil))
	require.NotContains(t, string(store.Get(tbl.metadataObjectKey())), "added_later")
}

// TestV2MetadataReadsInTodaysStruct decodes every file this writer writes (metadata.json, both
// finish.json kinds) strictly into the struct earlier versions use: no field they don't know.
func TestV2MetadataReadsInTodaysStruct(t *testing.T) {
	ctx := t.Context()
	store := &testStore{Bucket: destinationtest.NewS3Bucket(t), kind: "s3"}
	tbl := openTable(t, store.open(t, ""), testSettings())

	// A commit deletes its finish.json last: refusing that keeps the file to read.
	backfill, _ := newWriter(t, tbl, "chunk", true)
	write(t, backfill, testRows(0, 2)...)
	store.FailNext(http.MethodDelete, tbl.backfillFinishObjectKey("chunk"))
	require.Error(t, backfill.Commit(ctx, nil))
	backfillFinish := store.Get(tbl.backfillFinishObjectKey("chunk"))
	_, _ = newWriter(t, tbl, "chunk", true) // finishes the cleanup
	cdc, _ := newWriter(t, tbl, "cdc", false)
	write(t, cdc, testRows(2, 2)...)
	yes := true
	store.FailNext(http.MethodDelete, tbl.sharedFinishObjectKey())
	require.Error(t, cdc.Commit(ctx, &types.MetadataState{ID: "cdc", State: `{"lsn":"1/1"}`, DedupInserts: &yes}))
	streamFinish := store.Get(tbl.sharedFinishObjectKey())

	strict := func(data []byte, into any) {
		t.Helper()
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		require.NoError(t, dec.Decode(into), "%s", data)
	}
	var meta types.MetadataState
	strict(store.Get(tbl.metadataObjectKey()), &meta)
	require.Equal(t, []string{"chunk"}, meta.FullRefreshCommittedIDs)
	require.Equal(t, "cdc", meta.ID)

	// finish.json bytes match earlier versions': backfill {"thread_id": ID}, CDC the state's JSON.
	require.JSONEq(t, `{"thread_id":"chunk"}`, string(backfillFinish))
	var thread struct {
		ThreadID string `json:"thread_id"` // parquet2PCBackfillFinish's one field
	}
	strict(backfillFinish, &thread)
	require.Equal(t, "chunk", thread.ThreadID)
	require.JSONEq(t, `{"id":"cdc","state":"{\"lsn\":\"1/1\"}","dedup_inserts":true}`, string(streamFinish))
	var stream types.MetadataState
	strict(streamFinish, &stream)
}

func TestFinishRecord(t *testing.T) {
	f, err := newFinishRecord(true, "chunk", nil)
	require.NoError(t, err)
	require.True(t, f.backfill)
	require.Equal(t, "chunk", f.threadID)
	require.JSONEq(t, `{"thread_id":"chunk"}`, string(f.data))

	_, err = newFinishRecord(false, "cdc", nil)
	require.ErrorContains(t, err, "cannot commit parquet CDC or incremental files without metadata state")
	_, err = newFinishRecord(false, "cdc", &types.MetadataState{})
	require.ErrorContains(t, err, "cannot commit parquet CDC or incremental files without metadata state")

	state := &types.MetadataState{State: map[string]any{"lsn": "1/1"}}
	f, err = newFinishRecord(false, "cdc", state)
	require.NoError(t, err)
	require.False(t, f.backfill)
	require.Equal(t, map[string]any{"lsn": "1/1"}, f.state.State)
}

func TestMergeState(t *testing.T) {
	tests := []struct {
		name    string
		current any
		next    any
		want    any
	}{
		{name: "objects merge, next wins", current: `{"a":1,"b":2}`, next: `{"b":3,"c":4}`, want: `{"a":1,"b":3,"c":4}`},
		{name: "big numbers keep their digits", current: `{"a":12345678901234567890}`, next: `{"b":1}`, want: `{"a":12345678901234567890,"b":1}`},
		{name: "not JSON: next replaces", current: `x`, next: `{"b":1}`, want: `{"b":1}`},
		{name: "not a string: next replaces", current: map[string]any{"a": 1}, next: `{"b":1}`, want: `{"b":1}`},
		{name: "a JSON array: next replaces", current: `[1]`, next: `{"b":1}`, want: `{"b":1}`},
		{name: "nothing yet", current: nil, next: `{"b":1}`, want: `{"b":1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mergeState(tt.current, tt.next)
			require.NoError(t, err)
			if s, ok := tt.want.(string); ok && s != "" && s[0] == '{' {
				require.JSONEq(t, s, got.(string))
				return
			}
			require.Equal(t, tt.want, got)
		})
	}
}
