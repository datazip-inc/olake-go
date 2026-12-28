package parquet

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
)

// The two-phase commit runs against the MinIO and the Azurite that make testutils.all.start starts,
// each test in a bucket of its own.

// fileNamePattern is the Parquet file name: <UTC timestamp>_<ULID>.parquet.
var fileNamePattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}_[0-9A-Z]{26}\.parquet$`)

// partitionedSettings are testSettings with a folder per name, then per sync year.
func partitionedSettings() destination.TableSettings {
	settings := testSettings()
	settings.PartitionRegex = "/{name, none, }/{now(),,YYYY}"
	settings.Partition = pipelinePartitionFields(settings.PartitionRegex, utils.Reformat)
	return settings
}

// partitionedRows are testRows in three partitions of partitionedSettings, one without a name.
func partitionedRows(start, count int) []row {
	rows := testRows(start, count)
	for i := range rows {
		rows[i]["name"] = []any{"a", "b", nil}[(start+i)%3]
	}
	return rows
}

// TestLoad2PCState starts a writer on a bucket an earlier run left objects in: it finishes a commit
// that reached finish.json, discards one that did not, and returns the table's state.
func TestLoad2PCState(t *testing.T) {
	// A long full refresh ID, as S3 chunks have, gets a staging folder of a fixed length.
	longID := "s3.table_min[[" + strings.Repeat("parquet/table/seed.parquet ", 20) + "]]-max[18884]"
	staging, chunk, longChunk := parquet2PCDir+"/", parquet2PCDir+"/"+hashThreadID("chunk")+"/", parquet2PCDir+"/"+hashThreadID(longID)+"/"
	testCases := []struct {
		name     string
		backfill bool
		// stored are the objects in the table's folder before, and want the ones besides metadata.json after.
		stored map[string]string
		want   map[string]string
		// refused is a request the store refuses once, its key in the table's folder.
		refused   string
		wantState *types.MetadataState
		wantErr   string
	}{
		{name: "a new table has no state"},
		{name: "a new table has no state for a backfill either", backfill: true},
		{
			name:      "returns the committed state",
			stored:    map[string]string{"metadata.json": `{"id":"incremental-thread","state":"{\"cursor\":10}"}`},
			wantState: &types.MetadataState{ID: "incremental-thread", State: `{"cursor":10}`},
		},
		{
			name:     "finishes a finished chunk",
			backfill: true,
			stored: map[string]string{
				"metadata.json":                       `{"full_refresh_committed_ids":["earlier"]}`,
				longChunk + "bucket_1/data.parquet":   "full refresh",
				longChunk + "finish.json":             `{"thread_id":"` + longID + `"}`,
				chunk + "bucket_1/unfinished.parquet": "incomplete",
			},
			want:      map[string]string{"bucket_1/data.parquet": "full refresh"},
			wantState: &types.MetadataState{FullRefreshCommittedIDs: []string{"earlier", longID}, DedupInserts: new(true)},
		},
		{
			name: "finishes a finished change stream",
			stored: map[string]string{
				staging + "bucket_1/data.parquet": "cdc",
				staging + "finish.json":           `{"state":"{\"lsn\":\"1/20\"}"}`,
			},
			want:      map[string]string{"bucket_1/data.parquet": "cdc"},
			wantState: &types.MetadataState{State: `{"lsn":"1/20"}`},
		},
		{
			name: "goes on with a promotion that stopped halfway",
			stored: map[string]string{
				"bucket_1/promoted.parquet":            "first",
				staging + "bucket_2/remaining.parquet": "second",
				staging + "finish.json":                `{"id":"incremental-thread","state":"{\"cursor\":30}"}`,
			},
			want:      map[string]string{"bucket_1/promoted.parquet": "first", "bucket_2/remaining.parquet": "second"},
			wantState: &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`},
		},
		{
			name:     "discards an unfinished chunk",
			backfill: true,
			stored:   map[string]string{chunk + "orphan.parquet": "incomplete"},
		},
		{
			name:   "discards an unfinished change stream",
			stored: map[string]string{staging + "orphan.parquet": "incomplete"},
		},
		{
			// Both kinds of staging are left behind only by a crash between a backfill and a change stream.
			name:     "a backfill takes a change stream's partition folder for an unfinished chunk",
			backfill: true,
			stored: map[string]string{
				staging + "region=eu/cdc.parquet": "cdc",
				staging + "finish.json":           `{"state":"{\"lsn\":\"1/1\"}"}`,
			},
			want: map[string]string{staging + "finish.json": `{"state":"{\"lsn\":\"1/1\"}"}`},
		},
		{
			name: "a change stream promotes a chunk's folder with its own",
			stored: map[string]string{
				chunk + "part/data.parquet": "chunk",
				staging + "finish.json":     `{"state":"{\"lsn\":\"1/1\"}"}`,
			},
			want:      map[string]string{hashThreadID("chunk") + "/part/data.parquet": "chunk"},
			wantState: &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		{
			name:     "a chunk's finish.json that is not JSON fails",
			backfill: true,
			stored:   map[string]string{chunk + "data.parquet": "kept", chunk + "finish.json": "{"},
			wantErr:  "failed to unmarshal parquet 2pc backfill finish state",
		},
		{
			name:     "a chunk's finish.json without its thread ID fails",
			backfill: true,
			stored:   map[string]string{chunk + "data.parquet": "kept", chunk + "finish.json": "{}"},
			wantErr:  "parquet 2pc backfill thread ID is missing from finish state",
		},
		{
			name:    "a change stream's finish.json that is not JSON fails",
			stored:  map[string]string{staging + "data.parquet": "kept", staging + "finish.json": "{"},
			wantErr: "failed to unmarshal parquet 2pc finish state",
		},
		{
			name:    "a change stream's finish.json without its state fails",
			stored:  map[string]string{staging + "data.parquet": "kept", staging + "finish.json": "{}"},
			wantErr: "parquet 2pc metadata state is missing from shared staging",
		},
		{
			name:    "a metadata.json that is not JSON fails",
			stored:  map[string]string{"metadata.json": "{"},
			wantErr: "failed to unmarshal parquet 2pc metadata",
		},
		{
			name:     "a metadata.json that is not JSON fails a backfill",
			backfill: true,
			stored:   map[string]string{"metadata.json": "{"},
			wantErr:  "failed to unmarshal parquet 2pc metadata",
		},
		{
			name:    "a metadata.json the store does not return is not a missing one",
			stored:  map[string]string{"metadata.json": "{}"},
			refused: "metadata.json",
			wantErr: "failed to read parquet 2pc metadata",
		},
	}
	for _, tc := range testCases {
		onEachStore(t, tc.name, func(t *testing.T, store *testStore) {
			table := openTable(t, store.open(t, "allowed/path"), testSettings())
			for key, content := range tc.stored {
				store.Put("allowed/path/namespace/table/"+key, []byte(content))
			}
			if tc.refused != "" {
				store.FailNext(http.MethodGet, "allowed/path/namespace/table/"+tc.refused)
			}

			writer, state, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: "current-thread", Backfill: tc.backfill})
			got := store.contents("allowed/path/namespace/table/")
			require.Len(t, store.Keys(""), len(got), "nothing outside the configured path")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, tc.stored, got, "a failed start leaves every object")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantState, state)
			require.False(t, writer.(*parquetWriter).committed, "another unit's commit is not this one's")
			require.Equal(t, tc.wantState != nil, got["metadata.json"] != "")
			delete(got, "metadata.json")
			require.Equal(t, len(tc.want), len(got), "objects %v", got)
			for key, content := range tc.want {
				require.Equal(t, content, got[key], key)
			}
		})
	}

	onEachStore(t, "a bucket the store does not list fails", func(t *testing.T, store *testStore) {
		table := openTable(t, store.open(t, ""), testSettings())
		for _, backfill := range []bool{false, true} {
			store.FailNext(http.MethodGet, "")
			_, _, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: "thread", Backfill: backfill})
			require.Error(t, err)
		}
	})
}

func TestStagingPaths(t *testing.T) {
	onEachStore(t, "", func(t *testing.T, store *testStore) {
		table := openTable(t, store.open(t, "root"), testSettings())
		require.Equal(t, store.kind, storeKind(table.store()))
		require.Equal(t, "root/namespace/table/_olake_2pc/", table.stagingPrefix(false, "thread"))
		require.Equal(t, "root/namespace/table/_olake_2pc/finish.json", table.sharedFinishObjectKey())
		chunk := "root/namespace/table/_olake_2pc/39200d1e8a8dbbb6d7bcea51e02b99f062d32a5f83151e8c5a9fab79576245dd/"
		require.Equal(t, chunk, table.stagingPrefix(true, "thread"))
		require.Equal(t, chunk+"finish.json", table.backfillFinishObjectKey("thread"))
		require.Equal(t, "root/namespace/table/metadata.json", table.metadataObjectKey())
	})
}

// TestCommitOrder checks the order a commit sends its requests in: every file is staged before
// finish.json, and becomes visible only after it.
func TestCommitOrder(t *testing.T) {
	for _, backfill := range []bool{true, false} {
		onEachStore(t, fmt.Sprintf("backfill %t", backfill), func(t *testing.T, store *testStore) {
			opened := store.open(t, "/root/path")
			table := openTable(t, opened, partitionedSettings())
			writer, state := newWriter(t, table, "unit", backfill)
			require.Nil(t, state)
			write(t, writer, partitionedRows(0, 30)...)
			write(t, writer, partitionedRows(30, 30)...)
			staged := stagedKeys(t, writer)
			require.Len(t, staged, 3)
			before := len(store.Requests())
			var stream *types.MetadataState
			if !backfill {
				stream = &types.MetadataState{State: `{"lsn":"1/1"}`}
			}
			require.NoError(t, writer.Commit(t.Context(), stream))

			requests := store.Requests()[before:]
			position := func(method, key string) int {
				found := slices.Index(requests, method+" "+key)
				require.GreaterOrEqual(t, found, 0, "%s %s in %v", method, key, requests)
				return found
			}
			prefix := table.stagingPrefix(backfill, "unit")
			finish, metadata := position(http.MethodPut, prefix+"finish.json"), position(http.MethodPut, "root/path/namespace/table/metadata.json")
			for _, key := range staged {
				require.Less(t, position(http.MethodPut, key), finish, "staged before finish.json")
				require.Greater(t, position(destinationtest.Copy, key), finish, "promoted after it")
				require.Less(t, position(http.MethodDelete, key), metadata, "and before metadata.json")
			}
			require.Greater(t, position(http.MethodDelete, prefix+"finish.json"), metadata, "finish.json goes last")

			var folders []string
			for _, key := range store.dataKeys(table) {
				require.True(t, strings.HasPrefix(key, "root/path/namespace/table/"), key)
				folders = append(folders, strings.TrimPrefix(path.Dir(key), "root/path/namespace/table/"))
				require.Regexp(t, fileNamePattern, path.Base(key))
				require.Contains(t, staged, prefix+strings.TrimPrefix(key, "root/path/namespace/table/"), "promoted to the same path")
			}
			require.ElementsMatch(t, []string{"a/2024", "b/2024", "none/2024"}, folders)
			require.Len(t, store.rows(t, table), 60)
			require.Empty(t, store.Keys(table.stagingRootPrefix()))
			requireNoTempDirs(t, opened.tempRoot)
		})
	}
}

// TestCommitState commits units with and without rows, and reads the state each leaves in metadata.json.
func TestCommitState(t *testing.T) {
	testCases := []struct {
		name     string
		backfill bool
		rows     int
		// metadata is the table's metadata.json before the unit starts, and corrupted what replaces it before the commit.
		metadata  string
		corrupted string
		state     *types.MetadataState
		canceled  bool
		want      *types.MetadataState
		wantErr   string
	}{
		{
			name:     "a chunk stores its ID",
			backfill: true, rows: 1,
			want: &types.MetadataState{FullRefreshCommittedIDs: []string{"unit"}, DedupInserts: new(true)},
		},
		{
			name:     "a chunk without rows stores its ID",
			backfill: true,
			want:     &types.MetadataState{FullRefreshCommittedIDs: []string{"unit"}, DedupInserts: new(true)},
		},
		{
			name:     "a chunk keeps the chunks and the stream state before it",
			backfill: true, rows: 1,
			metadata: `{"id":"cdc","state":"{\"lsn\":\"1/1\"}","full_refresh_committed_ids":["earlier"]}`,
			want:     &types.MetadataState{ID: "cdc", State: `{"lsn":"1/1"}`, FullRefreshCommittedIDs: []string{"earlier", "unit"}, DedupInserts: new(true)},
		},
		{
			name:     "a chunk committed before is not stored twice",
			backfill: true,
			metadata: `{"full_refresh_committed_ids":["unit"],"dedup_inserts":false}`,
			want:     &types.MetadataState{FullRefreshCommittedIDs: []string{"unit"}, DedupInserts: new(false)},
		},
		{
			name:     "a change stream keeps the chunks before it and closes the insert window",
			rows:     1,
			metadata: `{"full_refresh_committed_ids":["chunk"],"dedup_inserts":true}`,
			state:    &types.MetadataState{ID: "unit", State: `{"lsn":"1/2"}`, DedupInserts: new(false)},
			want:     &types.MetadataState{ID: "unit", State: `{"lsn":"1/2"}`, FullRefreshCommittedIDs: []string{"chunk"}, DedupInserts: new(false)},
		},
		{
			name:     "a state without the insert flag leaves it",
			rows:     1,
			metadata: `{"dedup_inserts":false}`,
			state:    &types.MetadataState{State: `{"lsn":"1/2"}`},
			want:     &types.MetadataState{State: `{"lsn":"1/2"}`, DedupInserts: new(false)},
		},
		{
			name:     "a change stream without rows moves its position",
			metadata: `{"state":"{\"lsn\":\"1/1\"}"}`,
			state:    &types.MetadataState{State: `{"lsn":"1/2"}`},
			want:     &types.MetadataState{State: `{"lsn":"1/2"}`},
		},
		{
			name:  "a first change stream without rows stores its position",
			state: &types.MetadataState{State: map[string]any{"lsn": "1/1"}},
			want:  &types.MetadataState{State: map[string]any{"lsn": "1/1"}},
		},
		{
			name:     "a change stream without rows or state stores nothing",
			metadata: `{"state":"{\"lsn\":\"1/1\"}"}`,
			want:     &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		{name: "a new table's change stream without rows or state stores nothing"},
		{name: "a canceled change stream without rows fails", canceled: true, wantErr: "context canceled"},
		{name: "an empty state is none", state: &types.MetadataState{}, wantErr: "cannot commit parquet CDC or incremental files without metadata state"},
		{name: "rows without their state fail", rows: 1, wantErr: "cannot commit parquet CDC or incremental files without metadata state"},
		{name: "a state that is not JSON fails", state: &types.MetadataState{State: func() {}}, wantErr: "failed to marshal parquet 2pc finish state"},
		{name: "a chunk over a metadata.json turned unreadable fails", backfill: true, corrupted: "{", wantErr: "failed to unmarshal parquet 2pc metadata"},
		{name: "a change stream over a metadata.json turned unreadable fails", corrupted: "{", state: &types.MetadataState{State: "s"}, wantErr: "failed to unmarshal parquet 2pc metadata"},
	}
	for _, tc := range testCases {
		onEachStore(t, tc.name, func(t *testing.T, store *testStore) {
			opened := store.open(t, "")
			table := openTable(t, opened, testSettings())
			if tc.metadata != "" {
				store.Put(table.metadataObjectKey(), []byte(tc.metadata))
			}
			writer, _ := newWriter(t, table, "unit", tc.backfill)
			if tc.rows > 0 {
				write(t, writer, testRows(1, tc.rows)...)
			}
			if tc.corrupted != "" {
				store.Put(table.metadataObjectKey(), []byte(tc.corrupted))
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := writer.Commit(ctx, tc.state)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NoError(t, writer.Abort(ctx))
				require.Equal(t, tc.corrupted, string(store.Get(table.metadataObjectKey())))
				require.Empty(t, store.dataKeys(table))
				requireNoTempDirs(t, opened.tempRoot)
				return
			}
			require.NoError(t, err)
			_, state := newWriter(t, openTable(t, store.open(t, ""), testSettings()), "reader", false)
			require.Equal(t, tc.want, state)
			require.Len(t, store.rows(t, table), tc.rows)
			require.Empty(t, store.Keys(table.stagingRootPrefix()))
			requireNoTempDirs(t, opened.tempRoot)
		})
	}
}

// TestCommitRecovery stops a commit at each of its steps, as a crash would. A new destination, as in
// the next process, then finishes or discards it, and the unit runs again: its rows are stored once.
func TestCommitRecovery(t *testing.T) {
	finish := func(writer *parquetWriter, _ []string) []string {
		return []string{writer.table.stagingPrefix(writer.opts.Backfill, writer.opts.ID) + parquet2PCFinishFile}
	}
	metadata := func(writer *parquetWriter, _ []string) []string { return []string{writer.table.metadataObjectKey()} }
	second := func(_ *parquetWriter, staged []string) []string { return staged[1:2] } // files are promoted in turn
	// Files are staged at once: refusing one alone could still let another land after the commit gave up.
	all := func(_ *parquetWriter, staged []string) []string { return staged }
	testCases := []struct {
		name string
		// method and keys are the requests the store refuses, of the files the unit stages.
		method string
		keys   func(writer *parquetWriter, staged []string) []string
		// wantCommitted is whether the commit got past finish.json.
		wantCommitted bool
	}{
		{"files are not staged", http.MethodPut, all, false},
		{"finish.json is not written", http.MethodPut, finish, false},
		{"a file is not promoted", destinationtest.Copy, second, true},
		{"a promoted file stays in staging", http.MethodDelete, second, true},
		{"metadata.json is not written", http.MethodPut, metadata, true},
		{"finish.json is not deleted", http.MethodDelete, finish, true},
	}
	for _, backfill := range []bool{true, false} {
		for _, tc := range testCases {
			onEachStore(t, fmt.Sprintf("backfill %t: %s", backfill, tc.name), func(t *testing.T, store *testStore) {
				opened := store.open(t, "prefix")
				table := openTable(t, opened, partitionedSettings())
				before := &types.MetadataState{State: `{"lsn":"1/1"}`, DedupInserts: new(false)}
				earlier, _ := newWriter(t, table, "earlier", false)
				write(t, earlier, partitionedRows(0, 5)...)
				require.NoError(t, earlier.Commit(t.Context(), before))

				unitState := &types.MetadataState{State: `{"lsn":"1/2"}`}
				after := &types.MetadataState{State: `{"lsn":"1/2"}`, DedupInserts: new(false)}
				retryID := "retry" // a change stream's retry gets an ID of its own
				if backfill {
					unitState = nil
					after = &types.MetadataState{State: `{"lsn":"1/1"}`, FullRefreshCommittedIDs: []string{"unit"}, DedupInserts: new(true)}
					retryID = "unit"
				}

				writer, _ := newWriter(t, table, "unit", backfill)
				write(t, writer, partitionedRows(5, 12)...)
				for _, key := range tc.keys(writer, stagedKeys(t, writer)) {
					store.FailNext(tc.method, key)
				}
				require.Error(t, writer.Commit(t.Context(), unitState))
				stored := store.Keys("prefix/")
				require.NoError(t, writer.Abort(t.Context()))
				require.Equal(t, stored, store.Keys("prefix/"), "an abort leaves the store to the next unit")
				requireNoTempDirs(t, opened.tempRoot)

				next := openTable(t, store.open(t, "prefix"), partitionedSettings())
				retry, state := newWriter(t, next, retryID, backfill)
				require.Empty(t, store.Keys(next.stagingRootPrefix()), "nothing stays in staging")
				if tc.wantCommitted {
					require.Equal(t, after, state)
					require.Equal(t, backfill, retry.committed)
					require.Len(t, store.rows(t, next), 17)
					// The driver goes on after the unit: a chunk's retry has nothing to write.
					puts := store.requestCount(http.MethodPut)
					if backfill {
						require.NoError(t, retry.Commit(t.Context(), nil))
						require.Equal(t, puts, store.requestCount(http.MethodPut), "a committed chunk's retry writes nothing")
					}
				} else {
					require.Equal(t, before, state)
					require.False(t, retry.committed)
					require.Len(t, store.rows(t, next), 5)
					write(t, retry, partitionedRows(5, 12)...)
					require.NoError(t, retry.Commit(t.Context(), unitState))
				}

				_, state = newWriter(t, next, "reader", false)
				require.Equal(t, after, state)
				rows := store.rows(t, next)
				require.Len(t, rows, 17)
				requireEachRowOnce(t, rows)
			})
		}
	}
}

func TestCommitRolledFiles(t *testing.T) {
	const writes = 3
	onEachStore(t, "every file is committed", func(t *testing.T, store *testStore) {
		opened := store.open(t, "")
		opened.maxFileBytes = 1 // every write rolls its file
		table := openTable(t, opened, testSettings())
		writer, _ := newWriter(t, table, "unit", false)
		for i := range writes {
			write(t, writer, testRows(i, 1)...)
		}
		require.Len(t, parquetFiles(t, writer.tempDir), writes)
		require.Empty(t, store.Keys(""), "files wait on disk until the commit")
		require.NoError(t, writer.Commit(t.Context(), &types.MetadataState{State: `{"cursor":30}`}))
		require.Len(t, store.dataKeys(table), writes)
		require.Len(t, store.rows(t, table), writes)
		requireNoTempDirs(t, opened.tempRoot)
	})

	onEachStore(t, "a canceled commit stages none", func(t *testing.T, store *testStore) {
		opened := store.open(t, "")
		opened.maxFileBytes = 1
		table := openTable(t, opened, testSettings())
		writer, _ := newWriter(t, table, "unit", false)
		for i := range writes {
			write(t, writer, testRows(i, 1)...)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, writer.Commit(ctx, &types.MetadataState{State: `{"lsn":"1/20"}`}), context.Canceled)
		require.NoError(t, writer.Abort(ctx))
		require.Empty(t, store.Keys(""))
		requireNoTempDirs(t, opened.tempRoot)
	})
}

// TestCommitResolvesSharedStagingBeforeUpload: a commit resolves what another writer left in the
// shared staging folder since this unit started.
func TestCommitResolvesSharedStagingBeforeUpload(t *testing.T) {
	onEachStore(t, "discards unfinished staging", func(t *testing.T, store *testStore) {
		table := openTable(t, store.open(t, ""), testSettings())
		writer, _ := newWriter(t, table, "unit", false)
		store.Put(table.stagingRootPrefix()+"orphan.parquet", []byte("incomplete"))
		write(t, writer, testRows(1, 1)...)
		require.NoError(t, writer.Commit(t.Context(), &types.MetadataState{State: `{"lsn":"1/30"}`}))
		require.Nil(t, store.Get("namespace/table/orphan.parquet"))
		require.Len(t, store.rows(t, table), 1)
		require.Empty(t, store.Keys(table.stagingRootPrefix()))
	})

	onEachStore(t, "finishes finished staging", func(t *testing.T, store *testStore) {
		table := openTable(t, store.open(t, ""), testSettings())
		writer, _ := newWriter(t, table, "reader-2", false)
		store.Put(table.stagingRootPrefix()+"reader-1.parquet", []byte("reader-1"))
		store.Put(table.sharedFinishObjectKey(), []byte(`{"id":"reader-1","state":"{\"consumer_group_id\":\"group\",\"partition_0\":10}"}`))
		write(t, writer, testRows(1, 1)...)
		require.NoError(t, writer.Commit(t.Context(), &types.MetadataState{ID: "reader-2", State: `{"consumer_group_id":"group","partition_1":20}`}))

		state, err := table.readMetadata(t.Context())
		require.NoError(t, err)
		require.Equal(t, "reader-2", state.ID)
		require.Equal(t, map[string]any{"consumer_group_id": "group", "partition_0": json.Number("10"), "partition_1": json.Number("20")},
			metadataStateMap(t, state))
		require.Equal(t, []byte("reader-1"), store.Get("namespace/table/reader-1.parquet"))
		require.Len(t, store.dataKeys(table), 2)
		require.Empty(t, store.Keys(table.stagingRootPrefix()))
	})
}

// TestDeleteStagingPreservesFinishOnFailure: finish.json stays while a staged file does, so a
// recovery still finds the commit finished.
func TestDeleteStagingPreservesFinishOnFailure(t *testing.T) {
	for _, backfill := range []bool{true, false} {
		onEachStore(t, fmt.Sprintf("backfill %t", backfill), func(t *testing.T, store *testStore) {
			table := openTable(t, store.open(t, ""), testSettings())
			prefix := table.stagingPrefix(backfill, "unit")
			dataKey, finishKey := prefix+"partition/data.parquet", prefix+parquet2PCFinishFile
			store.Put(dataKey, []byte("data"))
			store.Put(finishKey, []byte(`{"state":"checkpoint"}`))
			store.FailNext(http.MethodDelete, dataKey)

			require.Error(t, table.deleteStagingPrefix(t.Context(), prefix))
			require.Equal(t, []string{finishKey, dataKey}, store.Keys(prefix))
			require.NotContains(t, store.Requests(), http.MethodDelete+" "+finishKey)
			require.NoError(t, table.deleteStagingPrefix(t.Context(), prefix))
			require.Empty(t, store.Keys(prefix))
			require.NoError(t, table.deleteStagingPrefix(t.Context(), prefix), "an empty folder is no failure")
		})
	}
}

// TestCommitMergesKafkaCheckpoints commits many readers' units at once: the commit's lock serializes
// them on the shared staging folder, and every reader's offset stays in the state.
func TestCommitMergesKafkaCheckpoints(t *testing.T) {
	const readers, perReader = 8, 10
	onEachStore(t, "", func(t *testing.T, store *testStore) {
		table := openTable(t, store.open(t, ""), testSettings())
		records := make([]arrow.RecordBatch, readers)
		for reader := range readers {
			records[reader] = newRecord(t, table.Schema(), testRows(reader*perReader, perReader)...)
		}
		runParallel(t, readers, func(reader int) error {
			writer, _, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: fmt.Sprintf("reader-%d", reader)})
			if err != nil {
				return err
			}
			if err := writer.Write(t.Context(), records[reader]); err != nil {
				return err
			}
			return writer.Commit(t.Context(), &types.MetadataState{State: fmt.Sprintf(`{"consumer_group_id":"group","partition_%d":%d}`, reader, reader)})
		})

		state, err := table.readMetadata(t.Context())
		require.NoError(t, err)
		want := map[string]any{"consumer_group_id": "group"}
		for reader := range readers {
			want[fmt.Sprintf("partition_%d", reader)] = json.Number(strconv.Itoa(reader))
		}
		require.Equal(t, want, metadataStateMap(t, state))
		rows := store.rows(t, table)
		require.Len(t, rows, readers*perReader)
		requireEachRowOnce(t, rows)
		require.Empty(t, store.Keys(table.stagingRootPrefix()))
	})
}

func TestDropTables(t *testing.T) {
	onEachStore(t, "drops a table's files and state, and keeps the others", func(t *testing.T, store *testStore) {
		opened := store.open(t, "drop")
		sibling := partitionedSettings()
		sibling.Ref = destination.TableRef{SourceNamespace: "namespace", DestinationTableName: "table_backup"}
		var kept map[string]string
		for _, settings := range []destination.TableSettings{partitionedSettings(), sibling} {
			table := openTable(t, opened, settings)
			writer, _ := newWriter(t, table, "chunk", true)
			write(t, writer, partitionedRows(0, 6)...)
			require.NoError(t, writer.Commit(t.Context(), nil))
			kept = store.contents(table.store().ObjectKey(table.basePath) + "/")
		}
		store.Put("drop/namespace/table/_olake_2pc/orphan.parquet", []byte("staged"))
		store.Put("drop/namespace/table/_olake_2pc/finish.json", []byte(`{"state":"checkpoint"}`))
		before := store.Keys("")

		require.NoError(t, opened.DropTables(t.Context(), nil))
		require.Equal(t, before, store.Keys(""), "no tables drop nothing")
		missing := destination.TableRef{SourceNamespace: "never", DestinationTableName: "written"}
		require.NoError(t, opened.DropTables(t.Context(), []destination.TableRef{testSettings().Ref, missing}))
		require.Empty(t, store.Keys("drop/namespace/table/"))
		require.Equal(t, kept, store.contents("drop/namespace/table_backup/"))

		_, state := newWriter(t, openTable(t, opened, partitionedSettings()), "chunk", true)
		require.Nil(t, state, "a dropped table starts over")
	})

	onEachStore(t, "a drop the store refuses fails and keeps the table", func(t *testing.T, store *testStore) {
		store.Put("namespace/table/data.parquet", []byte("data"))
		err := store.openWithKey(t, "", store.wrongKey()).DropTables(t.Context(), []destination.TableRef{testSettings().Ref})
		require.ErrorContains(t, err, "failed to clear "+store.kind+" files")
		require.Equal(t, []string{"namespace/table/data.parquet"}, store.Keys(""))
	})
}

func TestLocalCommitKeepsExistingBehavior(t *testing.T) {
	ctx := context.Background()
	localPath := t.TempDir()
	tbl := openTable(t, newLocalDestination(localPath), testSettings())
	w, state := newWriter(t, tbl, "local-thread", false)
	require.Nil(t, state)
	write(t, w, testRows(1, 1)...)
	require.NoError(t, w.Commit(ctx, nil))

	require.Len(t, parquetFiles(t, filepath.Join(localPath, tbl.basePath)), 1)
	require.NoFileExists(t, filepath.Join(localPath, tbl.basePath, parquet2PCMetadataFile))
	require.NoDirExists(t, filepath.Join(localPath, tbl.basePath, parquet2PCDir))
	require.Empty(t, w.tempDir)
}

func metadataStateMap(t *testing.T, state *types.MetadataState) map[string]any {
	t.Helper()
	stateString, ok := state.State.(string)
	require.True(t, ok)

	var checkpoint map[string]any
	decoder := json.NewDecoder(strings.NewReader(stateString))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&checkpoint))
	return checkpoint
}

// runParallel runs each of count units at once and fails the test on any error.
func runParallel(t *testing.T, count int, unit func(index int) error) {
	t.Helper()
	unitErrors := make([]error, count)
	var running sync.WaitGroup
	for index := range count {
		running.Go(func() { unitErrors[index] = unit(index) })
	}
	running.Wait()
	for index, err := range unitErrors {
		require.NoError(t, err, "unit %d", index)
	}
}

// requireEachRowOnce checks that no _olake_id of rows, sorted by it, comes twice.
func requireEachRowOnce(t *testing.T, rows []row) {
	t.Helper()
	seen := map[any]int{}
	for _, stored := range rows {
		seen[stored[constants.OlakeID]]++
	}
	for id, count := range maps.All(seen) {
		require.Equal(t, 1, count, "row %v", id)
	}
}
