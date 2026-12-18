package parquet

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

func TestLoad2PCState(t *testing.T) {
	ctx := context.Background()

	// With no staging work, NewWriter returns the checkpoint from metadata.json.
	t.Run("returns durable metadata", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":10}`}
		writeMetadataObject(t, tbl, mem, expected)

		_, state := newWriter(t, tbl, "current-thread", false)
		require.Equal(t, expected, state)
	})

	// A long full-refresh ID uses a bounded staging path and is restored during recovery.
	t.Run("recovers finished full refresh staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		threadID := "s3.table_min[[" + strings.Repeat("parquet/table/seed.parquet ", 20) + "]]-max[18884]"
		prefix := tbl.backfillStagingPrefix(threadID)
		stagingDir := strings.TrimSuffix(strings.TrimPrefix(prefix, tbl.stagingRootPrefix()), "/")
		require.Len(t, stagingDir, sha256.Size*2)
		mem.put(prefix+"bucket_1/data.parquet", []byte("full-refresh"))
		finishData, err := backfillFinishState(threadID)
		require.NoError(t, err)
		mem.put(prefix+parquet2PCFinishFile, finishData)

		w, state := newWriter(t, tbl, "current-thread", true)
		require.Contains(t, state.FullRefreshCommittedIDs, threadID)
		require.True(t, *state.DedupInserts)
		require.False(t, w.committed, "another chunk's ID does not mark this unit committed")
		require.Equal(t, []byte("full-refresh"), mem.get(tbl.store().ObjectKey(tbl.basePath+"/bucket_1/data.parquet")))
		require.Empty(t, mem.keys(prefix))
	})

	// A finished shared commit restores its data and CDC/incremental checkpoint.
	t.Run("recovers finished shared staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		expected := &types.MetadataState{State: `{"lsn":"1/20"}`}
		finishData, _, err := streamFinishState(expected)
		require.NoError(t, err)
		mem.put(tbl.stagingRootPrefix()+"bucket_1/data.parquet", []byte("cdc"))
		mem.put(tbl.sharedFinishObjectKey(), finishData)

		_, state := newWriter(t, tbl, "cdc-thread", false)
		require.Equal(t, expected, state)
		require.Equal(t, []byte("cdc"), mem.get(tbl.store().ObjectKey(tbl.basePath+"/bucket_1/data.parquet")))
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	})

	// Full-refresh staging without finish.json is not committed and is discarded.
	t.Run("deletes unfinished full refresh staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		prefix := tbl.backfillStagingPrefix("failed-thread")
		mem.put(prefix+"orphan.parquet", []byte("incomplete"))

		_, state := newWriter(t, tbl, "current-thread", true)
		require.Nil(t, state)
		require.Empty(t, mem.keys(prefix))
	})

	// Shared staging without finish.json is not committed and is discarded.
	t.Run("deletes unfinished shared staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		mem.put(tbl.stagingRootPrefix()+"orphan.parquet", []byte("incomplete"))

		_, state := newWriter(t, tbl, "cdc-thread", false)
		require.Nil(t, state)
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	})

	// Recovery promotes only objects that remain after an interrupted copy.
	t.Run("continues partial promotion", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
		finishData, _, err := streamFinishState(expected)
		require.NoError(t, err)
		mem.put(tbl.store().ObjectKey(tbl.basePath+"/bucket_1/already-promoted.parquet"), []byte("first"))
		mem.put(tbl.stagingRootPrefix()+"bucket_2/remaining.parquet", []byte("second"))
		mem.put(tbl.sharedFinishObjectKey(), finishData)

		_, state := newWriter(t, tbl, "incremental-thread", false)
		require.Equal(t, expected, state)
		require.Equal(t, []byte("first"), mem.get(tbl.store().ObjectKey(tbl.basePath+"/bucket_1/already-promoted.parquet")))
		require.Equal(t, []byte("second"), mem.get(tbl.store().ObjectKey(tbl.basePath+"/bucket_2/remaining.parquet")))
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	})

	// Malformed finish metadata stops recovery instead of discarding staged data. NewWriter marks
	// the failure transient: the next attempt may read it again.
	t.Run("rejects invalid finish state", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		mem.put(tbl.sharedFinishObjectKey(), []byte("{"))
		mem.put(tbl.stagingRootPrefix()+"staged.parquet", []byte("kept"))

		_, _, err := tbl.NewWriter(ctx, destination.WriterOptions{ID: "invalid-thread"})
		require.ErrorContains(t, err, "failed to unmarshal parquet 2pc finish state")
		require.Equal(t, []byte("kept"), mem.get(tbl.stagingRootPrefix()+"staged.parquet"))
	})

	// A malformed metadata.json is an error, not a fresh table.
	t.Run("rejects invalid metadata", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		mem.put(tbl.metadataObjectKey(), []byte("not json"))

		_, _, err := tbl.NewWriter(ctx, destination.WriterOptions{ID: "thread"})
		require.ErrorContains(t, err, "failed to unmarshal parquet 2pc metadata")
	})

	// A store error while reading metadata.json is not a missing file.
	t.Run("store error reading metadata", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		mem.failNext(memoryS3Get, tbl.metadataObjectKey())

		_, _, err := tbl.NewWriter(ctx, destination.WriterOptions{ID: "thread"})
		require.ErrorContains(t, err, "failed to read parquet 2pc metadata")
	})
}

func TestStagingPaths(t *testing.T) {
	tests := []struct {
		name           string
		backfill       bool
		expectedPrefix string
	}{
		{
			name:           "full refresh",
			backfill:       true,
			expectedPrefix: "root/namespace/table/_olake_2pc/39200d1e8a8dbbb6d7bcea51e02b99f062d32a5f83151e8c5a9fab79576245dd/",
		},
		{
			name:           "cdc and incremental",
			expectedPrefix: "root/namespace/table/_olake_2pc/",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := openTable(t, newS3Destination(t, newMemoryS3(), "root"), testSettings())

			require.Equal(t, tt.expectedPrefix, tbl.stagingPrefix(tt.backfill, "thread"))
			if tt.backfill {
				require.Equal(t, tt.expectedPrefix+parquet2PCFinishFile, tbl.backfillFinishObjectKey("thread"))
			} else {
				require.Equal(t, tt.expectedPrefix+parquet2PCFinishFile, tbl.sharedFinishObjectKey())
			}
			require.Equal(t, "root/namespace/table/metadata.json", tbl.metadataObjectKey())
		})
	}
}

// TestCommitStagedKeys checks where a unit's files land: <prefix><partition path>/<file name>, then
// <basePath>/<partition path>/<file name>.
func TestCommitStagedKeys(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	settings := testSettings()
	settings.PartitionRegex = "/{name, , }"
	settings.Partition = pipelinePartitionFields(settings.PartitionRegex, identity)
	tbl := openTable(t, newS3Destination(t, mem, "root"), settings)

	w, _ := newWriter(t, tbl, "chunk-1", true)
	write(t, w, row{constants.OlakeID: "a", "name": "x"}, row{constants.OlakeID: "b"})
	finishKey := tbl.backfillFinishObjectKey("chunk-1")
	var staged []string
	mem.observe = func(operation, key string) {
		if operation == memoryS3Put && key == finishKey { // the commit point: every file is staged
			staged = mem.keys(tbl.backfillStagingPrefix("chunk-1"))
		}
	}
	require.NoError(t, w.Commit(ctx, nil))

	require.Len(t, staged, 2)
	for _, key := range staged {
		rel := strings.TrimPrefix(key, tbl.backfillStagingPrefix("chunk-1"))
		dir, name := filepath.Split(rel)
		require.Contains(t, []string{"x/", "default_name/"}, dir)
		require.True(t, strings.HasSuffix(name, ".parquet"))
		require.NotNil(t, mem.get("root/namespace/table/"+rel), "staged %s is promoted to the same relative path", rel)
	}
	require.Equal(t, 2, finalParquetObjects(tbl, mem))
}

func TestCommitCommits2PCState(t *testing.T) {
	ctx := context.Background()
	dedupInserts := true
	tests := []struct {
		name          string
		threadID      string
		backfill      bool
		writeRecord   bool
		existingState *types.MetadataState
		metadataState *types.MetadataState
		expectedState *types.MetadataState
		expectedFiles int
		expectedError string
	}{
		// Full refresh commits the chunk ID after promoting its data.
		{
			name:        "full refresh",
			threadID:    "full-refresh-thread",
			backfill:    true,
			writeRecord: true,
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"full-refresh-thread"},
				DedupInserts:            &dedupInserts,
			},
			expectedFiles: 1,
		},
		// Full refresh keeps the stream state other units committed.
		{
			name:          "full refresh keeps stream state",
			threadID:      "full-refresh-thread",
			backfill:      true,
			writeRecord:   true,
			existingState: &types.MetadataState{ID: "cdc", State: `{"lsn":"1/1"}`, FullRefreshCommittedIDs: []string{"earlier-chunk"}},
			expectedState: &types.MetadataState{
				ID:                      "cdc",
				State:                   `{"lsn":"1/1"}`,
				FullRefreshCommittedIDs: []string{"earlier-chunk", "full-refresh-thread"},
				DedupInserts:            &dedupInserts,
			},
			expectedFiles: 1,
		},
		// Incremental state is updated without dropping full-refresh progress.
		{
			name:          "incremental",
			threadID:      "incremental-thread",
			writeRecord:   true,
			existingState: &types.MetadataState{FullRefreshCommittedIDs: []string{"full-refresh-thread"}},
			metadataState: &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`},
			expectedState: &types.MetadataState{
				ID:                      "incremental-thread",
				State:                   `{"cursor":30}`,
				FullRefreshCommittedIDs: []string{"full-refresh-thread"},
			},
			expectedFiles: 1,
		},
		// Empty full-refresh chunks still need a durable committed chunk ID.
		{
			name:     "empty full refresh",
			threadID: "empty-full-refresh-thread",
			backfill: true,
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"empty-full-refresh-thread"},
				DedupInserts:            &dedupInserts,
			},
		},
		// CDC/incremental positions move without new records, so empty commits still advance the checkpoint.
		{
			name:          "no data",
			threadID:      "cdc-thread",
			existingState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			metadataState: &types.MetadataState{State: `{"lsn":"1/2"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/2"}`},
		},
		// A fresh empty CDC/incremental commit creates the first checkpoint.
		{
			name:          "no data without durable metadata",
			threadID:      "new-cdc-thread",
			metadataState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		// An empty commit without metadata state has nothing to persist.
		{
			name:          "no data without metadata",
			threadID:      "no-metadata-thread",
			existingState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		// An empty state carries no checkpoint: it can't commit.
		{
			name:          "no data with empty metadata",
			threadID:      "empty-metadata-thread",
			metadataState: &types.MetadataState{},
			expectedError: "cannot commit parquet CDC or incremental files without metadata state",
		},
		// Data cannot be committed without the matching recovery checkpoint.
		{
			name:          "data without metadata",
			threadID:      "missing-metadata-thread",
			writeRecord:   true,
			expectedError: "cannot commit parquet CDC or incremental files without metadata state",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := newMemoryS3()
			dest := newS3Destination(t, mem, "")
			tbl := openTable(t, dest, testSettings())
			if tt.existingState != nil {
				writeMetadataObject(t, tbl, mem, tt.existingState)
			}
			w, _ := newWriter(t, tbl, tt.threadID, tt.backfill)
			if tt.writeRecord {
				write(t, w, testRows(1, 1)...)
			}

			err := w.Commit(ctx, tt.metadataState)
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
				require.NoError(t, w.Abort(ctx))
			} else {
				require.NoError(t, err)
			}

			state, readErr := tbl.readMetadata(ctx)
			require.NoError(t, readErr)
			require.Equal(t, tt.expectedState, state)
			require.Equal(t, tt.expectedFiles, finalParquetObjects(tbl, mem))
			require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
			requireNoTempDirs(t, dest.tempRoot)
		})
	}
}

func TestCommitCommitsRolledFiles(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	dest := newS3Destination(t, mem, "")
	dest.maxFileBytes = 1 // every write rolls its file
	tbl := openTable(t, dest, testSettings())
	w, _ := newWriter(t, tbl, "incremental-thread", false)

	const writes = 3
	for i := range writes {
		write(t, w, testRows(i, 1)...)
	}
	require.Len(t, parquetFiles(t, w.tempDir), writes)

	state := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	require.NoError(t, w.Commit(ctx, state))

	require.Equal(t, writes, finalParquetObjects(tbl, mem))
	require.Len(t, finalRows(t, tbl, mem), writes)
	require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	metadata, err := tbl.readMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, state, metadata)
	requireNoTempDirs(t, dest.tempRoot)
}

func TestCommitResolvesSharedStagingBeforeUpload(t *testing.T) {
	ctx := context.Background()

	// Unfinished staging from an earlier writer is discarded before the shared prefix is reused.
	t.Run("discards unfinished staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		w, _ := newWriter(t, tbl, "next-cdc-thread", false)
		mem.put(tbl.stagingRootPrefix()+"orphan.parquet", []byte("incomplete")) // left after NewWriter
		write(t, w, testRows(1, 1)...)

		state := &types.MetadataState{State: `{"lsn":"1/30"}`}
		require.NoError(t, w.Commit(ctx, state))
		require.Nil(t, mem.get(tbl.store().ObjectKey(tbl.basePath+"/orphan.parquet")))
		require.Equal(t, 1, finalParquetObjects(tbl, mem))
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	})

	// Finished staging is rolled forward before the next parallel checkpoint is committed.
	t.Run("rolls finished staging forward", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		w, _ := newWriter(t, tbl, "reader-2", false)
		previous := &types.MetadataState{ID: "reader-1", State: `{"consumer_group_id":"group","partition_0":10}`}
		finishData, _, err := streamFinishState(previous)
		require.NoError(t, err)
		mem.put(tbl.stagingRootPrefix()+"reader-1.parquet", []byte("reader-1"))
		mem.put(tbl.sharedFinishObjectKey(), finishData)
		write(t, w, testRows(1, 1)...)

		current := &types.MetadataState{ID: "reader-2", State: `{"consumer_group_id":"group","partition_1":20}`}
		require.NoError(t, w.Commit(ctx, current))

		state, err := tbl.readMetadata(ctx)
		require.NoError(t, err)
		require.Equal(t, "reader-2", state.ID)
		require.Equal(t, map[string]any{
			"consumer_group_id": "group",
			"partition_0":       json.Number("10"),
			"partition_1":       json.Number("20"),
		}, metadataStateMap(t, state))
		require.Equal(t, 2, finalParquetObjects(tbl, mem))
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	})
}

func TestCommitRecoveryBoundaries(t *testing.T) {
	ctx := context.Background()
	stagedData := func(tbl *parquetTable) func(string) bool {
		return func(key string) bool {
			return strings.HasPrefix(key, tbl.stagingRootPrefix()) && strings.HasSuffix(key, "."+constants.ParquetFileExt)
		}
	}
	tests := []struct {
		name            string
		fail            func(tbl *parquetTable, mem *memoryS3)
		expectCommitted bool
	}{
		// Upload failures occur before finish.json and remain uncommitted.
		{
			name: "during upload",
			fail: func(tbl *parquetTable, mem *memoryS3) { mem.failNextMatch(memoryS3Put, stagedData(tbl)) },
		},
		// finish.json is the boundary between discard and roll-forward recovery.
		{
			name: "before finish",
			fail: func(tbl *parquetTable, mem *memoryS3) { mem.failNext(memoryS3Put, tbl.sharedFinishObjectKey()) },
		},
		// Promotion can resume from the remaining staged objects.
		{
			name:            "during promotion",
			fail:            func(tbl *parquetTable, mem *memoryS3) { mem.failNextMatch(memoryS3Copy, stagedData(tbl)) },
			expectCommitted: true,
		},
		// A completed promotion can recreate metadata from finish.json.
		{
			name:            "during metadata commit",
			fail:            func(tbl *parquetTable, mem *memoryS3) { mem.failNext(memoryS3Put, tbl.metadataObjectKey()) },
			expectCommitted: true,
		},
		// Cleanup failure leaves finish.json available for an idempotent replay.
		{
			name:            "during staging cleanup",
			fail:            func(tbl *parquetTable, mem *memoryS3) { mem.failNext(memoryS3Delete, tbl.sharedFinishObjectKey()) },
			expectCommitted: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := newMemoryS3()
			dest := newS3Destination(t, mem, "")
			tbl := openTable(t, dest, testSettings())
			w, _ := newWriter(t, tbl, "incremental-thread", false)
			write(t, w, testRows(1, 1)...)
			tt.fail(tbl, mem)

			expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
			err := w.Commit(ctx, expected)
			require.Error(t, err)
			require.NoError(t, w.Abort(ctx)) // the pipeline aborts after a failed Commit
			requireNoTempDirs(t, dest.tempRoot)

			// The next unit (a new table handle, as in the next sync) recovers.
			recovery := openTable(t, newS3Destination(t, mem, ""), testSettings())
			_, state := newWriter(t, recovery, "next-thread", false)
			require.Empty(t, mem.keys(recovery.stagingRootPrefix()))
			if tt.expectCommitted {
				require.Equal(t, expected, state)
				require.Equal(t, 1, finalParquetObjects(recovery, mem))
			} else {
				require.Nil(t, state)
				require.Zero(t, finalParquetObjects(recovery, mem))
			}
		})
	}
}

// TestBackfillRetryAfterFailedCommit: a backfill chunk whose commit failed after finish.json is
// retried with the same ID. Its NewWriter finishes the commit and marks the retry committed; the
// retry's empty Commit changes nothing. A chunk that failed before finish.json is written again.
func TestBackfillRetryAfterFailedCommit(t *testing.T) {
	ctx := context.Background()
	dedup := true

	t.Run("after finish.json", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		w, state := newWriter(t, tbl, "chunk-1", true)
		require.Nil(t, state)
		require.False(t, w.committed)
		write(t, w, testRows(0, 3)...)
		mem.failNext(memoryS3Put, tbl.metadataObjectKey())
		require.Error(t, w.Commit(ctx, nil))
		require.NoError(t, w.Abort(ctx))

		retry, state := newWriter(t, tbl, "chunk-1", true)
		require.True(t, retry.committed)
		require.Equal(t, &types.MetadataState{FullRefreshCommittedIDs: []string{"chunk-1"}, DedupInserts: &dedup}, state)
		puts := mem.callCount(memoryS3Put)
		require.NoError(t, retry.Commit(ctx, nil)) // the driver skipped the read
		require.Equal(t, puts, mem.callCount(memoryS3Put), "a committed chunk's empty retry writes nothing")
		require.Len(t, finalRows(t, tbl, mem), 3)
	})

	t.Run("before finish.json", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		w, _ := newWriter(t, tbl, "chunk-1", true)
		write(t, w, testRows(0, 3)...)
		mem.failNext(memoryS3Put, tbl.backfillFinishObjectKey("chunk-1"))
		require.Error(t, w.Commit(ctx, nil))
		require.NoError(t, w.Abort(ctx))

		retry, state := newWriter(t, tbl, "chunk-1", true)
		require.False(t, retry.committed)
		require.Nil(t, state)
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()), "the unfinished attempt is discarded")
		write(t, retry, testRows(0, 3)...)
		require.NoError(t, retry.Commit(ctx, nil))
		require.Len(t, finalRows(t, tbl, mem), 3, "rows committed once")
	})
}

func TestDeleteStagingPreservesFinishOnFailure(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
	prefix := tbl.stagingPrefix(false, "incremental-thread")
	dataKey := prefix + "partition/data.parquet"
	finishKey := tbl.sharedFinishObjectKey()
	mem.put(dataKey, []byte("data"))
	mem.put(finishKey, []byte(`{"state":"checkpoint"}`))
	mem.failNext(memoryS3Delete, dataKey)

	// Failed data cleanup must leave the recovery marker intact.
	require.Error(t, tbl.deleteStagingPrefix(ctx, prefix))
	require.NotNil(t, mem.get(dataKey))
	require.NotNil(t, mem.get(finishKey))

	require.NoError(t, tbl.deleteStagingPrefix(ctx, prefix))
	require.Empty(t, mem.keys(prefix))
}

func TestS3OperationsUseConfiguredPrefix(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	tbl := openTable(t, newS3Destination(t, mem, "allowed/path"), testSettings())
	w, _ := newWriter(t, tbl, "incremental-thread", false)
	write(t, w, testRows(1, 1)...)

	expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	mem.failNextMatch(memoryS3Copy, func(key string) bool { return strings.HasPrefix(key, tbl.stagingRootPrefix()) })
	require.Error(t, w.Commit(ctx, expected))
	requireKeysUnder(t, mem, "allowed/path/")

	recovery := openTable(t, newS3Destination(t, mem, "allowed/path"), testSettings())
	_, state := newWriter(t, recovery, "next-thread", false)
	require.Equal(t, expected, state)
	require.Equal(t, 1, finalParquetObjects(recovery, mem))
	requireKeysUnder(t, mem, "allowed/path/")
}

// TestCommitCancellationDoesNotStageFiles verifies canceled writers remain private to local temp storage.
func TestCommitCancellationDoesNotStageFiles(t *testing.T) {
	mem := newMemoryS3()
	dest := newS3Destination(t, mem, "")
	dest.maxFileBytes = 1
	tbl := openTable(t, dest, testSettings())
	w, _ := newWriter(t, tbl, "canceled-thread", false)
	for i := range 3 {
		write(t, w, testRows(i, 1)...)
	}
	require.Len(t, parquetFiles(t, w.tempDir), 3)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, w.Commit(ctx, &types.MetadataState{State: `{"lsn":"1/20"}`}), context.Canceled)
	require.NoError(t, w.Abort(ctx))

	require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
	require.Zero(t, finalParquetObjects(tbl, mem))
	requireNoTempDirs(t, dest.tempRoot)
}

func TestCommitMetadataMergesParallelKafkaCheckpoints(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
	first, _ := newWriter(t, tbl, "reader-1", false)
	second, _ := newWriter(t, tbl, "reader-2", false)

	write(t, first, testRows(1, 1)...)
	require.NoError(t, first.Commit(ctx, &types.MetadataState{
		State: `{"consumer_group_id":"group","partition_0":10}`,
	}))
	write(t, second, testRows(2, 1)...)
	require.NoError(t, second.Commit(ctx, &types.MetadataState{
		State: `{"consumer_group_id":"group","partition_1":20}`,
	}))

	state, err := tbl.readMetadata(ctx)
	require.NoError(t, err)
	checkpoint := metadataStateMap(t, state)
	require.Equal(t, "group", checkpoint["consumer_group_id"])
	require.Equal(t, json.Number("10"), checkpoint["partition_0"])
	require.Equal(t, json.Number("20"), checkpoint["partition_1"])
	require.Equal(t, 2, finalParquetObjects(tbl, mem))
	require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
}

// TestConcurrentKafkaReaders commits many readers' CDC units at once: the commit step's lock
// serializes them on the shared staging folder, and every reader's offset survives the merge.
func TestConcurrentKafkaReaders(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())

	const readers = 8
	recs := make([]arrow.RecordBatch, readers)
	for r := range readers {
		recs[r] = newRecord(t, tbl.Schema(), testRows(r*10, 10)...)
	}
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	for r := range readers {
		wg.Go(func() {
			w, _, err := tbl.NewWriter(ctx, destination.WriterOptions{ID: fmt.Sprintf("reader-%d", r)})
			if err != nil {
				recs[r].Release()
				errs <- err
				return
			}
			if err := w.Write(ctx, recs[r]); err != nil {
				errs <- err
				return
			}
			state := &types.MetadataState{State: fmt.Sprintf(`{"consumer_group_id":"group","partition_%d":%d}`, r, r)}
			if err := w.Commit(ctx, state); err != nil {
				_ = w.Abort(ctx)
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	state, err := tbl.readMetadata(ctx)
	require.NoError(t, err)
	checkpoint := metadataStateMap(t, state)
	for r := range readers {
		require.Equal(t, json.Number(strconv.Itoa(r)), checkpoint[fmt.Sprintf("partition_%d", r)])
	}
	require.Len(t, finalRows(t, tbl, mem), readers*10)
	require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
}

func TestDropTablesRemoves2PCState(t *testing.T) {
	for _, tc := range []struct {
		name string
		dest func(t *testing.T, mem *memoryS3) *parquetDestination
	}{
		{"s3", func(t *testing.T, mem *memoryS3) *parquetDestination { return newS3Destination(t, mem, "root") }},
		{"azure", func(t *testing.T, mem *memoryS3) *parquetDestination { return newAzureDestination(t, mem, "root") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := newMemoryS3()
			dest := tc.dest(t, mem)
			tbl := openTable(t, dest, testSettings())

			tablePrefix := tbl.store().ObjectKey(tbl.basePath) + "/"
			mem.put(tablePrefix+"data.parquet", []byte("table-data"))
			mem.put(tbl.metadataObjectKey(), []byte(`{"state":"checkpoint"}`))
			mem.put(tbl.stagingRootPrefix()+"staged.parquet", []byte("staged-data"))
			mem.put(tbl.sharedFinishObjectKey(), []byte(`{"state":"checkpoint"}`))

			siblingKey := tbl.store().ObjectKey(tbl.basePath + "_backup/data.parquet")
			mem.put(siblingKey, []byte("sibling-data"))

			require.NoError(t, dest.DropTables(context.Background(), []destination.TableRef{testSettings().Ref}))
			require.Empty(t, mem.keys(tablePrefix))
			require.Equal(t, []byte("sibling-data"), mem.get(siblingKey))
		})
	}
}

func TestAzureStagingPaths(t *testing.T) {
	tbl := openTable(t, newAzureDestination(t, newMemoryS3(), "root"), testSettings())

	require.Equal(t, "azure", tbl.store().(*memoryStore).kind)
	require.Equal(t, "root/namespace/table/_olake_2pc/", tbl.stagingPrefix(false, "thread"))
	require.Equal(t, "root/namespace/table/_olake_2pc/finish.json", tbl.sharedFinishObjectKey())
	require.Equal(t, "root/namespace/table/metadata.json", tbl.metadataObjectKey())
}

func TestAzureOperationsUseConfiguredPrefix(t *testing.T) {
	ctx := context.Background()
	mem := newMemoryS3()
	tbl := openTable(t, newAzureDestination(t, mem, "allowed/path"), testSettings())
	w, _ := newWriter(t, tbl, "incremental-thread", false)
	write(t, w, testRows(1, 1)...)

	expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	mem.failNextMatch(memoryS3Copy, func(key string) bool { return strings.HasPrefix(key, tbl.stagingRootPrefix()) })
	require.Error(t, w.Commit(ctx, expected))
	requireKeysUnder(t, mem, "allowed/path/")

	recovery := openTable(t, newAzureDestination(t, mem, "allowed/path"), testSettings())
	_, state := newWriter(t, recovery, "next-thread", false)
	require.Equal(t, expected, state)
	require.Equal(t, 1, finalParquetObjects(recovery, mem))
	requireKeysUnder(t, mem, "allowed/path/")
}

func TestAzureLoad2PCStateMissingMetadata(t *testing.T) {
	tbl := openTable(t, newAzureDestination(t, newMemoryS3(), ""), testSettings())
	_, state := newWriter(t, tbl, "incremental-thread", false)
	require.Nil(t, state)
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

// TestStagingCornerCasesKeptAsToday pins two known corner cases, both after a crash that leaves
// CDC and backfill staging behind together.
func TestStagingCornerCasesKeptAsToday(t *testing.T) {
	// Backfill recovery reads a partitioned CDC unit's files in _olake_2pc/<partition>/ as an
	// unfinished chunk and deletes them.
	t.Run("backfill recovery deletes partitioned CDC staging", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		cdcKey := tbl.stagingRootPrefix() + "region=eu/cdc.parquet"
		mem.put(cdcKey, []byte("cdc"))
		finishData, _, err := streamFinishState(&types.MetadataState{State: `{"lsn":"1/1"}`})
		require.NoError(t, err)
		mem.put(tbl.sharedFinishObjectKey(), finishData)

		_, _ = newWriter(t, tbl, "chunk", true)
		require.Nil(t, mem.get(cdcKey))
		require.NotNil(t, mem.get(tbl.sharedFinishObjectKey()), "a root file is no chunk folder: kept")
	})

	// The shared recovery promotes backfill chunk folders too.
	t.Run("shared recovery promotes backfill folders", func(t *testing.T) {
		mem := newMemoryS3()
		tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
		chunkPrefix := tbl.backfillStagingPrefix("chunk")
		mem.put(chunkPrefix+"part/data.parquet", []byte("chunk-data"))
		finishData, _, err := streamFinishState(&types.MetadataState{State: `{"lsn":"1/1"}`})
		require.NoError(t, err)
		mem.put(tbl.sharedFinishObjectKey(), finishData)

		_, state := newWriter(t, tbl, "cdc", false)
		require.Equal(t, `{"lsn":"1/1"}`, state.State)
		require.Equal(t, []byte("chunk-data"),
			mem.get(tbl.store().ObjectKey(tbl.basePath+"/"+hashThreadID("chunk")+"/part/data.parquet")))
	})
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
