package parquet

// The two-phase commit to an object store: staging, finish.json, promote and metadata.json. The
// layout, the same one earlier versions wrote:
//
//	<basePath>/metadata.json                             committed state: chunk IDs, stream state
//	<basePath>/_olake_2pc/<sha256 of unit ID>/<part>/<f> a backfill unit's staged files
//	<basePath>/_olake_2pc/<sha256 of unit ID>/finish.json  its commit point: {"thread_id": ID}
//	<basePath>/_olake_2pc/<part>/<f>                     the CDC or incremental unit's staged files
//	<basePath>/_olake_2pc/finish.json                    its commit point: the stream state
//
// Every function here runs under the Table's lock: in NewWriter (recovery, the state read) and in
// the commit step. Nothing uploads to staging outside that lock, so recovery may delete every
// unfinished folder it finds.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
)

const (
	parquet2PCDir          = "_olake_2pc"
	parquet2PCFinishFile   = "finish.json"
	parquet2PCMetadataFile = "metadata.json"
)

type parquet2PCStagingEntry struct {
	prefix   string
	finished bool
}

type parquet2PCBackfillFinish struct {
	ThreadID string `json:"thread_id"`
}

// load2PCState rolls staged remote commits forward before returning durable table metadata.
func (t *parquetTable) load2PCState(ctx context.Context, backfill bool) (*types.MetadataState, error) {
	if err := t.recoverStaging(ctx, backfill); err != nil {
		return nil, err
	}
	return t.readMetadata(ctx)
}

// recoverStaging resolves the layout used by the unit's sync phase. A backfill unit looks at every
// chunk folder: finished → finalize, unfinished → delete. A CDC or incremental unit looks at the
// shared folder: a root finish.json → finalize, none → delete what is under _olake_2pc/. A CDC
// retry gets a new ID but uses the same shared folder, so it finds its failed attempt.
func (t *parquetTable) recoverStaging(ctx context.Context, backfill bool) error {
	if backfill {
		return t.recoverBackfillStaging(ctx)
	}
	return t.recoverSharedStaging(ctx)
}

// recoverBackfillStaging resolves each full-refresh chunk independently.
//
// Known limitation: after a crash that leaves CDC and backfill staging behind together, a
// partitioned CDC unit's files in _olake_2pc/<partition path>/ read as an unfinished chunk here and
// are deleted. A staging folder per unit would fix it.
func (t *parquetTable) recoverBackfillStaging(ctx context.Context) error {
	entries, err := t.listBackfillStagingEntries(ctx)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		if !entry.finished {
			// Without finish.json, the previous attempt did not reach the commit boundary.
			if err := t.deleteStagingPrefix(ctx, entry.prefix); err != nil {
				return err
			}
			continue
		}

		// A finished attempt is rolled forward before its staging objects are removed.
		threadID, err := t.readBackfillFinish(ctx, entry.prefix+parquet2PCFinishFile)
		if err != nil {
			return err
		}
		if err := t.finalizeBackfillStaging(ctx, entry.prefix, threadID); err != nil {
			return err
		}
	}
	return nil
}

// recoverSharedStaging resolves the single CDC/incremental staging area.
//
// Known limitation: with a root finish.json, the promote below also moves any backfill chunk
// folders it finds under _olake_2pc/ into the table path.
func (t *parquetTable) recoverSharedStaging(ctx context.Context) error {
	prefix := t.stagingRootPrefix()
	keys, err := t.listKeys(ctx, prefix)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}

	finishKey := t.sharedFinishObjectKey()
	if !slices.Contains(keys, finishKey) {
		return t.deleteStagingPrefix(ctx, prefix)
	}

	data, err := t.readObject(ctx, finishKey)
	if err != nil {
		return err
	}
	finishedState, err := parseFinishState(data)
	if err != nil {
		return err
	}
	if finishedState == nil {
		return fmt.Errorf("parquet 2pc metadata state is missing from shared staging")
	}
	return t.finalizeStreamStaging(ctx, prefix, *finishedState)
}

// finalize is the commit step after finish.json landed. Promote (copy each staged file to its final
// path, delete the staged copy) → merge metadata.json (the chunk ID, or the stream state) → delete
// the folder, finish.json last.
func (t *parquetTable) finalize(ctx context.Context, prefix string, finish finishRecord) error {
	if finish.backfill {
		return t.finalizeBackfillStaging(ctx, prefix, finish.threadID)
	}
	return t.finalizeStreamStaging(ctx, prefix, finish.state)
}

func (t *parquetTable) finalizeBackfillStaging(ctx context.Context, prefix, threadID string) error {
	if err := t.promoteStaging(ctx, prefix); err != nil {
		return err
	}
	if err := t.commitBackfillMetadata(ctx, threadID); err != nil {
		return err
	}
	return t.deleteStagingPrefix(ctx, prefix)
}

func (t *parquetTable) finalizeStreamStaging(ctx context.Context, prefix string, state types.MetadataState) error {
	if err := t.promoteStaging(ctx, prefix); err != nil {
		return err
	}
	if err := t.commitStreamMetadata(ctx, state); err != nil {
		return err
	}
	return t.deleteStagingPrefix(ctx, prefix)
}

// finishRecord is what a unit's finish.json holds, and what its commit merges into metadata.json.
type finishRecord struct {
	backfill bool
	threadID string              // backfill: the chunk ID recorded in full_refresh_committed_ids
	state    types.MetadataState // CDC and incremental: the state merged into metadata.json
	data     []byte              // finish.json's bytes
}

// newFinishRecord builds the unit's finish.json before anything touches the store. A CDC or
// incremental unit must carry a state: its files can't be committed without the checkpoint that
// matches them.
func newFinishRecord(backfill bool, threadID string, state *types.MetadataState) (finishRecord, error) {
	if backfill {
		data, err := backfillFinishState(threadID)
		if err != nil {
			return finishRecord{}, err
		}
		return finishRecord{backfill: true, threadID: threadID, data: data}, nil
	}
	data, parsed, err := streamFinishState(state)
	if err != nil {
		return finishRecord{}, err
	}
	return finishRecord{state: parsed, data: data}, nil
}

// writeFinish writes the unit's finish.json: its commit point.
func (t *parquetTable) writeFinish(ctx context.Context, opts destination.WriterOptions, data []byte) error {
	key := t.sharedFinishObjectKey()
	if opts.Backfill {
		key = t.backfillFinishObjectKey(opts.ID)
	}
	return t.writeObject(ctx, key, data)
}

func backfillFinishState(threadID string) ([]byte, error) {
	data, err := json.Marshal(parquet2PCBackfillFinish{ThreadID: threadID})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal parquet 2pc backfill finish state: %s", err)
	}
	return data, nil
}

func (t *parquetTable) readBackfillFinish(ctx context.Context, key string) (string, error) {
	data, err := t.readObject(ctx, key)
	if err != nil {
		return "", err
	}

	var state parquet2PCBackfillFinish
	if err := json.Unmarshal(data, &state); err != nil {
		return "", fmt.Errorf("failed to unmarshal parquet 2pc backfill finish state: %s", err)
	}
	if state.ThreadID == "" {
		return "", fmt.Errorf("parquet 2pc backfill thread ID is missing from finish state")
	}
	return state.ThreadID, nil
}

// streamFinishState serializes the unit's state for finish.json and returns the same state in the
// typed form used to update metadata.json. A nil or empty state is refused: a nil state marshals
// to "null", which parses as no state.
func streamFinishState(finalMetadataState *types.MetadataState) ([]byte, types.MetadataState, error) {
	data, err := json.Marshal(finalMetadataState)
	if err != nil {
		return nil, types.MetadataState{}, fmt.Errorf("failed to marshal parquet 2pc finish state: %s", err)
	}
	state, err := parseFinishState(data)
	if err != nil {
		return nil, types.MetadataState{}, err
	}
	if state == nil {
		return nil, types.MetadataState{}, fmt.Errorf("cannot commit parquet CDC or incremental files without metadata state")
	}
	return data, *state, nil
}

func parseFinishState(data []byte) (*types.MetadataState, error) {
	trimmedData := bytes.TrimSpace(data)
	if len(trimmedData) == 0 || bytes.Equal(trimmedData, []byte("{}")) || bytes.Equal(trimmedData, []byte("null")) {
		return nil, nil //nolint:nilnil // empty finish state carries no CDC or incremental checkpoint
	}

	var state types.MetadataState
	if err := json.Unmarshal(trimmedData, &state); err != nil {
		return nil, fmt.Errorf("failed to unmarshal parquet 2pc finish state: %s", err)
	}
	return &state, nil
}

func (t *parquetTable) commitBackfillMetadata(ctx context.Context, threadID string) error {
	state, err := t.readMetadata(ctx)
	if err != nil {
		return err
	}
	if state == nil {
		state = &types.MetadataState{}
	}

	if !slices.Contains(state.FullRefreshCommittedIDs, threadID) {
		state.FullRefreshCommittedIDs = append(state.FullRefreshCommittedIDs, threadID)
	}
	dedupInserts := true
	state.DedupInserts = &dedupInserts
	return t.writeMetadata(ctx, state)
}

func (t *parquetTable) commitStreamMetadata(ctx context.Context, finishedState types.MetadataState) error {
	state, err := t.readMetadata(ctx)
	if err != nil {
		return err
	}
	if state == nil {
		state = &types.MetadataState{}
	}
	if err := mergeStreamMetadataState(state, &finishedState); err != nil {
		return err
	}
	return t.writeMetadata(ctx, state)
}

// writeMetadata writes metadata.json through types.MetadataState. Its fields match what earlier
// releases write, so either release reads the other's file; a field a release doesn't know is
// dropped on its next write. Store errors are wrapped with %w, so they stay classifiable.
func (t *parquetTable) writeMetadata(ctx context.Context, state *types.MetadataState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to marshal parquet 2pc metadata: %s", err)
	}
	if err := t.writeObject(ctx, t.metadataObjectKey(), data); err != nil {
		return fmt.Errorf("failed to write parquet 2pc metadata: %w", err)
	}
	return nil
}

// mergeStreamMetadataState preserves checkpoints committed by parallel writers for the same stream:
// Kafka runs one CDC unit per reader per stream, and each reader's partition offsets are merged
// into the state, not overwritten.
func mergeStreamMetadataState(current, next *types.MetadataState) error {
	if next.ID != nil {
		current.ID = next.ID
	}
	if next.State != nil {
		state, err := mergeState(current.State, next.State)
		if err != nil {
			return err
		}
		current.State = state
	}
	if next.DedupInserts != nil {
		current.DedupInserts = next.DedupInserts
	}
	return nil
}

func mergeState(current, next any) (any, error) {
	currentState, currentOK := jsonObject(current)
	nextState, nextOK := jsonObject(next)
	if !currentOK || !nextOK {
		return next, nil
	}

	for key, value := range nextState {
		currentState[key] = value
	}
	data, err := json.Marshal(currentState)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal merged parquet 2pc state: %s", err)
	}
	return string(data), nil
}

func jsonObject(value any) (map[string]any, bool) {
	state, ok := value.(string)
	if !ok {
		return nil, false
	}

	var result map[string]any
	decoder := json.NewDecoder(strings.NewReader(state))
	decoder.UseNumber()
	if err := decoder.Decode(&result); err != nil || result == nil {
		return nil, false
	}
	return result, true
}

// readMetadata returns the latest durable destination checkpoint.
func (t *parquetTable) readMetadata(ctx context.Context) (*types.MetadataState, error) {
	data, err := t.readObject(ctx, t.metadataObjectKey())
	if err != nil {
		if objectNotFound(t.store(), err) {
			return nil, nil //nolint:nilnil // missing metadata denotes a fresh table
		}
		return nil, fmt.Errorf("failed to read parquet 2pc metadata: %w", err)
	}

	var state types.MetadataState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("failed to unmarshal parquet 2pc metadata: %s", err)
	}
	return &state, nil
}

// listBackfillStagingEntries groups remote objects by full-refresh thread.
func (t *parquetTable) listBackfillStagingEntries(ctx context.Context) ([]parquet2PCStagingEntry, error) {
	rootPrefix := t.stagingRootPrefix()
	keys, err := t.listKeys(ctx, rootPrefix)
	if err != nil {
		return nil, err
	}

	entries := make([]parquet2PCStagingEntry, 0)
	for _, key := range keys {
		relativePath := strings.TrimPrefix(key, rootPrefix)
		// For "<thread-hash>/partition/data.parquet", parts[0] is the thread directory and parts[1] is the staged path.
		parts := strings.SplitN(relativePath, "/", 2)
		if len(parts) != 2 {
			continue
		}

		threadHash, stagedPath := parts[0], parts[1]
		entryPrefix := rootPrefix + threadHash + "/"
		if len(entries) == 0 || entries[len(entries)-1].prefix != entryPrefix {
			entries = append(entries, parquet2PCStagingEntry{
				prefix: entryPrefix,
			})
		}
		if stagedPath == parquet2PCFinishFile {
			entries[len(entries)-1].finished = true
		}
	}
	return entries, nil
}

// promoteStaging copies staged data into the visible table path.
func (t *parquetTable) promoteStaging(ctx context.Context, stagingPrefix string) error {
	keys, err := t.listKeys(ctx, stagingPrefix)
	if err != nil {
		return err
	}

	for _, key := range keys {
		relativePath := strings.TrimPrefix(key, stagingPrefix)
		if relativePath == "" || relativePath == parquet2PCFinishFile {
			continue
		}

		finalKey := t.store().ObjectKey(path.Join(t.basePath, relativePath))
		if err := t.copyObject(ctx, key, finalKey); err != nil {
			return err
		}
		if err := t.deleteObject(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// upload stages the unit's closed files under prefix, in parallel with retries, and deletes each
// local file once it is uploaded. It runs in the commit step, under the Table's lock.
func (t *parquetTable) upload(ctx context.Context, threadID, prefix string, files []filewriter.FileInfo) error {
	if len(files) == 0 {
		return nil
	}

	store := t.store()
	concurrency := min(runtime.GOMAXPROCS(0)*2, len(files))
	return utils.Concurrent(ctx, files, concurrency, func(uploadCtx context.Context, info filewriter.FileInfo, _ int) error {
		stagingKey := prefix + strings.TrimLeft(stagedPath(info), "/")

		err := t.retryRemote(uploadCtx, func(retryCtx context.Context) error {
			file, err := os.Open(info.Path)
			if err != nil {
				return fmt.Errorf("failed to open file %s: %s", info.Path, err)
			}
			defer file.Close()
			if err := store.UploadFile(retryCtx, stagingKey, file); err != nil {
				return fmt.Errorf("failed to upload file to %s (%s): %w", storeKind(store), stagingKey, err)
			}
			return nil
		})
		if err != nil {
			return err
		}

		if err := os.Remove(info.Path); err != nil {
			logger.Warnf("Thread[%s]: Failed to delete file [%s], reason (uploaded to %s): %s", threadID, info.Path, storeKind(store), err)
		}
		logger.Infof("Thread[%s]: successfully uploaded file to /%s : /%s", threadID, storeKind(store), stagingKey)
		return nil
	})
}

func (t *parquetTable) copyObject(ctx context.Context, sourceKey, destinationKey string) error {
	return t.retryRemote(ctx, func(ctx context.Context) error {
		return t.store().Copy(ctx, sourceKey, destinationKey)
	})
}

func (t *parquetTable) deleteStagingPrefix(ctx context.Context, prefix string) error {
	keys, err := t.listKeys(ctx, prefix)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}

	finishKey := prefix + parquet2PCFinishFile
	dataKeys := make([]string, 0, len(keys))
	hasFinish := false
	for _, key := range keys {
		if key == finishKey {
			hasFinish = true
			continue
		}
		dataKeys = append(dataKeys, key)
	}
	if len(dataKeys) > 0 {
		if err := utils.Concurrent(ctx, dataKeys, min(len(dataKeys), 8), func(deleteCtx context.Context, key string, _ int) error {
			return t.deleteObject(deleteCtx, key)
		}); err != nil {
			return err
		}
	}
	if hasFinish {
		return t.deleteObject(ctx, finishKey)
	}
	return nil
}

func (t *parquetTable) listKeys(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	err := t.retryRemote(ctx, func(ctx context.Context) error {
		var err error
		keys, err = t.store().List(ctx, prefix)
		return err
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(keys)
	return keys, nil
}

func (t *parquetTable) deleteObject(ctx context.Context, key string) error {
	return t.retryRemote(ctx, func(ctx context.Context) error {
		return t.store().Delete(ctx, key)
	})
}

func (t *parquetTable) writeObject(ctx context.Context, key string, data []byte) error {
	return t.retryRemote(ctx, func(ctx context.Context) error {
		return t.store().Put(ctx, key, data)
	})
}

func (t *parquetTable) readObject(ctx context.Context, key string) ([]byte, error) {
	var data []byte
	err := t.retryRemote(ctx, func(ctx context.Context) error {
		var err error
		data, err = t.store().Get(ctx, key)
		return err
	})
	return data, err
}

// retryRemote retries a store call only when the store throttled it.
func (t *parquetTable) retryRemote(ctx context.Context, operation func(context.Context) error) error {
	return utils.RetryWithSkip(ctx, 3, time.Minute, func(err error) bool {
		return objectRateLimited(t.store(), err)
	}, operation)
}

func (t *parquetTable) stagingRootPrefix() string {
	return t.store().ObjectKey(path.Join(t.basePath, parquet2PCDir)) + "/"
}

func (t *parquetTable) backfillStagingPrefix(threadID string) string {
	return t.stagingRootPrefix() + hashThreadID(threadID) + "/"
}

// stagingPrefix is the unit's staging folder: a backfill unit gets _olake_2pc/<sha256 of the ID>/;
// CDC and incremental units share _olake_2pc/.
func (t *parquetTable) stagingPrefix(backfill bool, threadID string) string {
	if backfill {
		return t.backfillStagingPrefix(threadID)
	}
	return t.stagingRootPrefix()
}

func (t *parquetTable) sharedFinishObjectKey() string {
	return t.stagingRootPrefix() + parquet2PCFinishFile
}

func (t *parquetTable) backfillFinishObjectKey(threadID string) string {
	return t.backfillStagingPrefix(threadID) + parquet2PCFinishFile
}

func (t *parquetTable) metadataObjectKey() string {
	return t.store().ObjectKey(path.Join(t.basePath, parquet2PCMetadataFile))
}

func hashThreadID(threadID string) string {
	sum := sha256.Sum256([]byte(threadID))
	return hex.EncodeToString(sum[:])
}

// stagedPath is a closed file's path under its unit's staging prefix, and later under the table
// path: the partition folder relative to the table path, then the file name.
func stagedPath(info filewriter.FileInfo) string {
	return filepath.ToSlash(filepath.Join(info.Partition.Path, filepath.Base(info.Path)))
}
