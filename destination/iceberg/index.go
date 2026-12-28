package iceberg

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// indexScanFlushRows is how many scanned rows are buffered in memory before being
// written to the index. Bounds the memory a full table rebuild can take.
const indexScanFlushRows = 200_000

// reconcileTableIndex makes the row index agree with the table before the Writer writes its first
// record: migrate equality deletes if the table has any, then compare the index checkpoint with
// the table's tip.
//
//	equal → nothing      checkpoint set → incremental scan from it      0 → full scan
//
// Invariant: an index at checkpoint X is used only against a table whose current snapshot is X.
// NewWriter calls it under the Table's lock, on the new Writer's Java session.
func (t *icebergTable) reconcileTableIndex(ctx context.Context, session javaSession, tip int64, hasEqDeletes bool) error {
	if t.index == nil {
		return nil // equality or append mode: no row index
	}

	if hasEqDeletes {
		// Rewrite straight into the stream's target encoding, one commit, not eq -> pos -> dv.
		migrated, err := t.destination.java.MigrateEqualityDeletes(ctx, session, protoDeleteMode(t.settings.UpdateType))
		if err != nil {
			return fmt.Errorf("failed to migrate equality deletes of table[%s]: %w", t.identifier, err)
		}
		logger.Infof("Table[%s]: rewrote %d equality delete file(s) as %d %s delete(s)",
			t.identifier, migrated.GetRewrittenDeleteFiles(), migrated.GetPositionalDeletesWritten(), t.settings.UpdateType)
	}

	indexed, err := t.index.LastCommittedSnapshot()
	if err != nil {
		return fmt.Errorf("failed to read stream index checkpoint of table[%s]: %w", t.identifier, err)
	}
	if indexed == tip && !hasEqDeletes {
		logger.Infof("Table[%s]: stream index is already up to date at snapshot[%d]", t.identifier, tip)
		return nil
	}

	var from *int64
	if indexed != 0 {
		from = &indexed
	}
	return t.fillTableIndex(ctx, session, from)
}

// fillTableIndex streams row locations from the table into the index; from set: only the files
// added after that snapshot (incremental), else the whole table after the index is emptied.
func (t *icebergTable) fillTableIndex(ctx context.Context, session javaSession, from *int64) error {
	// Canceled on return, which stops Java's scan if this side fails first.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	scan, err := t.destination.java.clients.ScanTableForIndexing(ctx, &proto.TableIndexScanRequest{
		ThreadId:       session.id,
		FromSnapshotId: from,
	})
	if err != nil {
		return fmt.Errorf("failed to start stream index scan of table[%s]: %w", t.identifier, err)
	}

	if from == nil {
		logger.Infof("Table[%s]: not found starting index snapshot id, truncating stream index before rebuild", t.identifier)
		if err := t.index.Truncate(); err != nil {
			return fmt.Errorf("failed to empty stream index of table[%s] before rebuild: %w", t.identifier, err)
		}
	} else {
		logger.Infof("Table[%s]: starting stream index scan from snapshot[%d]", t.identifier, *from)
	}

	snapshotID, entries, err := drainTableIndexScan(scan, t.index)
	if err != nil {
		return fmt.Errorf("failed to drain table index scan of table[%s]: %w", t.identifier, err)
	}

	logger.Infof("Table[%s]: indexed %d row(s) up to snapshot[%d]", t.identifier, entries, snapshotID)
	return nil
}

// drainTableIndexScan writes every scanned row into index and moves the checkpoint to the scan's
// snapshot at the end.
func drainTableIndexScan(scan proto.TableIndexService_ScanTableForIndexingClient, index types.StreamIndex,
) (snapshotID, entries int64, err error) {
	pending := types.NewStreamIndexThread(index)
	buffered := 0

	// flush writes the rows accumulated so far without advancing the checkpoint, so a
	// full table scan never has to hold every row of the table in memory at once.
	// Rows are safe to publish early because they are only reachable once the
	// checkpoint moves: a crash mid-scan leaves the old checkpoint in place and the
	// next sync rebuilds (truncating) or resumes from it.
	flush := func() error {
		if buffered == 0 {
			return nil
		}
		if err := index.Commit(pending, nil); err != nil {
			return fmt.Errorf("failed to flush %d stream index row(s): %w", buffered, err)
		}
		pending = types.NewStreamIndexThread(index)
		buffered = 0
		return nil
	}

	for {
		batch, err := scan.Recv()
		if errors.Is(err, io.EOF) {
			// The checkpoint rides with the final flush, written only after every
			// entry the scan produced is durable in the index.
			if err := index.Commit(pending, &snapshotID); err != nil {
				return 0, 0, fmt.Errorf("failed to checkpoint stream index at snapshot[%d]: %w", snapshotID, err)
			}
			return snapshotID, entries, nil
		}
		if err != nil {
			return 0, 0, fmt.Errorf("stream index scan failed: %w", err)
		}

		snapshotID = batch.GetSnapshotId()
		for _, entry := range batch.GetEntries() {
			pending.Put(entry.GetOlakeId(), types.RowLocation{
				FilePath: entry.GetFilePath(),
				Position: entry.GetPosition(),
			})
		}

		entries += int64(len(batch.GetEntries()))
		buffered += len(batch.GetEntries())

		if buffered >= indexScanFlushRows {
			if err := flush(); err != nil {
				return 0, 0, err
			}
		}
	}
}
