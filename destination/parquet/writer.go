package parquet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
)

// parquetTempDirPattern names a unit's temp folder.
const parquetTempDirPattern = "olake-parquet-*"

// errWriterDone: the Writer's Commit already ran, or it aborted.
var errWriterDone = errors.New("parquet writer is already committed or aborted")

// parquetWriter is the Writer: one per unit of work. Its methods run on one goroutine at a time,
// so it holds no lock.
type parquetWriter struct {
	table *parquetTable
	opts  destination.WriterOptions
	// tempDir: object store only. This unit's local folder under the destination's temp root,
	// made with the unit's first file; files wait here until the commit step. Removed on Commit
	// and on Abort.
	tempDir string
	data    *filewriter.FileWriter // data files: in tempDir, or in place in local mode
	// committed: a retried backfill chunk whose ID metadata.json already holds
	committed bool
	done      bool // committed or aborted: Abort is a no-op
}

// EvolveSchema is the Table's local merge (no I/O), called by convert in a batch that needs new or
// wider columns.
func (w *parquetWriter) EvolveSchema(_ context.Context, proposed *arrow.Schema) (*arrow.Schema, error) {
	if w.done {
		return nil, errWriterDone
	}
	if proposed == nil {
		return nil, errors.New("no schema proposed")
	}
	return w.table.evolveSchema(proposed.Fields())
}

// Write splits rec by the path template and writes each slice to its partition's open file, in
// the unit's temp folder or in place in local mode. Files roll at max_file_size_mb. Write owns rec.
func (w *parquetWriter) Write(ctx context.Context, rec arrow.RecordBatch) error {
	defer rec.Release() // a schema the table published, written as it is
	if w.done {
		return errWriterDone
	}
	parts, err := w.table.paths.Split(ctx, rec) // one record per partition path, source order kept
	if err != nil {
		return err
	}
	defer filewriter.ReleaseSlices(parts)
	for _, s := range parts {
		if err := w.writeSlice(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

func (w *parquetWriter) writeSlice(ctx context.Context, s filewriter.Slice) error {
	out := s.Rec
	if w.table.raw != nil {
		// Raw mode: the partition columns were in the record for the path only. The file keeps
		// data + the OLake columns: a column selection, no value copied, with one schema pointer
		// for every file, so files don't roll on every write.
		var err error
		if out, err = w.table.raw.project(s.Rec); err != nil {
			return err
		}
		defer out.Release()
	}
	_, err := w.data.Write(ctx, s.Part, out) // local file; rolls by size
	return err
}

// Commit closes the files with no lock held (footers; they stay on local disk), then commits them
// with state under the Table's lock: upload to staging, finish.json, promote, merge metadata.json.
// Local mode has no 2PC: the files were written in place.
func (w *parquetWriter) Commit(ctx context.Context, state *types.MetadataState) error {
	if w.done {
		return errWriterDone
	}
	defer w.removeTempDir()         // on success and on failure
	files, err := w.data.Close(ctx) // 1. no lock: footers; the files stay on local disk
	if err != nil {
		return err
	}
	for _, f := range files {
		logger.Infof("Thread[%s]: Finished writing file [%s].", w.opts.ID, f.Path)
	}
	if err := ctx.Err(); err != nil {
		return err // nothing reaches the store after a cancel; Abort removes the files
	}
	switch {
	case w.table.store() == nil:
		// local mode: files were written in place, no 2PC
	case !w.opts.Backfill && len(files) == 0 && state == nil:
		// nothing to commit
	case w.committed && len(files) == 0:
		// a retry of a committed chunk: the driver skipped the read; nothing to commit again
	default:
		if err := w.table.commit(ctx, w, files, state); err != nil { // 2. under the lock
			return err // the caller aborts; staging is left to the next recoverStaging
		}
	}
	w.done = true // Abort is a no-op from here
	return nil
}

// Abort deletes this unit's local files (in local mode those are the written files) and the temp
// folder. It leaves staging as it is: the next recoverStaging decides on it. Idempotent, and it
// runs after a cancel too.
func (w *parquetWriter) Abort(ctx context.Context) error {
	if w.done {
		return nil
	}
	w.done = true
	for _, f := range w.data.Abort(ctx) { // open files are dropped by their output; closed ones are listed
		if err := os.Remove(f.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Warnf("Thread[%s]: Failed to delete file [%s], reason (aborting the unit): %s", w.opts.ID, f.Path, err)
			continue
		}
		logger.Debugf("Thread[%s]: Deleted file [%s], reason (aborting the unit).", w.opts.ID, f.Path)
	}
	w.removeTempDir()
	return nil
}

// createPartitionFile creates a partition's next data file for the FileWriter: named by
// utils.TimestampedFileName, under the partition's folder, in place (local mode) or in the unit's
// temp folder (object store).
func (w *parquetWriter) createPartitionFile(_ context.Context, p filewriter.Partition, _ filewriter.Kind,
) (string, filewriter.Output, error) {
	dir, err := w.partitionDir(p)
	if err != nil {
		return "", nil, err
	}
	filePath := filepath.Join(dir, utils.TimestampedFileName(constants.ParquetFileExt))
	out, err := filewriter.CreateLocalFile(filePath)
	if err != nil {
		return "", nil, destination.WriteFailure(fmt.Errorf("failed to create parquet file writer: %w", err))
	}
	logger.Infof("Thread[%s]: created new partition file[%s]", w.opts.ID, filePath)
	return filePath, out, nil
}

// partitionDir is the folder a partition's files are written to.
func (w *parquetWriter) partitionDir(p filewriter.Partition) (string, error) {
	dest := w.table.dest
	if dest.store == nil {
		return filepath.Join(dest.cfg.Path, p.Key), nil
	}
	if w.tempDir == "" {
		if err := os.MkdirAll(dest.tempRoot, os.ModePerm); err != nil {
			return "", fmt.Errorf("failed to create parquet temp path[%s]: %s", dest.tempRoot, err)
		}
		dir, err := os.MkdirTemp(dest.tempRoot, parquetTempDirPattern)
		if err != nil {
			return "", fmt.Errorf("failed to create parquet temp directory: %s", err)
		}
		w.tempDir = dir
	}
	return filepath.Join(w.tempDir, p.Path), nil
}

// removeTempDir deletes the unit's temp folder and what is left in it.
func (w *parquetWriter) removeTempDir() {
	if w.tempDir == "" {
		return
	}
	if err := os.RemoveAll(w.tempDir); err != nil {
		logger.Warnf("Thread[%s]: failed to delete parquet temp directory[%s]: %s", w.opts.ID, w.tempDir, err)
		return
	}
	w.tempDir = ""
}
