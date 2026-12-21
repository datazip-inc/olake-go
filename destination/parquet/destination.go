// Package parquet is the Parquet destination: Parquet files on local disk, or on S3 or Azure Blob
// through a two-phase commit, with the file layout, path template and state file earlier versions
// wrote. It writes the Arrow records the pipeline builds through the shared FileWriter.
//
// Three levels, as every engine: parquetDestination (one per process), parquetTable (one per
// stream), parquetWriter (one per unit of work). No delete files, no row index, no field IDs.
package parquet

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

func init() { destination.Registered[types.Parquet] = newDestination }

// parquetDestination is the Destination: one per process. Read-only after newDestination, so
// Tables and Writers share it without a lock.
type parquetDestination struct {
	cfg   *Config     // base path, store settings, max_file_size_mb
	store objectStore // S3 or Azure; nil = local mode
	// tempRoot: object store only, os.TempDir(). Each unit's temp folder is made under it, and its
	// files wait there until the commit step.
	tempRoot     string
	maxFileBytes int64 // a data file rolls once it reaches this: max_file_size_mb
}

// newDestination parses the config and builds the object store client (none in local mode).
func newDestination(cfg any) (destination.Destination, error) {
	config := &Config{}
	if err := utils.Unmarshal(cfg, config); err != nil {
		return nil, fmt.Errorf("failed to unmarshal parquet config: %w", err)
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("failed to validate parquet config: %w", err)
	}
	d := &parquetDestination{cfg: config, maxFileBytes: config.maxFileBytes()}
	if config.usingAzure() || config.usingS3() {
		store, err := newObjectStore(config)
		if err != nil {
			return nil, fmt.Errorf("failed to create object store: %w", err)
		}
		d.store = store
		// TODO: finished files stay here until commit, so a sync needs temp disk for one file per
		// thread. Upload files as they close, or honor local_path with a fallback to TempDir.
		d.tempRoot = os.TempDir()
	}
	return d, nil
}

// Check writes a test object when a store is set; then the local folder (the store's temp folder,
// or the local path) must be writable. Parquet has no per-table setting to check: the path
// template renders anything.
func (d *parquetDestination) Check(ctx context.Context, _ []destination.TableSettings) error {
	root := d.cfg.Path
	switch {
	case d.store != nil:
		testKey := d.store.ObjectKey(path.Join("olake_writer_test", utils.TimestampedFileName(".txt")))
		if err := d.store.Put(ctx, testKey, []byte("write test")); err != nil {
			return fmt.Errorf("failed to write test file to %s: %w", storeKind(d.store), err)
		}
		root = d.tempRoot
		logger.Infof("%s writer configuration found", storeKind(d.store))
	case d.cfg.Path != "":
		logger.Infof("local writer configuration found, writing at location[%s]", d.cfg.Path)
	default:
		return errNoDestination()
	}

	if err := os.MkdirAll(root, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create path: %w", err)
	}
	tempFile, err := os.CreateTemp(root, "temporary-*.txt")
	if err != nil {
		return fmt.Errorf("directory is not writable: %w", err)
	}
	_ = tempFile.Close()
	_ = os.Remove(tempFile.Name())
	return nil
}

// errNoDestination is the error for a config with neither a store nor a local path.
func errNoDestination() error {
	return errs.Precondition(errs.ConfigInvalid, codeNoDestinationConfigured,
		fmt.Errorf("invalid configuration found"))
}

// OpenTable seeds the table's schema from settings.Schema. It does no recovery: each unit recovers
// in NewWriter and in its commit step.
func (d *parquetDestination) OpenTable(_ context.Context, settings destination.TableSettings) (destination.Table, error) {
	t := &parquetTable{
		dest:     d,
		settings: settings,
		basePath: basePath(settings.Ref),
	}
	t.paths = newPathPartitioner(t.basePath, settings)
	schema := tableSchema(settings.Schema, settings.Raw)
	t.schema.Store(schema)
	if settings.Raw {
		partition := make([]string, 0, len(settings.Partition))
		for _, f := range settings.Partition {
			partition = append(partition, f.Column)
		}
		t.raw = newRawLayout(schema, partition)
	}
	t.props = filewriter.ParquetProps()
	return t, nil
}

// basePath is <database>/<table>: the stream's database override, else its
// source namespace (types.ConfiguredStream.GetDestinationDatabase with no default database).
func basePath(ref destination.TableRef) string {
	database := ref.DestinationDatabase
	if database == "" {
		database = ref.SourceNamespace
	}
	return filepath.Join(database, ref.DestinationTableName)
}

// DropTables deletes each table's folder: its files, _olake_2pc/ and metadata.json. The table's
// path is the one its files are written under.
func (d *parquetDestination) DropTables(ctx context.Context, refs []destination.TableRef) error {
	if len(refs) == 0 {
		logger.Infof("no streams selected for clearing, skipping clear operation")
		return nil
	}
	if d.store == nil {
		if d.cfg.Path == "" {
			// No destination is configured: a relative table path would point into the working
			// folder.
			return errNoDestination()
		}
		if err := d.clearLocalFiles(refs); err != nil {
			return fmt.Errorf("failed to clear local files: %w", err)
		}
		return nil
	}
	if err := d.clearRemoteFiles(ctx, refs); err != nil {
		return fmt.Errorf("failed to clear %s files: %w", storeKind(d.store), err)
	}
	return nil
}

func (d *parquetDestination) clearLocalFiles(refs []destination.TableRef) error {
	for _, ref := range refs {
		streamPath := filepath.Join(d.cfg.Path, basePath(ref))
		logger.Infof("clearing local path: %s", streamPath)

		if _, err := os.Stat(streamPath); os.IsNotExist(err) {
			logger.Debugf("local path does not exist, skipping: %s", streamPath)
			continue
		}
		if err := os.RemoveAll(streamPath); err != nil {
			return fmt.Errorf("failed to remove local path %s: %w", streamPath, err)
		}
	}
	return nil
}

func (d *parquetDestination) clearRemoteFiles(ctx context.Context, refs []destination.TableRef) error {
	for _, ref := range refs {
		// The trailing slash keeps a sibling such as <table>_backup.
		prefix := d.store.ObjectKey(filepath.ToSlash(basePath(ref))) + "/"
		logger.Debugf("clearing %s prefix: %s", storeKind(d.store), prefix)
		started := time.Now()
		if err := d.store.DeletePrefix(ctx, prefix); err != nil {
			return fmt.Errorf("failed to clear %s prefix %s: %w", storeKind(d.store), prefix, err)
		}
		logger.Debugf("successfully cleared %s prefix: %s in %s", storeKind(d.store), prefix, time.Since(started))
	}
	return nil
}

// Close releases process resources: the Parquet engine holds none.
func (d *parquetDestination) Close(context.Context) error { return nil }
