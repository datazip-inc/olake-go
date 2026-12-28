package iceberg

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// icebergTable is the Table: one per stream, shared by its Writers. Only it locks: NewWriter,
// evolveSchema and the commit step hold mu, so they run one at a time per table. Schema is an
// atomic load and never waits.
type icebergTable struct {
	destination  *icebergDestination
	settings     destination.TableSettings
	identifier   string            // "<database>.<table>"
	request      tableRequest      // GET_OR_CREATE_TABLE's table part, for every Writer's session
	partitioner  *partitioner      // from the table's partition spec
	properties   tableProperties   // the table's write properties, read in OpenTable
	index        types.StreamIndex // pebble row index; nil in equality and append mode
	idColumn     int               // position of _olake_id: the same in every schema version (evolve appends)
	opTypeColumn int               // position of _op_type

	mu     sync.Mutex                   // NewWriter, evolveSchema, the commit step
	schema atomic.Pointer[arrow.Schema] // Arrow + field IDs; a new pointer on every evolve
}

func (t *icebergTable) Schema() *arrow.Schema { return t.schema.Load() }

// evolveSchema is where OLake changes a table's schema. Called by Writer.EvolveSchema, from
// convert, on that Writer's Java session. A change made outside OLake is read by the next
// OpenTable.
func (t *icebergTable) evolveSchema(ctx context.Context, session javaSession, proposed []arrow.Field,
) (*arrow.Schema, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	current := t.schema.Load()
	needed, err := changes(current, proposed) // recheck under the lock
	if err != nil {
		return nil, err
	}
	if len(needed) == 0 {
		return current, nil // another Writer evolved first: no Java call
	}
	// One EVOLVE_SCHEMA on the calling Writer's session. Java retries up to 5 times: refresh →
	// unionByNameWith → sameSchema (skipped if someone already applied it) → commit. Other
	// Writers' sessions keep an older table until Java refreshes it before their commit; their Go
	// side builds with the new schema from here on.
	response, err := t.destination.java.EvolveSchema(ctx, session, needed)
	if err != nil {
		return nil, err
	}
	next, err := publishedSchema(response)
	if err != nil {
		return nil, fmt.Errorf("table[%s]: %w", t.identifier, err)
	}
	t.schema.Store(next) // published: every later convert builds with it
	logger.Infof("Table[%s]: schema evolved to version %d: %d new or wider column(s)",
		t.identifier, response.GetSchemaId(), len(needed))
	return next, nil
}

// NewWriter starts one unit. Under the lock: open the unit's Java session, read olake_2pc
// fresh, reconcile the row index.
func (t *icebergTable) NewWriter(ctx context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	if opts.ID == "" {
		return nil, nil, fmt.Errorf("table[%s]: a Writer needs an ID", t.identifier)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	upsert := !t.settings.Append && !opts.Backfill
	session, opened, err := t.destination.java.OpenSession(ctx, opts.ID, t.request, upsert)
	if err != nil {
		return nil, nil, err
	}
	// Converts equality deletes the table still has, then indexes the files the index hasn't seen.
	if err := t.reconcileTableIndex(ctx, session, opened.snapshotID, opened.hasEqualityDeletes); err != nil {
		t.destination.java.closeQuietly(ctx, session)
		return nil, nil, err
	}

	state := opened.state
	writer := &icebergWriter{
		table:   t,
		opts:    opts,
		session: session,
		index:   types.NewStreamIndexThread(t.index), // nil in equality and append mode
		rules: &deleteRules{
			mode:              t.settings.UpdateType,
			upsert:            upsert,
			unmatchedAsInsert: t.settings.UnmatchedUpdateAsInsert,
			// Insert dedup window: unset → open. A backfill commit sets it true; the CDC run's
			// final state sets it false.
			insertWindowOpen: state.DedupInserts == nil || *state.DedupInserts,
		},
		// A retried backfill chunk that already committed has its ID in olake_2pc. The driver
		// skips the read and closes the Thread; Commit then finds nothing to do.
		committed: opts.Backfill && slices.Contains(state.FullRefreshCommittedIDs, opts.ID),
	}
	writer.dataFiles = filewriter.New(t.spec(filewriter.Data, session))
	if upsert {
		switch t.settings.UpdateType {
		case types.UpdateTypeEquality:
			writer.equalitySchema = t.properties.equalitySchema
			writer.equalityFiles = filewriter.New(t.spec(filewriter.EqualityDelete, session))
			writer.positionFiles = filewriter.New(t.spec(filewriter.PositionDelete, session)) // copies this Writer wrote
			writer.seen = map[string]rowReference{}
		case types.UpdateTypePosition:
			writer.positionFiles = filewriter.New(t.spec(filewriter.PositionDelete, session))
		case types.UpdateTypeDeletionVector:
			writer.deletionVectors = newDVPositions(t.destination.java, session) // streamed to Java every 100,000
		}
	}
	if writer.index != nil {
		// Postgres unchanged TOAST. The data FileWriter's Flush makes an open file readable.
		writer.resolver = newUnavailableValuesResolver(opts.ID, columnNamesOf(t.settings), writer.dataFiles.Flush, writer.index,
			t.destination.java.clients)
	}
	return writer, state, nil
}

// spec is one file kind's settings for a Writer: the table's write properties, the file's
// key-value metadata, and the session that names and stores its files. Called under mu.
func (t *icebergTable) spec(kind filewriter.Kind, session javaSession) filewriter.Spec {
	spec := filewriter.Spec{Kind: kind, NewOutput: newOutput(t.destination.java, session)}
	switch kind {
	case filewriter.Data:
		spec.Properties, spec.TargetSize = t.properties.data, t.properties.dataTargetSize
		spec.Properties.KeyValueFor = dataKeyValue
		spec.Partitioner = t.partitioner
	case filewriter.EqualityDelete:
		spec.Properties, spec.TargetSize = t.properties.deletes, t.properties.deleteTargetSize
		spec.Properties.KeyValue = t.properties.equalityKeyValue
	case filewriter.PositionDelete:
		spec.Properties, spec.TargetSize = t.properties.deletes, t.properties.deleteTargetSize
		spec.Properties.KeyValue = t.properties.positionKeyValue
		spec.PositionSchema = positionDeleteSchema
	}
	return spec
}

// commit is the commit step of Writer.Commit: files and olake_2pc state in one snapshot, then the
// row index.
func (t *icebergTable) commit(ctx context.Context, writer *icebergWriter, files []filewriter.FileInfo,
	state *types.MetadataState) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var base *int64
	if t.index != nil {
		// The index checkpoint is the commit base. Only in index modes: Java then validates the
		// commit against it (validateFromSnapshot, validateDeletedFiles,
		// validateNoConflictingDeleteFiles, validateDataFilesExist). In equality mode the Writers
		// of one Kafka sync commit equality deletes side by side, which those checks would refuse.
		checkpoint, err := t.index.LastCommittedSnapshot()
		if err != nil {
			return fmt.Errorf("table[%s]: failed to read the row index checkpoint: %w", t.identifier, err)
		}
		base = &checkpoint
	}
	snapshot, err := t.destination.java.RegisterAndCommit(ctx, writer.session, commitRequest{
		files: files, state: state, base: base,
	})
	if err != nil {
		return fmt.Errorf("table[%s]: %w", t.identifier, err) // a lost answer too: the retry's NewWriter reads olake_2pc
	}
	if t.index != nil && writer.index != nil && snapshot != 0 {
		// The data is committed from here on, so an index error must not fail the unit: Close
		// would roll back the counters and the driver would retry a unit that is done. The
		// checkpoint did not move, so the next reconcileTableIndex scans the gap.
		if err := t.index.Commit(writer.index, &snapshot); err != nil {
			logger.Warnf("Table[%s]: row index not applied at snapshot[%d]: %s", t.identifier, snapshot, err)
		}
	}
	return nil
}

// Close closes the row index. No lock: Pool.Close calls it once, after every Thread has closed, so
// no Writer is running (Write reads the index without the table's lock too).
func (t *icebergTable) Close(context.Context) error {
	if t.index == nil {
		return nil
	}
	err := t.index.Close()
	t.index = nil
	if err != nil {
		return fmt.Errorf("table[%s]: failed to close the row index: %w", t.identifier, err)
	}
	return nil
}

// tableProperties are the settings Go's files take from the table: what Iceberg's own writer would read
// from the table's write properties, with OLake's defaults where the table sets none.
// Java reads them with Iceberg's TableProperties and PropertyUtil (TableDescriptions.writeProperties).
type tableProperties struct {
	dataTargetSize, deleteTargetSize int64                     // write.target-file-size-bytes, write.delete.target-file-size-bytes
	data, deletes                    filewriter.FileProperties // data files; equality and position deletes
	equalitySchema                   *arrow.Schema             // equality-delete files: _olake_id with its field ID, fixed (evolve appends)
	equalityKeyValue                 map[string]string         // iceberg.schema, delete-type, delete-field-ids
	positionKeyValue                 map[string]string         // iceberg.schema of file_path and pos
}

// newTableProperties reads the table's write properties as Iceberg resolves them: a delete file's
// codec, level and row-group size default to the data file's; target sizes default to 512 MB and
// 64 MB; codec, level and page size default to zstd, level 3 and 1 MB pages. Dictionary size maps
// to arrow-go's dictionary page limit. Page row limit is not applied: arrow-go has no row limit
// per page (its batch size only sets how often a page's size is checked, so a large one makes
// pages larger).
func newTableProperties(identifier string, writeProperties *proto.TableWriteProperties, table *arrow.Schema) (tableProperties, error) {
	if writeProperties == nil { // a table that sets none
		writeProperties = &proto.TableWriteProperties{}
	}
	properties := tableProperties{
		dataTargetSize:   writeProperties.GetTargetFileSizeBytes(),       // 0 → filewriter's default
		deleteTargetSize: writeProperties.GetDeleteTargetFileSizeBytes(), // 0 → filewriter's default
		data:             filewriter.IcebergFileProperties(),
	}
	if writeProperties.ParquetCompressionCodec != nil {
		properties.data.Codec, properties.data.Level = codecOf(identifier, writeProperties.GetParquetCompressionCodec()), 0
	}
	if writeProperties.ParquetCompressionLevel != nil {
		properties.data.Level = int(writeProperties.GetParquetCompressionLevel())
	}
	if size := writeProperties.GetParquetRowGroupSizeBytes(); size > 0 {
		properties.data.RowGroupBytes = size
	}
	if size := writeProperties.GetParquetPageSizeBytes(); size > 0 {
		properties.data.PageSize = size
	}
	properties.data.Base = slices.Clone(properties.data.Base)
	if size := writeProperties.GetParquetDictSizeBytes(); size > 0 {
		properties.data.Base = append(properties.data.Base, parquet.WithDictionaryPageSizeLimit(size))
	}

	properties.deletes = properties.data
	properties.deletes.NoDictionary = slices.Clone(properties.data.NoDictionary)
	if writeProperties.DeleteParquetCompressionCodec != nil {
		properties.deletes.Codec, properties.deletes.Level = codecOf(identifier, writeProperties.GetDeleteParquetCompressionCodec()), 0
	}
	if writeProperties.DeleteParquetCompressionLevel != nil {
		properties.deletes.Level = int(writeProperties.GetDeleteParquetCompressionLevel())
	}
	if size := writeProperties.GetDeleteParquetRowGroupSizeBytes(); size > 0 {
		properties.deletes.RowGroupBytes = size
	}

	positionJSON, err := icebergSchemaJSON(positionDeleteSchema, 0, nil)
	if err != nil {
		return tableProperties{}, err
	}
	properties.positionKeyValue = map[string]string{"iceberg.schema": positionJSON}
	if properties.equalitySchema, err = equalityDeleteSchema(table); err != nil {
		return tableProperties{}, err
	}
	schemaID, identifierIDs := schemaVersion(table)
	equalityJSON, err := icebergSchemaJSON(properties.equalitySchema, schemaID, identifierIDs)
	if err != nil {
		return tableProperties{}, err
	}
	id, _ := fieldID(properties.equalitySchema.Field(0))
	properties.equalityKeyValue = map[string]string{
		"iceberg.schema":   equalityJSON,
		"delete-type":      "equality",
		"delete-field-ids": strconv.Itoa(id),
	}
	return properties, nil
}

// codecOf is a Parquet codec by its Iceberg name. arrow-go writes neither LZ4 (Hadoop framing)
// nor LZO; a table that sets one gets zstd, the default codec, with a warning.
func codecOf(identifier, name string) compress.Compression {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "zstd":
		return compress.Codecs.Zstd
	case "snappy":
		return compress.Codecs.Snappy
	case "gzip":
		return compress.Codecs.Gzip
	case "brotli":
		return compress.Codecs.Brotli
	case "lz4_raw":
		return compress.Codecs.Lz4Raw
	case "uncompressed", "none":
		return compress.Codecs.Uncompressed
	}
	logger.Warnf("Table[%s]: parquet compression codec %q can't be written from Go: writing zstd", identifier, name)
	return compress.Codecs.Zstd
}
