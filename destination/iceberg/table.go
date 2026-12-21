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
	dest     *icebergDestination
	settings destination.TableSettings
	ident    string            // "<database>.<table>"
	request  tableRequest      // GET_OR_CREATE_TABLE's table part, for every Writer's session
	part     *partitioner      // from the table's partition spec
	props    tableProps        // the table's write properties, read in OpenTable
	index    types.StreamIndex // pebble row index; nil in equality and append mode
	idCol    int               // position of _olake_id: the same in every schema version (evolve appends)
	opCol    int               // position of _op_type

	mu     sync.Mutex                   // NewWriter, evolveSchema, the commit step
	schema atomic.Pointer[arrow.Schema] // Arrow + field IDs; a new pointer on every evolve
}

func (t *icebergTable) Schema() *arrow.Schema { return t.schema.Load() }

// evolveSchema is where OLake changes a table's schema. Called by Writer.EvolveSchema, from
// convert, on that Writer's Java session. A change made outside OLake is read by the next
// NewWriter.
func (t *icebergTable) evolveSchema(ctx context.Context, session javaSession, proposed []arrow.Field,
) (*arrow.Schema, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.schema.Load()
	need, err := changes(cur, proposed) // recheck under the lock
	if err != nil {
		return nil, err
	}
	if len(need) == 0 {
		return cur, nil // another Writer evolved first: no Java call
	}
	// One EVOLVE_SCHEMA on the calling Writer's session. Java retries up to 5 times: refresh →
	// unionByNameWith → sameSchema (skipped if someone already applied it) → commit. Other
	// Writers' sessions keep an older table until Java refreshes it before their commit; their Go
	// side builds with the new schema from here on.
	resp, err := t.dest.java.EvolveSchema(ctx, session, need)
	if err != nil {
		return nil, err
	}
	next, err := publishedSchema(resp)
	if err != nil {
		return nil, fmt.Errorf("table[%s]: %w", t.ident, err)
	}
	t.schema.Store(next) // published: every later convert builds with it
	logger.Infof("Table[%s]: schema evolved to version %d: %d new or wider column(s)",
		t.ident, resp.GetSchemaId(), len(need))
	return next, nil
}

// NewWriter starts one unit. Under the lock: open the unit's Java session, read the table's schema
// and olake_2pc fresh, catch up the row index.
func (t *icebergTable) NewWriter(ctx context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	if opts.ID == "" {
		return nil, nil, fmt.Errorf("table[%s]: a Writer needs an ID", t.ident)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	upsert := !t.settings.Append && !opts.Backfill
	session, meta, err := t.dest.java.OpenSession(ctx, opts.ID, t.request, upsert)
	if err != nil {
		return nil, nil, err
	}
	// The schema as the catalog has it now: columns added outside OLake since the last read are
	// built with their own types and field IDs from this unit on.
	if cur, _ := schemaVersion(t.schema.Load()); cur != meta.schema.GetSchemaId() {
		next, err := publishedSchema(meta.schema)
		if err != nil {
			t.dest.java.closeQuietly(ctx, session)
			return nil, nil, fmt.Errorf("table[%s]: %w", t.ident, err)
		}
		t.schema.Store(next)
		logger.Infof("Table[%s]: schema changed since it was read: now version %d", t.ident, meta.schema.GetSchemaId())
	}
	if err := t.catchUpIndex(ctx, session, meta.snapshotID, meta.hasEqualityDeletes); err != nil {
		t.dest.java.closeQuietly(ctx, session)
		return nil, nil, err
	}

	state := meta.state
	w := &icebergWriter{
		table:   t,
		opts:    opts,
		session: session,
		index:   types.NewStreamIndexThread(t.index), // nil in equality and append mode
		planner: &deletePlanner{
			mode:              t.settings.UpdateType,
			upsert:            upsert,
			unmatchedAsInsert: t.settings.UnmatchedUpdateAsInsert,
			// Insert dedup window: unset → open. A backfill commit sets it true; the CDC run's
			// final state sets it false.
			dedup: state.DedupInserts == nil || *state.DedupInserts,
		},
		// A retried backfill chunk that already committed has its ID in olake_2pc. The driver
		// skips the read and closes the Thread; Commit then finds nothing to do.
		committed: opts.Backfill && slices.Contains(state.FullRefreshCommittedIDs, opts.ID),
	}
	w.data = filewriter.New(t.spec(filewriter.Data, session))
	if upsert {
		switch t.settings.UpdateType {
		case types.UpdateTypeEquality:
			w.eqSchema = t.props.eqSchema
			w.eq = filewriter.New(t.spec(filewriter.EqualityDelete, session))
			w.pos = filewriter.New(t.spec(filewriter.PositionDelete, session)) // copies this Writer wrote
			w.seen = map[string]rowRef{}
		case types.UpdateTypePosition:
			w.pos = filewriter.New(t.spec(filewriter.PositionDelete, session))
		case types.UpdateTypeDeletionVector:
			w.dvs = newDVPositions(t.dest.java, session) // streamed to Java every 100,000
		}
	}
	if w.index != nil {
		// Postgres unchanged TOAST. The data FileWriter's Flush makes an open file readable.
		w.resolver = newUnavailableValuesResolver(opts.ID, columnNamesOf(t.settings), w.data.Flush, w.index,
			t.dest.java.clients)
	}
	return w, state, nil
}

// spec is one file kind's settings for a Writer: the table's write properties, the file's
// key-value metadata, and the session that names and stores its files. Called under mu.
func (t *icebergTable) spec(kind filewriter.Kind, session javaSession) filewriter.Spec {
	spec := filewriter.Spec{Kind: kind, NewOutput: newOutput(t.dest.java, session)}
	switch kind {
	case filewriter.Data:
		spec.Props, spec.TargetSize = t.props.data, t.props.dataTarget
		spec.Props.KeyValueFor = dataKeyValue
	case filewriter.EqualityDelete:
		spec.Props, spec.TargetSize = t.props.deletes, t.props.deleteTarget
		spec.Props.KeyValue = t.props.equalityKeyValue
	case filewriter.PositionDelete:
		spec.Props, spec.TargetSize = t.props.deletes, t.props.deleteTarget
		spec.Props.KeyValue = t.props.positionKeyValue
		spec.PositionSchema = positionDeleteSchema
	}
	return spec
}

// commit is the commit step of Writer.Commit: files and olake_2pc state in one snapshot, then the
// row index.
func (t *icebergTable) commit(ctx context.Context, w *icebergWriter, files []filewriter.FileInfo,
	state *types.MetadataState) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var base *int64
	if t.index != nil {
		// The index checkpoint is the commit base. Only in index modes: Java then validates the
		// commit against it (validateFromSnapshot, validateDeletedFiles,
		// validateNoConflictingDeleteFiles, validateDataFilesExist). In equality mode the Writers
		// of one Kafka sync commit equality deletes side by side, which those checks would refuse.
		snap, err := t.index.LastCommittedSnapshot()
		if err != nil {
			return fmt.Errorf("table[%s]: failed to read the row index checkpoint: %w", t.ident, err)
		}
		base = &snap
	}
	snapshot, err := t.dest.java.RegisterAndCommit(ctx, w.session, commitRequest{
		files: files, state: state, base: base,
	})
	if err != nil {
		return fmt.Errorf("table[%s]: %w", t.ident, err) // a lost answer too: the retry's NewWriter reads olake_2pc
	}
	if t.index != nil && w.index != nil && snapshot != 0 {
		// The data is committed from here on, so an index error must not fail the unit: Close
		// would roll back the counters and the driver would retry a unit that is done. The
		// checkpoint did not move, so the next catchUpIndex scans the gap.
		if err := t.index.Commit(w.index, &snapshot); err != nil {
			logger.Warnf("Table[%s]: row index not applied at snapshot[%d]: %s", t.ident, snapshot, err)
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
		return fmt.Errorf("table[%s]: failed to close the row index: %w", t.ident, err)
	}
	return nil
}

// tableProps are the settings Go's files take from the table: what Iceberg's own writer would read
// from the table's write properties, with OLake's defaults where the table sets none.
// Java reads them with Iceberg's TableProperties and PropertyUtil (TableDescriptions.writeProperties).
type tableProps struct {
	dataTarget, deleteTarget int64             // write.target-file-size-bytes, write.delete.target-file-size-bytes
	data, deletes            filewriter.Props  // data files; equality and position deletes
	eqSchema                 *arrow.Schema     // equality-delete files: _olake_id with its field ID, fixed (evolve appends)
	equalityKeyValue         map[string]string // iceberg.schema, delete-type, delete-field-ids
	positionKeyValue         map[string]string // iceberg.schema of file_path and pos
}

// newTableProps reads the table's write properties as Iceberg resolves them: a delete file's
// codec, level and row-group size default to the data file's; target sizes default to 512 MB and
// 64 MB; codec, level and page size default to zstd, level 3 and 1 MB pages. Dictionary size maps
// to arrow-go's dictionary page limit. Page row limit is not applied: arrow-go has no row limit
// per page (its batch size only sets how often a page's size is checked, so a large one makes
// pages larger).
func newTableProps(ident string, wp *proto.TableWriteProperties, table *arrow.Schema) (tableProps, error) {
	if wp == nil { // a table that sets none
		wp = &proto.TableWriteProperties{}
	}
	p := tableProps{
		dataTarget:   wp.GetTargetFileSizeBytes(),       // 0 → filewriter's default
		deleteTarget: wp.GetDeleteTargetFileSizeBytes(), // 0 → filewriter's default
		data:         filewriter.IcebergProps(),
	}
	if wp.ParquetCompressionCodec != nil {
		p.data.Codec, p.data.Level = codecOf(ident, wp.GetParquetCompressionCodec()), 0
	}
	if wp.ParquetCompressionLevel != nil {
		p.data.Level = int(wp.GetParquetCompressionLevel())
	}
	if v := wp.GetParquetRowGroupSizeBytes(); v > 0 {
		p.data.RowGroupBytes = v
	}
	if v := wp.GetParquetPageSizeBytes(); v > 0 {
		p.data.PageSize = v
	}
	p.data.Base = slices.Clone(p.data.Base)
	if v := wp.GetParquetDictSizeBytes(); v > 0 {
		p.data.Base = append(p.data.Base, parquet.WithDictionaryPageSizeLimit(v))
	}

	p.deletes = p.data
	p.deletes.NoDictionary = slices.Clone(p.data.NoDictionary)
	if wp.DeleteParquetCompressionCodec != nil {
		p.deletes.Codec, p.deletes.Level = codecOf(ident, wp.GetDeleteParquetCompressionCodec()), 0
	}
	if wp.DeleteParquetCompressionLevel != nil {
		p.deletes.Level = int(wp.GetDeleteParquetCompressionLevel())
	}
	if v := wp.GetDeleteParquetRowGroupSizeBytes(); v > 0 {
		p.deletes.RowGroupBytes = v
	}

	posJSON, err := icebergSchemaJSON(positionDeleteSchema, 0, nil)
	if err != nil {
		return tableProps{}, err
	}
	p.positionKeyValue = map[string]string{"iceberg.schema": posJSON}
	if p.eqSchema, err = equalityDeleteSchema(table); err != nil {
		return tableProps{}, err
	}
	schemaID, identifierIDs := schemaVersion(table)
	eqJSON, err := icebergSchemaJSON(p.eqSchema, schemaID, identifierIDs)
	if err != nil {
		return tableProps{}, err
	}
	id, _ := fieldID(p.eqSchema.Field(0))
	p.equalityKeyValue = map[string]string{
		"iceberg.schema":   eqJSON,
		"delete-type":      "equality",
		"delete-field-ids": strconv.Itoa(id),
	}
	return p, nil
}

// codecOf is a Parquet codec by its Iceberg name. arrow-go writes neither LZ4 (Hadoop framing)
// nor LZO; a table that sets one gets zstd, the default codec, with a warning.
func codecOf(ident, name string) compress.Compression {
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
	logger.Warnf("Table[%s]: parquet compression codec %q can't be written from Go: writing zstd", ident, name)
	return compress.Codecs.Zstd
}
