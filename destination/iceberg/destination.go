package iceberg

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/spf13/viper"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/pkg/indexdb"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

// icebergDestination is the Destination: one per process. It owns the Java sidecar.
type icebergDestination struct {
	cfg  *Config         // catalog, storage, credentials
	java *serverInstance // Java sidecar: process and gRPC clients
}

func init() { destination.Registered[types.Iceberg] = newDestination }

// newDestination parses the Iceberg config and starts the Java sidecar.
func newDestination(cfg any) (destination.Destination, error) {
	c := &Config{}
	if err := utils.Unmarshal(cfg, c); err != nil {
		return nil, fmt.Errorf("failed to unmarshal iceberg config: %w", err)
	}
	java, err := startServer(c)
	if err != nil {
		return nil, fmt.Errorf("failed to start iceberg server: %w", err)
	}
	return &icebergDestination{cfg: c, java: java}, nil
}

// database is the table's Iceberg namespace: the stream's override, else the destination's default
// database, else the source namespace.
func (d *icebergDestination) database(ref destination.TableRef) string {
	switch {
	case ref.DestinationDatabase != "":
		return ref.DestinationDatabase
	case d.cfg.IcebergDatabase != "":
		return d.cfg.IcebergDatabase
	}
	return ref.SourceNamespace
}

// ident is the Iceberg identifier "<database>.<table>".
func (d *icebergDestination) ident(ref destination.TableRef) string {
	return d.database(ref) + "." + ref.DestinationTableName
}

// indexDatabase names the row-index directory: the stream's own database, else the source
// namespace, never the destination's default database. This matches the directory earlier versions
// wrote.
func indexDatabase(ref destination.TableRef) string {
	if ref.DestinationDatabase != "" {
		return ref.DestinationDatabase
	}
	return ref.SourceNamespace
}

// icebergPartitionRegex is the partition regex grammar: {column, transform} blocks.
var icebergPartitionRegex = regexp.MustCompile(constants.PartitionRegexIceberg)

// Check validates every table's settings, then creates or loads the test table
// test_olake.test_olake (DESTINATION_DATABASE_PREFIX prefixed when set) to prove the catalog
// accepts the config and can create a table. No row is written or committed. A partition regex
// with no {column, transform} block fails; Java lower-cases a transform, turns an unknown one into
// identity with a warning, and an existing table keeps its spec.
func (d *icebergDestination) Check(ctx context.Context, tables []destination.TableSettings) error {
	for _, t := range tables {
		if err := t.UpdateType.Validate(); err != nil {
			return errs.Precondition(errs.ConfigInvalid, codeUpdateTypeInvalid,
				fmt.Errorf("stream %s: %w", t.Ref.Key, err))
		}
		if t.PartitionRegex != "" && len(icebergPartitionRegex.FindAllStringSubmatch(t.PartitionRegex, -1)) == 0 {
			return errs.Precondition(errs.ConfigInvalid, codePartitionRegexNoMatch,
				fmt.Errorf("no matches found for partition regex: %s", t.PartitionRegex))
		}
	}

	database := "test_olake"
	if prefix := viper.GetString(constants.DestinationDatabasePrefix); prefix != "" {
		database = fmt.Sprintf("%s_%s", utils.Reformat(prefix), database)
	}
	ctx, cancel := context.WithTimeout(ctx, 300*time.Second)
	defer cancel()
	// The raw layout. Never updated, so no delete mode matters: equality
	// constrains the table least (format version 2, no row index).
	table, err := d.OpenTable(ctx, destination.TableSettings{
		Ref: destination.TableRef{Key: database, DestinationDatabase: database, SourceNamespace: database,
			DestinationTableName: database},
		Schema: arrow.NewSchema([]arrow.Field{
			{Name: constants.CdcTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
			{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: constants.StringifiedData, Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil),
		Raw:        true,
		Append:     true,
		UpdateType: types.UpdateTypeEquality,
	})
	if err != nil {
		return fmt.Errorf("failed to create or get table: %w", err)
	}
	logger.Infof("Check: created or loaded table %s.%s", database, database)
	return table.Close(ctx)
}

// OpenTable loads or creates the table (GET_OR_CREATE_TABLE) with the starting schema, the
// partition fields and the identifier field _olake_id, declared in every mode unless the config
// sets no_identifier_fields. It uses a short Java session, closed before OpenTable returns: every
// later Java call runs on the session of the Writer doing the work. Java answers with the schema
// and its field IDs, the partition spec, the write properties and whether the table has
// identifier fields, so the partitioner and the file settings follow the table, not the stream's
// regex. Java sets the format version: a new table is created at the mode's minimum (deletion
// vectors: v3); an existing table under deletion vectors is upgraded to v3; equality or position
// mode on a v3 table fails.
func (d *icebergDestination) OpenTable(ctx context.Context, settings destination.TableSettings,
) (destination.Table, error) {
	request, err := d.createTableRequest(settings)
	if err != nil {
		return nil, err
	}
	t := &icebergTable{dest: d, settings: settings, ident: d.ident(settings.Ref), request: request}
	// ID: the stream ID. Unique per sync, and never a thread ID, which adds a suffix to it. Java
	// keys sessions by ID alone.
	session, meta, err := d.java.OpenSession(ctx, settings.Ref.Key, request, !settings.Append)
	if err != nil {
		return nil, err
	}
	d.java.closeQuietly(ctx, session) // nothing else uses it

	desc := meta.description
	if t.settings.UpdateType == types.UpdateTypeEquality && !t.settings.Append && !desc.GetHasIdentifierFields() {
		// Equality deletes need the table's identifier fields; without them the stream is written
		// in append mode.
		logger.Infof("Table[%s]: no identifier fields, upsert is not possible: falling back to append", t.ident)
		t.settings.Append = true
	}
	schema, err := publishedSchema(meta.schema) // Iceberg → Arrow; "PARQUET:field_id" metadata
	if err != nil {
		return nil, errs.Precondition(errs.SchemaUnsupported, codeTableSchemaInvalid, fmt.Errorf("table[%s]: %w", t.ident, err))
	}
	// Write reads every row's key (_olake_id) and operation (_op_type): find their columns once.
	t.idCol = stringColumn(schema, constants.OlakeID)
	t.opCol = stringColumn(schema, constants.OpType)
	if t.idCol < 0 || t.opCol < 0 {
		return nil, errs.Precondition(errs.SchemaUnsupported, codeTableSchemaInvalid,
			fmt.Errorf("table[%s] needs string columns %s and %s", t.ident, constants.OlakeID, constants.OpType))
	}
	t.schema.Store(schema)
	if t.part, err = newPartitioner(desc.GetPartitionFields(), schema); err != nil { // the table's spec
		return nil, fmt.Errorf("table[%s]: %w", t.ident, err)
	}
	if t.props, err = newTableProps(t.ident, desc.GetWriteProperties(), schema); err != nil {
		return nil, fmt.Errorf("table[%s]: %w", t.ident, err)
	}
	// Position and deletion-vector modes only; append mode has no row index.
	if !t.settings.Append && t.settings.UpdateType.NeedsTableIndex(types.Iceberg) {
		// <base>/<override or namespace>/<key>-<sha256(key)[:6]>, the layout earlier versions
		// wrote, so an upgrade reuses the index instead of rebuilding it from a full table scan.
		if t.index, err = indexdb.OpenKey(indexDatabase(settings.Ref), settings.Ref.Key); err != nil {
			return nil, fmt.Errorf("failed to open the row index of stream %s: %w", settings.Ref.Key, err)
		}
	}
	return t, nil
}

// stringColumn returns the position of the string column name in s, or -1 when there is none.
func stringColumn(s *arrow.Schema, name string) int {
	idx := s.FieldIndices(name)
	if len(idx) == 0 || s.Field(idx[0]).Type.ID() != arrow.STRING {
		return -1
	}
	return idx[0]
}

// createTableRequest builds the table part of GET_OR_CREATE_TABLE from the table's settings. It
// sends nothing.
func (d *icebergDestination) createTableRequest(settings destination.TableSettings) (tableRequest, error) {
	schema := make([]*proto.IcebergPayload_SchemaField, 0, settings.Schema.NumFields())
	for _, f := range settings.Schema.Fields() {
		iceType, err := icebergTypeOf(f.Type)
		if err != nil {
			return tableRequest{}, fmt.Errorf("stream %s, column %q: %w", settings.Ref.Key, f.Name, err)
		}
		schema = append(schema, &proto.IcebergPayload_SchemaField{Key: f.Name, IceType: iceType})
	}
	return tableRequest{
		namespace:         d.database(settings.Ref),
		name:              settings.Ref.DestinationTableName,
		schema:            schema,
		partition:         partitionRequest(settings.Partition),
		deleteMode:        protoDeleteMode(settings.UpdateType),
		declareIdentifier: !d.cfg.NoIdentifierFields,
	}, nil
}

// partitionRequest is the partition fields of a new table: one per {column, transform} block,
// in order. A block without a transform is skipped, as the partition regex skips it.
func partitionRequest(fields []destination.PartitionField) []*proto.IcebergPayload_PartitionField {
	out := make([]*proto.IcebergPayload_PartitionField, 0, len(fields))
	for _, f := range fields {
		if len(f.Args) == 0 {
			continue
		}
		out = append(out, &proto.IcebergPayload_PartitionField{Field: f.Column, Transform: strings.Join(f.Args, ", ")})
	}
	return out
}

// DropTables drops each row index (always; a missing index is a no-op), then each table
// with one Java DROP_TABLE. It never opens a table.
func (d *icebergDestination) DropTables(ctx context.Context, refs []destination.TableRef) error {
	if len(refs) == 0 {
		logger.Info("No streams selected for clearing Iceberg destination, skipping operation")
		return nil
	}
	logger.Infof("Starting Clear Iceberg destination for %d selected tables", len(refs))
	for _, ref := range refs {
		if err := indexdb.DropKey(indexDatabase(ref), ref.Key); err != nil {
			return err
		}
	}
	for _, ref := range refs {
		ident := d.ident(ref)
		logger.Infof("Dropping Iceberg table: %s", ident)
		if err := d.java.DropTable(ctx, ident); err != nil {
			return err
		}
	}
	logger.Info("Successfully cleared Iceberg destination for selected streams")
	return nil
}

// Close stops the Java sidecar. Called after every Table is closed.
func (d *icebergDestination) Close(ctx context.Context) error {
	if d.java == nil {
		return errors.New("iceberg destination is not started")
	}
	d.java.Shutdown(ctx)
	return nil
}
