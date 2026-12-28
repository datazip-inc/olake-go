package parquet

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// parquetTable is the Table: one per stream. Recovery and the state read run in NewWriter, the
// two-phase commit in the commit step; both run under mu.
type parquetTable struct {
	destination *parquetDestination
	settings    destination.TableSettings
	basePath    string           // <override or namespace>/<table>
	paths       *pathPartitioner // the path template, parsed once from settings.PartitionRegex
	raw         *rawLayout       // normalization off: the file keeps data and the OLake columns; else nil
	properties  filewriter.FileProperties

	mu     sync.Mutex                   // serializes NewWriter, evolveSchema and the commit step
	schema atomic.Pointer[arrow.Schema] // in memory, seeded from settings.Schema; a new pointer per evolve
}

func (t *parquetTable) store() objectStore { return t.destination.store }

// Schema is the latest schema: an atomic load. A published schema never changes.
func (t *parquetTable) Schema() *arrow.Schema { return t.schema.Load() }

// NewWriter starts one unit. With a store, under the lock, it recovers staging, then reads
// <basePath>/metadata.json and returns it as the state. A backfill ID that state already holds
// marks the Writer committed. Local mode keeps no state.
func (t *parquetTable) NewWriter(ctx context.Context, opts destination.WriterOptions,
) (destination.Writer, *types.MetadataState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	var state *types.MetadataState
	if t.store() != nil {
		var err error
		if state, err = t.load2PCState(ctx, opts.Backfill); err != nil {
			return nil, nil, err
		}
	}
	writer := &parquetWriter{table: t, opts: opts}
	writer.committed = opts.Backfill && state != nil && slices.Contains(state.FullRefreshCommittedIDs, opts.ID)
	spec := filewriter.Spec{
		Kind:        filewriter.Data,
		Properties:  t.properties,
		TargetSize:  t.destination.maxFileBytes,
		NewOutput:   writer.createPartitionFile,
		Partitioner: t.paths,
	}
	if t.raw != nil {
		// Raw mode: the partition columns are in the record for the path only. The file keeps data +
		// the OLake columns, with one schema pointer for every file, so files don't roll on every write.
		spec.Project = t.raw.project
	}
	writer.dataFiles = filewriter.New(spec)
	return writer, state, nil
}

// evolveSchema is the local merge behind Writer.EvolveSchema, under the lock. A column the table
// has takes the wider type (widerType); a new column is added, nullable. No I/O, no field IDs. A
// changed schema is published as a new pointer; an unchanged one is returned as it is. The
// proposal may come from a schema older than the table's (another Writer evolved in between): the
// table's columns all stay.
func (t *parquetTable) evolveSchema(proposed []arrow.Field) (*arrow.Schema, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	current := t.schema.Load()
	if t.settings.Raw {
		// The raw layout is fixed; convert's raw path never evolves.
		return nil, fmt.Errorf("table %s has normalization off: its columns don't change", t.basePath)
	}
	fields := current.Fields()
	index := make(map[string]int, len(fields))
	for fieldIndex, field := range fields {
		index[field.Name] = fieldIndex
	}
	var added, widened []string
	for _, proposedField := range proposed {
		fieldIndex, ok := index[proposedField.Name]
		if !ok {
			if !storable(proposedField.Type) {
				return nil, fmt.Errorf("column %s of type %s can't be written to Parquet", proposedField.Name, proposedField.Type)
			}
			index[proposedField.Name] = len(fields)
			fields = append(fields, arrow.Field{Name: proposedField.Name, Type: proposedField.Type, Nullable: true})
			added = append(added, proposedField.Name)
			continue
		}
		wider, err := widerType(fields[fieldIndex].Type, proposedField.Type)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", proposedField.Name, err)
		}
		if !arrow.TypeEqual(wider, fields[fieldIndex].Type) {
			fields[fieldIndex].Type = wider
			widened = append(widened, proposedField.Name)
		}
	}
	if len(added) == 0 && len(widened) == 0 {
		return current, nil
	}
	next := sortedSchema(fields)
	t.schema.Store(next)
	logger.Infof("table[%s]: schema evolved: new columns %v, wider columns %v", t.basePath, added, widened)
	return next, nil
}

// commit runs the two-phase commit under the Table's lock. Nothing uploads to staging outside this
// lock, so recoverStaging may delete every unfinished folder it finds.
func (t *parquetTable) commit(ctx context.Context, writer *parquetWriter, files []filewriter.FileInfo,
	state *types.MetadataState) error {
	// finish.json's content first: a CDC or incremental unit with no state can't commit.
	finish, err := newFinishRecord(writer.opts.Backfill, writer.opts.ID, state)
	if err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	// Resolve staging left by an earlier serialized writer before reusing the shared prefix.
	if err := t.recoverStaging(ctx, writer.opts.Backfill); err != nil {
		return err
	}
	prefix := t.stagingPrefix(writer.opts.Backfill, writer.opts.ID)
	if err := t.upload(ctx, writer.opts.ID, prefix, files); err != nil { // in parallel, with retries
		return err
	}
	if err := t.writeFinish(ctx, writer.opts, finish.data); err != nil {
		return err // landed or not, the next recoverStaging decides
	}
	// finish.json is the commit point: an error below leaves a folder that the next
	// recoverStaging finishes, in this unit's retry or in the next sync.
	return t.finalize(ctx, prefix, finish)
}

// Close releases table resources: the Parquet table holds none.
func (t *parquetTable) Close(context.Context) error { return nil }
