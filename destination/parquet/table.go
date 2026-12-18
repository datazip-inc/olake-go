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
	dest     *parquetDestination
	settings destination.TableSettings
	basePath string           // <override or namespace>/<table>
	paths    *pathPartitioner // the path template, parsed once from settings.PartitionRegex
	raw      *rawLayout       // normalization off: the file keeps data and the OLake columns; else nil
	props    filewriter.Props

	mu     sync.Mutex                   // serializes NewWriter, evolveSchema and the commit step
	schema atomic.Pointer[arrow.Schema] // in memory, seeded from settings.Schema; a new pointer per evolve
}

func (t *parquetTable) store() objectStore { return t.dest.store }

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
	w := &parquetWriter{table: t, opts: opts}
	w.committed = opts.Backfill && state != nil && slices.Contains(state.FullRefreshCommittedIDs, opts.ID)
	w.data = filewriter.New(filewriter.Spec{
		Kind:       filewriter.Data,
		Props:      t.props,
		TargetSize: t.dest.maxFileBytes,
		NewOutput:  w.createPartitionFile,
	})
	return w, state, nil
}

// evolveSchema is the local merge behind Writer.EvolveSchema, under the lock. A column the table
// has takes the wider type (widerType); a new column is added, nullable. No I/O, no field IDs. A
// changed schema is published as a new pointer; an unchanged one is returned as it is. The
// proposal may come from a schema older than the table's (another Writer evolved in between): the
// table's columns all stay.
func (t *parquetTable) evolveSchema(proposed []arrow.Field) (*arrow.Schema, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	cur := t.schema.Load()
	if t.settings.Raw {
		// The raw layout is fixed; convert's raw path never evolves.
		return nil, fmt.Errorf("table %s has normalization off: its columns don't change", t.basePath)
	}
	fields := cur.Fields()
	index := make(map[string]int, len(fields))
	for i, f := range fields {
		index[f.Name] = i
	}
	var added, widened []string
	for _, p := range proposed {
		i, ok := index[p.Name]
		if !ok {
			if !storable(p.Type) {
				return nil, fmt.Errorf("column %s of type %s can't be written to Parquet", p.Name, p.Type)
			}
			index[p.Name] = len(fields)
			fields = append(fields, arrow.Field{Name: p.Name, Type: p.Type, Nullable: true})
			added = append(added, p.Name)
			continue
		}
		wider, err := widerType(fields[i].Type, p.Type)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", p.Name, err)
		}
		if !arrow.TypeEqual(wider, fields[i].Type) {
			fields[i].Type = wider
			widened = append(widened, p.Name)
		}
	}
	if len(added) == 0 && len(widened) == 0 {
		return cur, nil
	}
	next := sortedSchema(fields)
	t.schema.Store(next)
	logger.Infof("table[%s]: schema evolved: new columns %v, wider columns %v", t.basePath, added, widened)
	return next, nil
}

// commit runs the two-phase commit under the Table's lock. Nothing uploads to staging outside this
// lock, so recoverStaging may delete every unfinished folder it finds.
func (t *parquetTable) commit(ctx context.Context, w *parquetWriter, files []filewriter.FileInfo,
	state *types.MetadataState) error {
	// finish.json's content first: a CDC or incremental unit with no state can't commit.
	finish, err := newFinishRecord(w.opts.Backfill, w.opts.ID, state)
	if err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	// Resolve staging left by an earlier serialized writer before reusing the shared prefix.
	if err := t.recoverStaging(ctx, w.opts.Backfill); err != nil {
		return err
	}
	prefix := t.stagingPrefix(w.opts.Backfill, w.opts.ID)
	if err := t.upload(ctx, w.opts.ID, prefix, files); err != nil { // in parallel, with retries
		return err
	}
	if err := t.writeFinish(ctx, w.opts, finish.data); err != nil {
		return err // landed or not, the next recoverStaging decides
	}
	// finish.json is the commit point: an error below leaves a folder that the next
	// recoverStaging finishes, in this unit's retry or in the next sync.
	return t.finalize(ctx, prefix, finish)
}

// Close releases table resources: the Parquet table holds none.
func (t *parquetTable) Close(context.Context) error { return nil }
