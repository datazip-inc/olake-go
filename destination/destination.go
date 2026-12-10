// Package destination is the contract between the pipeline and an engine (Iceberg, Parquet).
// Engines never read types.StreamInterface; the pipeline hands them TableSettings.
package destination

import (
	"context"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/types"
)

// NewFunc parses the engine's config and starts its process resources (Iceberg: the Java sidecar).
type NewFunc func(cfg any) (Destination, error)

// Registered maps destination type to engine. Engines add themselves in init(); read-only after.
var Registered = map[types.DestinationType]NewFunc{}

// Destination is one per process, owns connections, and is safe for concurrent use.
type Destination interface {
	// Check verifies connectivity and each table's settings. tables is empty for the check command.
	Check(ctx context.Context, tables []TableSettings) error
	// OpenTable creates the table if missing and loads its schema. Once per stream per sync.
	OpenTable(ctx context.Context, settings TableSettings) (Table, error)
	// DropTables removes tables and their row indexes without opening them (opening creates).
	DropTables(ctx context.Context, refs []TableRef) error
	// Close releases process resources, after every Table is closed.
	Close(ctx context.Context) error
}

// Table is one per stream per sync, safe for concurrent use. NewWriter, Close, commit and schema
// changes run one at a time under the Table's own mutex; Schema never blocks.
type Table interface {
	// Schema is the latest committed schema with field IDs (atomic load, no catalog call).
	// Convert builds every batch with it; evolving publishes a new pointer.
	Schema() *arrow.Schema
	// NewWriter starts one unit of work and returns the committed state, read fresh (olake_2pc).
	NewWriter(ctx context.Context, opts WriterOptions) (Writer, *types.MetadataState, error)
	// Close releases table resources (row index), after all its Writers ended.
	Close(ctx context.Context) error
}

// Writer is one per unit of work, used by one goroutine at a time, so it has no lock.
type Writer interface {
	// Write owns rec and writes it as is; it may roll files.
	Write(ctx context.Context, rec arrow.RecordBatch) error
	// Commit closes files with no lock held, then commits files and state together under the
	// Table's lock. Called once.
	Commit(ctx context.Context, state *types.MetadataState) error
	// Abort deletes local files only. Idempotent, safe after a failed Commit.
	Abort(ctx context.Context) error

	// EvolveSchema adds or widens columns for convert and returns the new table schema with field
	// IDs. Returns SchemaConflict if the table can't take the change.
	EvolveSchema(ctx context.Context, proposed *arrow.Schema) (*arrow.Schema, error)
}

// ValueResolver is optional on a Writer: fills Postgres unchanged-TOAST values in order, up to
// maxBytes, and returns how many it filled (at least 1).
type ValueResolver interface {
	RecoverUnavailableValues(ctx context.Context, records []types.RawRecord, maxBytes int64) (int, error)
}

// WriterOptions describe one unit of work.
type WriterOptions struct {
	// ID is the thread ID: chunk bounds for backfill (stable across retries), cursor max values
	// for incremental, a new ULID per attempt for CDC.
	ID string
	// Backfill marks an insert-only unit: no deletes, many may run at once on one table.
	Backfill bool
}
