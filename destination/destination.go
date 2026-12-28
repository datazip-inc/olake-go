// Package destination is the contract between the pipeline and an engine (Iceberg, Parquet).
// Engines never read types.StreamInterface; the pipeline hands them TableSettings.
package destination

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// codeDestinationTypeInvalid names a destination type the config asked for and no engine serves.
const codeDestinationTypeInvalid = "destination.type_invalid"

// NewFunc parses the engine's config and starts its process resources (Iceberg: the Java sidecar).
type NewFunc func(config any) (Destination, error)

// Registered maps destination type to engine. Engines add themselves in init(); read-only after.
var Registered = map[types.DestinationType]NewFunc{}

// New starts the destination the config names. The caller closes it.
func New(config *types.WriterConfig) (Destination, error) {
	newDestination, ok := Registered[config.Type]
	if !ok {
		return nil, errs.Precondition(errs.ConfigInvalid, codeDestinationTypeInvalid,
			fmt.Errorf("invalid destination type [%s]", config.Type))
	}
	dest, err := newDestination(config.WriterConfig) // the engine parses its own config
	if err != nil {
		return nil, fmt.Errorf("failed to initialize destination: %w", err)
	}
	return dest, nil
}

// Destination is one per process, owns connections, and is safe for concurrent use.
type Destination interface {
	// ValidateTable refuses settings this engine can't write. It does no I/O, so every table is
	// validated before the destination is reached.
	ValidateTable(settings TableSettings) error
	// Check proves the destination is reachable and writable.
	Check(ctx context.Context) error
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
	// Write owns record and writes it as is; it may roll files.
	Write(ctx context.Context, record arrow.RecordBatch) error
	// Commit closes files with no lock held, then commits files and state together under the
	// Table's lock. Called once.
	Commit(ctx context.Context, state *types.MetadataState) error
	// Abort deletes local files only. Idempotent, safe after a failed Commit.
	Abort(ctx context.Context) error

	// EvolveSchema adds or widens columns for convert and returns the new table schema with field
	// IDs. Returns an error if the table can't take the change.
	EvolveSchema(ctx context.Context, proposed *arrow.Schema) (*arrow.Schema, error)
	// RecoverUnavailableValues fills the values the source could not send (Postgres unchanged TOAST)
	// with each row's previous value, before convert. It fills records in order, up to maxBytes, and
	// returns how many are ready: at least 1. A Writer that can't read earlier rows embeds
	// NoUnavailableValues.
	RecoverUnavailableValues(ctx context.Context, records []types.RawRecord, maxBytes int64) (int, error)
}

// NoUnavailableValues is RecoverUnavailableValues for a Writer that can't read earlier rows: it fills
// nothing, and every record is ready as it is.
type NoUnavailableValues struct{}

// RecoverUnavailableValues implements Writer.
func (NoUnavailableValues) RecoverUnavailableValues(_ context.Context, records []types.RawRecord, _ int64) (int, error) {
	return len(records), nil
}

// WriterOptions describe one unit of work.
type WriterOptions struct {
	// ID is the thread ID: chunk bounds for backfill (stable across retries), cursor max values
	// for incremental, a new ULID per attempt for CDC.
	ID string
	// Backfill marks an insert-only unit: no deletes, many may run at once on one table.
	Backfill bool
}
