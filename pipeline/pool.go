// Package pipeline turns a source's rows into Arrow records and hands them to a destination
// engine (package destination): one Pool per sync, one Thread per unit of work. It is generic: it knows
// streams, rows and Arrow, and nothing about Iceberg or Parquet. It is the only layer of the
// destination path that reads types.StreamInterface.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

// codeDestinationTypeInvalid names a destination type the config asked for and no engine serves.
const codeDestinationTypeInvalid = "destination.type_invalid"

// openTablesAtOnce is how many tables NewPool opens at the same time.
const openTablesAtOnce = 8

// Limits are fixed: no CPU or memory budget, as today.
type Limits struct {
	BatchRecords int   // rows per batch: the --destination-buffer-size flag, 10,000 by default
	BatchBytes   int64 // constants.MaxDestinationBatchBytes: 256 MB of source bytes
}

// streamOutput is where one stream's rows go and how they get there. Built once per stream in
// NewPool; read-only after, so Threads share it without a lock.
type streamOutput struct {
	table    destination.Table         // where the rows go; locks itself
	settings destination.TableSettings // the stream's settings for that table
	resolve  func(string) string       // source column → destination column (s.ResolveColumnName)
	filter   *rowFilter                // which rows go; nil = all
	metrics  *threadMetrics            // the stream's Threads' metrics, merged as each closes
}

// Pool is one sync's destination: the engine, one output per stream, the limits and the counters.
type Pool struct {
	dest    destination.Destination
	outputs map[string]*streamOutput // stream ID → its output; read-only after NewPool
	limits  Limits
	stats   *Stats
	mem     memory.Allocator // every record and mask the pipeline builds
}

// NewPool starts the engine, turns every stream into its table settings and filter, checks them
// with the engine and opens one table per stream. Every config error fails here, before any read.
func NewPool(ctx context.Context, cfg *types.WriterConfig, streams []types.StreamInterface,
	batchSize int64) (_ *Pool, err error) {
	newDest, ok := destination.Registered[cfg.Type]
	if !ok {
		return nil, errs.Precondition(errs.ConfigInvalid, codeDestinationTypeInvalid,
			fmt.Errorf("invalid destination type [%s]", cfg.Type))
	}
	dest, err := newDest(cfg.WriterConfig) // the engine parses its own config
	if err != nil {
		return nil, fmt.Errorf("failed to initialize destination: %w", err)
	}
	p := &Pool{
		dest: dest, outputs: make(map[string]*streamOutput, len(streams)),
		// a batch of one row at most, as today's flush trigger reads a size below 1
		limits: Limits{BatchRecords: int(max(batchSize, 1)), BatchBytes: constants.MaxDestinationBatchBytes},
		stats:  &Stats{},
		mem:    memory.DefaultAllocator,
	}
	defer func() {
		if err != nil {
			// tables opened so far, then the destination
			if closeErr := p.Close(context.WithoutCancel(ctx)); closeErr != nil {
				logger.Warnf("failed to close the destination after a failed start: %s", closeErr)
			}
		}
	}()

	// 1. One output per stream.
	settings := make([]destination.TableSettings, 0, len(streams))
	for _, s := range streams {
		if _, dup := p.outputs[s.ID()]; dup {
			continue
		}
		out := &streamOutput{resolve: s.ResolveColumnName, metrics: newThreadMetrics(s.ID())}
		if out.settings, err = tableSettings(s); err != nil {
			return nil, err
		}
		if out.filter, err = compileFilter(s, out.settings.Raw); err != nil { // parsed once per stream
			return nil, err
		}
		p.outputs[s.ID()] = out
		settings = append(settings, out.settings)
	}

	// 2. Connectivity and every table's settings, before anything is created or read.
	stopCheck := logger.TrackTiming("destination", "check")
	err = dest.Check(ctx, settings)
	stopCheck()
	if err != nil {
		return nil, fmt.Errorf("failed to test destination: %w", err)
	}

	// 3. Open one Table per stream, a few at a time. A goroutine writes only its own output, and
	//    no Thread exists yet, so no lock is needed. An open is retried as a unit of work is, so a
	//    short outage of the catalog does not end the sync.
	outs := slices.Collect(maps.Values(p.outputs))
	err = utils.Concurrent(ctx, outs, openTablesAtOnce, func(ctx context.Context, out *streamOutput, _ int) error {
		return utils.RetryOnBackoff(ctx, constants.DefaultRetryCount, constants.RetryWait, func(ctx context.Context) error {
			return recoverPanic("open table["+out.settings.Ref.Key+"]", func() error {
				t, err := dest.OpenTable(ctx, out.settings)
				if err != nil {
					err = fmt.Errorf("failed to open table for stream[%s]: %w", out.settings.Ref.Key, err)
					if errs.From(err).Category == errs.SchemaUnsupported { // the same on every attempt
						err = fmt.Errorf("%w: %w", constants.ErrNonRetryable, err)
					}
					return err
				}
				out.table = t
				return nil
			})
		})
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// GetStats returns the sync's counters.
func (p *Pool) GetStats() *Stats { return p.stats }

// AddRecordsToSyncStats adds n to the rows the sync expects to read.
func (p *Pool) AddRecordsToSyncStats(n int64) { p.stats.TotalRecordsToSync.Add(n) }

// logStageMetrics logs one line per table with the per-stage time of its closed Threads (plan
// §6.11). Close calls it, so the totals are logged once per sync with nothing outside the
// pipeline to remember.
func (p *Pool) logStageMetrics() {
	for _, id := range slices.Sorted(maps.Keys(p.outputs)) {
		if m := p.outputs[id].metrics; m.batches.Load() > 0 {
			logger.Infof("destination stages %s", m)
		}
	}
}

// Close ends the sync: the stage totals are logged, then every Table and the Destination close.
func (p *Pool) Close(ctx context.Context) error {
	p.logStageMetrics()
	var all []error
	for _, out := range p.outputs {
		if out.table != nil { // nil: NewPool failed before this table opened
			if err := out.table.Close(ctx); err != nil { // row index
				all = append(all, fmt.Errorf("failed to close table for stream[%s]: %w", out.settings.Ref.Key, err))
			}
		}
	}
	if err := p.dest.Close(ctx); err != nil { // Java sidecar, clients: after every table
		all = append(all, fmt.Errorf("failed to close destination: %w", err))
	}
	return errors.Join(all...)
}

// DropStreams is clear-destination: tables and their row indexes. It needs only a Destination: no
// Pool, no tables. Sync calls it before NewPool, which opens every table.
func DropStreams(ctx context.Context, cfg *types.WriterConfig, streams []types.StreamInterface) error {
	if len(streams) == 0 {
		return nil
	}
	newDest, ok := destination.Registered[cfg.Type]
	if !ok {
		return errs.Precondition(errs.ConfigInvalid, codeDestinationTypeInvalid,
			fmt.Errorf("invalid destination type [%s]", cfg.Type))
	}
	dest, err := newDest(cfg.WriterConfig)
	if err != nil {
		return fmt.Errorf("failed to initialize destination: %w", err)
	}
	defer func() {
		// as today, shutting the engine down never fails the drop
		if err := dest.Close(context.WithoutCancel(ctx)); err != nil {
			logger.Warnf("failed to close the destination after dropping streams: %s", err)
		}
	}()
	refs := make([]destination.TableRef, len(streams))
	for i, s := range streams {
		refs[i] = tableRef(s)
	}
	if err := dest.DropTables(ctx, refs); err != nil {
		return fmt.Errorf("failed to drop streams: %w", err)
	}
	return nil
}
