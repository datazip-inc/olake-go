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
	"github.com/datazip-inc/olake/utils/logger"
)

// openTablesAtOnce is how many tables NewPool opens at the same time.
const openTablesAtOnce = 8

// Limits are fixed: no CPU or memory budget, as today.
type Limits struct {
	BatchRecords int   // rows per batch: the --destination-buffer-size flag, 10,000 by default
	BatchBytes   int64 // source bytes per batch: constants.MaxDestinationBatchBytes
}

// streamOutput is where one stream's rows go and how they get there. Built once per stream in
// NewPool; read-only after, so Threads share it without a lock.
type streamOutput struct {
	table    destination.Table         // where the rows go; locks itself
	settings destination.TableSettings // the stream's settings for that table
	filter   *rowFilter                // which rows go; nil = all
	metrics  *streamMetrics            // time per stage, all the stream's Threads together
}

// Pool is where one sync's rows go: one output per stream, the limits and the counters. The
// Destination belongs to the caller, who starts it before the Pool and closes it after.
type Pool struct {
	outputs map[string]*streamOutput // stream ID → its output; read-only after NewPool
	limits  Limits
	stats   *Stats
	mem     memory.Allocator // every record and mask the pipeline builds
}

// NewPool turns every stream into its table settings and filter, validates them, checks that dest
// is reachable and opens one table per stream. Every stream's config error fails here, before any
// read.
func NewPool(ctx context.Context, dest destination.Destination, streams []types.StreamInterface,
	batchSize int64) (_ *Pool, err error) {
	pool := &Pool{
		outputs: make(map[string]*streamOutput, len(streams)),
		// a batch of one row at most, as today's flush trigger reads a size below 1
		limits: Limits{BatchRecords: int(max(batchSize, 1)), BatchBytes: constants.MaxDestinationBatchBytes},
		stats:  &Stats{},
		mem:    memory.DefaultAllocator,
	}
	defer func() {
		if err != nil {
			// the tables opened so far
			if closeErr := pool.Close(context.WithoutCancel(ctx)); closeErr != nil {
				logger.Warnf("failed to close the tables after a failed start: %s", closeErr)
			}
		}
	}()

	// 1. One output per stream, its settings validated before the destination is reached.
	for _, stream := range streams {
		if _, exists := pool.outputs[stream.ID()]; exists {
			continue
		}
		output := &streamOutput{metrics: &streamMetrics{stream: stream.ID()}}
		if output.settings, err = tableSettings(stream); err != nil {
			return nil, err
		}
		if err = dest.ValidateTable(output.settings); err != nil {
			return nil, fmt.Errorf("invalid table settings for stream[%s]: %w", stream.ID(), err)
		}
		if output.filter, err = compileFilter(stream, output.settings.Raw); err != nil { // parsed once per stream
			return nil, err
		}
		pool.outputs[stream.ID()] = output
	}

	// 2. Connectivity, before any stream's table is created or read.
	stopCheck := logger.TrackTiming("destination", "check")
	err = dest.Check(ctx)
	stopCheck()
	if err != nil {
		return nil, fmt.Errorf("failed to test destination: %w", err)
	}

	// 3. Open one Table per stream, a few at a time. A goroutine writes only its own output, and
	//    no Thread exists yet, so no lock is needed.
	outputs := slices.Collect(maps.Values(pool.outputs))
	err = utils.Concurrent(ctx, outputs, openTablesAtOnce, func(ctx context.Context, output *streamOutput, _ int) (err error) {
		defer recoverPanic("open table["+output.settings.Ref.Key+"]", &err)
		table, err := dest.OpenTable(ctx, output.settings)
		if err != nil {
			return fmt.Errorf("failed to open table for stream[%s]: %w", output.settings.Ref.Key, err)
		}
		output.table = table
		return nil
	})
	if err != nil {
		return nil, err
	}
	return pool, nil
}

// GetStats returns the sync's counters.
func (p *Pool) GetStats() *Stats { return p.stats }

// AddRecordsToSyncStats adds count to the rows the sync expects to read.
func (p *Pool) AddRecordsToSyncStats(count int64) { p.stats.TotalRecordsToSync.Add(count) }

// logStageMetrics logs one line per table with the per-stage time of its Threads. Close calls it, so
// the totals are logged once per sync with nothing outside the pipeline to remember.
func (p *Pool) logStageMetrics() {
	for _, streamID := range slices.Sorted(maps.Keys(p.outputs)) {
		if metrics := p.outputs[streamID].metrics; metrics.batches.Load() > 0 {
			logger.Infof("destination stages %s", metrics)
		}
	}
}

// Close ends the sync: the stage totals are logged, then every Table closes.
func (p *Pool) Close(ctx context.Context) error {
	p.logStageMetrics()
	var closeErrors []error
	for _, output := range p.outputs {
		if output.table != nil { // nil: NewPool failed before this table opened
			if err := output.table.Close(ctx); err != nil { // row index
				closeErrors = append(closeErrors, fmt.Errorf("failed to close table for stream[%s]: %w", output.settings.Ref.Key, err))
			}
		}
	}
	return errors.Join(closeErrors...)
}

// DropStreams drops the streams' tables and their row indexes. It needs no Pool, which would open,
// and so create, the tables. Sync calls it before NewPool.
func DropStreams(ctx context.Context, dest destination.Destination, streams []types.StreamInterface) error {
	refs := make([]destination.TableRef, len(streams))
	for index, stream := range streams {
		refs[index] = tableRef(stream)
	}
	if err := dest.DropTables(ctx, refs); err != nil {
		return fmt.Errorf("failed to drop streams: %w", err)
	}
	return nil
}
