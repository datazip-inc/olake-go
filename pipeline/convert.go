package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// Convert runs on the writer goroutine. Rows become Arrow once, here, for every destination. It is
// an optimistic build: almost every batch fits the table's schema, so convert builds with it
// straight away. Only when a row doesn't fit does it detect over the batch and build again.
//
//	T = table.Schema()                     atomic load, once per batch: the latest committed schema
//	raw mode → raw path, no filter; done
//	split rows into n chunks               n = min(rows/256, GOMAXPROCS), at least 1; contiguous
//	build with T, chunks in parallel:      flatten each row into one reused map → append each value
//	                                         a key T lacks, or a value that doesn't fit → stop
//	no chunk stopped (almost every batch) → one record per chunk, schema T (same pointer); done
//	a chunk stopped                       → drop the records built so far, then:
//	detect, chunks in parallel:            flatten again; note every value T can't hold; merge
//	S = writer.EvolveSchema(widen(T, seen))  the table evolves and returns its schema, field IDs included
//	build with S, chunks in parallel:      every value fits

// toArrow turns one batch of rows into Arrow records: one per chunk, in chunk order, all with one
// schema: T, or S when the batch needs new or wider columns.
func (t *Thread) toArrow(ctx context.Context, rows []types.RawRecord) ([]arrow.RecordBatch, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	T := t.stream.table.Schema()
	if t.stream.settings.Raw {
		start := time.Now()
		defer t.metrics.since(&t.metrics.build, start)
		return t.convertRaw(T, rows)
	}
	chunks := split(rows, chunkCount(len(rows))) // contiguous, so chunk order is source order
	cols := newColumns(T)                        // once per batch: a few fields, no cache

	// Almost every batch ends here: built once, with T.
	start := time.Now()
	recs, misfit, err := t.buildChunks(T, cols, chunks)
	t.metrics.since(&t.metrics.build, start)
	if err != nil || misfit == "" {
		return recs, err
	}

	// A row needs a new or wider column: detect over the whole batch, have the table evolve, and
	// build again with the table's own schema (field IDs included): Write then writes as it is.
	start = time.Now()
	seen, err := t.detectChunks(cols, chunks)
	t.metrics.since(&t.metrics.detect, start)
	if err != nil {
		return nil, err
	}
	logger.Infof("Thread[%s]: evolving schema of stream[%s]: %d new or wider column(s)",
		t.opts.ThreadID, t.stream.settings.Ref.Key, len(seen))
	start = time.Now()
	S, err := t.writer.EvolveSchema(ctx, widen(T, seen)) // SchemaConflict: the table can't
	t.metrics.since(&t.metrics.evolve, start)
	t.metrics.evolutions.Add(1)
	if err != nil {
		return nil, fmt.Errorf("failed to evolve schema: %w", err)
	}
	if S == nil {
		return nil, errors.New("failed to evolve schema: the destination returned no schema")
	}
	start = time.Now()
	recs, misfit, err = t.buildChunks(S, newColumns(S), chunks)
	t.metrics.since(&t.metrics.build, start)
	if err == nil && misfit != "" {
		// S holds every detected column, same type or wider, unless the engine answered with a
		// schema that ignores the proposal: a retry can't fix it.
		err = fmt.Errorf("batch doesn't fit the evolved schema: column [%s]", misfit)
	}
	return recs, err
}

// chunkRows is the fewest rows worth a chunk of their own: below it, a goroutine costs more than
// it saves.
const chunkRows = 256

// chunkCount is a fixed rule, no budget: one chunk per chunkRows rows, at most GOMAXPROCS chunks.
// A small batch is one chunk and starts no goroutine.
func chunkCount(rows int) int {
	return max(1, min(rows/chunkRows, runtime.GOMAXPROCS(0)))
}

// split cuts rows into n contiguous parts, in order; their sizes differ by at most one row.
func split(rows []types.RawRecord, n int) [][]types.RawRecord {
	n = max(1, min(n, len(rows)))
	chunks := make([][]types.RawRecord, n)
	size, extra := len(rows)/n, len(rows)%n
	start := 0
	for c := range chunks {
		end := start + size
		if c < extra {
			end++
		}
		chunks[c] = rows[start:end:end]
		start = end
	}
	return chunks
}

// parallel runs fn for every chunk at once (utils.ConcurrentN) and returns the first error in chunk
// order. Every call runs under recoverPanic, so a panic in a chunk fails the unit, not the process.
func (t *Thread) parallel(n int, fn func(c int) error) error {
	return utils.ConcurrentN(n, func(c int) error {
		return t.recoverPanic(func() error { return fn(c) })
	})
}

// buildChunks builds one record per chunk, in parallel. A chunk stops at its first row S can't
// hold, and the others stop at their next row; the first such column in chunk order is returned
// as misfit and every record built is released.
func (t *Thread) buildChunks(S *arrow.Schema, cols *columns, chunks [][]types.RawRecord,
) (_ []arrow.RecordBatch, misfit string, _ error) {
	recs := make([]arrow.RecordBatch, len(chunks))
	misfits := make([]string, len(chunks))
	var stop atomic.Bool
	err := t.parallel(len(chunks), func(c int) (err error) {
		recs[c], misfits[c], err = t.buildChunk(S, cols, chunks[c], &stop)
		return err
	})
	for _, m := range misfits {
		if m != "" {
			misfit = m
			break
		}
	}
	if err != nil || misfit != "" {
		releaseRecords(recs)
		return nil, misfit, err
	}
	return recs, "", nil
}

// buildChunk flattens each row into one reused map and appends it to S's builders. A row with a
// key S lacks or a value that doesn't fit its column stops the chunk and sets stop, so the other
// chunks stop too; the builders are dropped, so a half-appended row does no harm.
func (t *Thread) buildChunk(S *arrow.Schema, cols *columns, rows []types.RawRecord, stop *atomic.Bool,
) (arrow.RecordBatch, string, error) {
	rb := array.NewRecordBuilder(t.pool.mem, S)
	defer rb.Release()
	rb.Reserve(len(rows))
	fl := typeutils.NewFlattener(t.stream.resolve)
	row := make(map[string]any, len(cols.fields)) // one map, reused for every row of the chunk
	for i := range rows {
		if stop.Load() {
			return nil, "", nil // another chunk found a misfit: this batch is built again
		}
		if err := fl.Flatten(&rows[i], row); err != nil { // clears row first
			return nil, "", err
		}
		if misfit, err := appendRow(rb, cols, row); err != nil || misfit != "" {
			if misfit != "" {
				stop.Store(true)
			}
			return nil, misfit, err
		}
	}
	return rb.NewRecordBatch(), "", nil // its Schema() is S; with T, the pointer the table published
}

// appendRow appends one flattened row to the builders. misfit names a column the row needs
// changed: a key the schema lacks, or a value that doesn't fit its column. Table schemas have
// unique column names.
func appendRow(rb *array.RecordBuilder, cols *columns, row map[string]any) (misfit string, err error) {
	matched := 0
	for i := range cols.fields { // hoisted: schema.Fields() copies the slice on every call
		f := &cols.fields[i]
		v, ok := row[f.Name]
		if !ok {
			rb.Field(i).AppendNull()
			continue
		}
		matched++
		// flatten drops nils, so a key that is present has a value.
		// A string column holds any string: skip TypeFromValue, whose date parse is ~5% of CPU.
		if _, isString := v.(string); !isString || cols.olake[i] != types.String {
			if !cols.fits(i, typeutils.TypeFromValue(v)) {
				return f.Name, nil
			}
		}
		if err := appendValueToBuilder(rb.Field(i), v); err != nil {
			return "", destination.WriteFailure(fmt.Errorf("column %s: %w", f.Name, err))
		}
	}
	if matched < len(row) { // fewer matches than keys: a column the schema lacks
		return missingColumn(cols, row), nil
	}
	return "", nil
}

// missingColumn is the first key of row, in sorted order, that the schema lacks.
func missingColumn(cols *columns, row map[string]any) string {
	missing := ""
	for name := range row {
		if _, ok := cols.index[name]; !ok && (missing == "" || name < missing) {
			missing = name
		}
	}
	return missing
}

// detectChunks flattens every row again, into one reused map per chunk, and notes the type of
// every value T can't hold as is. The chunks' findings are merged with the common ancestor.
func (t *Thread) detectChunks(cols *columns, chunks [][]types.RawRecord,
) (map[string]types.DataType, error) {
	seen := make([]map[string]types.DataType, len(chunks))
	err := t.parallel(len(chunks), func(c int) error {
		fl, row := typeutils.NewFlattener(t.stream.resolve), make(map[string]any, len(cols.fields))
		seen[c] = map[string]types.DataType{}
		for i := range chunks[c] {
			if err := fl.Flatten(&chunks[c][i], row); err != nil {
				return err
			}
			detect(cols, row, seen[c])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, s := range seen[1:] {
		for name, typ := range s {
			if old, ok := seen[0][name]; ok {
				typ = types.GetCommonAncestorType(old, typ)
			}
			seen[0][name] = typ
		}
	}
	return seen[0], nil
}

// detect records the type of every value that T can't hold as is: a new column, or a misfit.
func detect(cols *columns, row map[string]any, seen map[string]types.DataType) {
	for name, v := range row {
		i, ok := cols.index[name]
		if _, isString := v.(string); ok && isString && cols.olake[i] == types.String {
			continue // a string column holds any string
		}
		typ := typeutils.TypeFromValue(v)
		if ok && cols.fits(i, typ) {
			continue
		}
		if old, had := seen[name]; had {
			typ = types.GetCommonAncestorType(old, typ) // int + string → string
		}
		seen[name] = typ
	}
}

// widen proposes T plus what the batch needs. A column T has keeps T's place and field ID and gets
// the common ancestor of T's type and the detected type. A column T lacks is appended, nullable,
// with no field ID. The proposal goes to Writer.EvolveSchema, which returns the table's own
// schema. Convert has no engine rules: whether the table may widen a column is the engine's
// answer, and a refusal there is the SchemaConflict that fails the unit, as today.
func widen(T *arrow.Schema, seen map[string]types.DataType) *arrow.Schema {
	fields := T.Fields()
	for _, name := range slices.Sorted(maps.Keys(seen)) { // sorted: the same proposal on every run
		typ := seen[name]
		if idx := T.FieldIndices(name); len(idx) > 0 {
			f := &fields[idx[0]]
			f.Type = arrowType(types.GetCommonAncestorType(olakeType(f.Type), typ))
			continue
		}
		fields = append(fields, arrow.Field{Name: name, Type: arrowType(typ), Nullable: true})
	}
	return arrow.NewSchema(fields, nil)
}

// appendValueToBuilder appends one value to a column builder with today's conversions
// (destination/iceberg/arrow-writer/utils.go appendValueToBuilder, copied). Two changes: a
// timestamp is written in the column's own unit, and a NaN into a decimal column is null, as the
// Parquet destination writes it today (typeutils.ReformatValue) instead of failing the batch as
// the Iceberg writers do.
func appendValueToBuilder(builder array.Builder, val any) error {
	switch builder := builder.(type) {
	case *array.BooleanBuilder:
		boolVal, err := typeutils.ReformatBool(val)
		if err != nil {
			return err
		}
		builder.Append(boolVal)
	case *array.Int32Builder:
		intVal, err := typeutils.ReformatInt32(val)
		if err != nil {
			return err
		}
		builder.Append(intVal)
	case *array.Int64Builder:
		longVal, err := typeutils.ReformatInt64(val)
		if err != nil {
			return err
		}
		builder.Append(longVal)
	case *array.Float32Builder:
		floatVal, err := typeutils.ReformatFloat32(val)
		if err != nil {
			return err
		}
		builder.Append(floatVal)
	case *array.Float64Builder:
		doubleVal, err := typeutils.ReformatFloat64(val)
		if err != nil {
			return err
		}
		builder.Append(doubleVal)
	case *array.TimestampBuilder:
		timeVal, err := typeutils.ReformatDate(val, true)
		if err != nil {
			return err
		}
		builder.Append(timestampIn(builder.Type().(*arrow.TimestampType).Unit, timeVal))
	case *array.BinaryBuilder:
		b, err := typeutils.ReformatBytes(val)
		if err != nil {
			return err
		}
		builder.Append(b)
	case *array.FixedSizeBinaryBuilder:
		b, err := typeutils.ReformatBytes(val)
		if err != nil {
			return err
		}
		if width := builder.Type().(*arrow.FixedSizeBinaryType).ByteWidth; len(b) != width {
			return fmt.Errorf("fixed[%d] holds exactly %d bytes, got %d", width, width, len(b))
		}
		builder.Append(b)
	case *array.Decimal128Builder:
		decimalType := builder.Type().(*arrow.Decimal128Type)
		unscaled, err := typeutils.DecimalUnscaled(val, decimalType.Precision, decimalType.Scale)
		if err != nil {
			if isNaNDecimal(val) {
				builder.AppendNull()
				return nil
			}
			return err
		}
		builder.Append(unscaled)
	case *array.StringBuilder:
		// a map is JSON text, as today's raw path writes it
		if mapVal, ok := val.(map[string]any); ok {
			jsonBytes, err := json.Marshal(mapVal)
			if err != nil {
				return fmt.Errorf("failed to marshal map to JSON: %s", err)
			}
			builder.Append(string(jsonBytes))
		} else {
			builder.Append(utils.ConvertToString(val))
		}
	default:
		return fmt.Errorf("unsupported builder type: %T", builder)
	}
	return nil
}

// timestampIn is t in a timestamp column's unit. arrowType makes every timestamp column µs; a
// column the table already had in another unit keeps it.
func timestampIn(unit arrow.TimeUnit, t time.Time) arrow.Timestamp {
	switch unit {
	case arrow.Second:
		return arrow.Timestamp(t.Unix())
	case arrow.Millisecond:
		return arrow.Timestamp(t.UnixMilli())
	case arrow.Nanosecond:
		return arrow.Timestamp(t.UnixNano())
	}
	return arrow.Timestamp(t.UnixMicro())
}

// isNaNDecimal reports whether a value a decimal column refused is a NaN, which
// typeutils.ReformatValue turns into a null (and warns once a sync).
func isNaNDecimal(val any) bool {
	_, err := typeutils.ReformatValue(types.BigDecimal, val)
	return errors.Is(err, typeutils.ErrNullValue)
}

// releaseRecords releases every non-nil record.
func releaseRecords(recs []arrow.RecordBatch) {
	for _, rec := range recs {
		if rec != nil {
			rec.Release()
		}
	}
}

// convertRaw builds the fixed raw layout (normalization off): no flatten, no check against T, no
// evolve, no filter. T is the schema built once in tableSettings (rawSchema), with the engine's
// field IDs. One record per chunk, as in convert.
func (t *Thread) convertRaw(T *arrow.Schema, rows []types.RawRecord) ([]arrow.RecordBatch, error) {
	fields := T.Fields()
	chunks := split(rows, chunkCount(len(rows)))
	recs := make([]arrow.RecordBatch, len(chunks))
	err := t.parallel(len(chunks), func(c int) (err error) {
		recs[c], err = t.buildRawChunk(T, fields, chunks[c])
		return err
	})
	if err != nil {
		releaseRecords(recs)
		return nil, err
	}
	return recs, nil
}

// buildRawChunk builds one raw record: data, the OLake columns and the partition source columns.
func (t *Thread) buildRawChunk(T *arrow.Schema, fields []arrow.Field, rows []types.RawRecord,
) (arrow.RecordBatch, error) {
	rb := array.NewRecordBuilder(t.pool.mem, T)
	defer rb.Release()
	rb.Reserve(len(rows))
	for i := range rows {
		r := &rows[i]
		for j := range fields {
			name, b := fields[j].Name, rb.Field(j)
			var v any
			if name == constants.StringifiedData {
				// encoding/json, not a faster encoder: users read data with JSON functions, so the
				// bytes must not change (sorted keys, HTML escaping, nulls kept, RFC 3339 times).
				text, err := json.Marshal(r.Data)
				if err != nil { // NaN or ±Inf: fails the batch, as today
					return nil, destination.WriteFailure(fmt.Errorf("failed to marshal raw data: %w", err))
				}
				v = string(text)
			} else {
				var ok bool
				if v, ok = r.OlakeColumns[name]; !ok { // _olake_id, _op_type, _olake_timestamp, driver extras
					v = t.rawPartitionValue(r, name)
				}
			}
			if v == nil {
				b.AppendNull()
				continue
			}
			if err := appendValueToBuilder(b, v); err != nil {
				return nil, destination.WriteFailure(fmt.Errorf("column %s: %w", name, err))
			}
		}
	}
	return rb.NewRecordBatch(), nil
}

// rawPartitionValue reads a partition column's value from the source row: by
// PartitionField.Source, the text as written (Iceberg today), else by the resolved name (Parquet
// today tries that first; they differ only when a source row has both keys). A column that is no
// partition column, or a key the row lacks, is null.
func (t *Thread) rawPartitionValue(r *types.RawRecord, column string) any {
	for _, p := range t.stream.settings.Partition {
		if p.Column != column {
			continue
		}
		if v, ok := r.Data[p.Source]; ok {
			return v
		}
		return r.Data[p.Column]
	}
	return nil
}
