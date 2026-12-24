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
//	build with T, chunks in parallel:      append each value straight to its column (no per-row map)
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
	cols := newColumns(T)

	// Almost every batch ends here: built once, with T.
	start := time.Now()
	recs, misfit, err := t.buildChunks(T, cols, chunks)
	t.metrics.since(&t.metrics.build, start)
	if err != nil || misfit == nil {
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
	S, err := t.writer.EvolveSchema(ctx, widen(T, seen)) // an error: the table can't take it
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
	if err == nil && misfit != nil {
		// S holds every detected column, same type or wider, unless the engine answered with a
		// schema that ignores the proposal: a retry can't fix it.
		err = fmt.Errorf("batch doesn't fit the evolved schema: column [%s]", *misfit)
	}
	return recs, err
}

// chunkRows is the fewest rows worth a chunk of their own: below it, a goroutine costs more than
// it saves.
const chunkRows = 256

// chunkCount is one chunk per chunkRows rows, at most GOMAXPROCS chunks.
// A small batch is one chunk and starts no goroutine.
// TODO: add a Pool-wide cap on parallel convert workers across writers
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
// as misfit and every record built is released. misfit is nil when every row fits: a pointer, not a
// name, because a source column can be named "".
func (t *Thread) buildChunks(S *arrow.Schema, cols *columns, chunks [][]types.RawRecord,
) (_ []arrow.RecordBatch, misfit *string, _ error) {
	recs := make([]arrow.RecordBatch, len(chunks))
	misfits := make([]*string, len(chunks))
	var stop atomic.Bool
	err := t.parallel(len(chunks), func(c int) (err error) {
		recs[c], misfits[c], err = t.buildChunk(S, cols, chunks[c], &stop)
		return err
	})
	for _, m := range misfits {
		if m != nil {
			misfit = m
			break
		}
	}
	if err != nil || misfit != nil {
		releaseRecords(recs)
		return nil, misfit, err
	}
	return recs, nil, nil
}

// buildChunk appends each row's values straight to S's builders, with no per-row map. A row with
// a key S lacks or a value that doesn't fit its column stops the chunk and sets stop, so the other
// chunks stop too; the builders are dropped, so a half-appended row does no harm.
//
// Builders are per column, so every row appends exactly one value to every column: set marks the
// columns a row filled, and the rest get a null. A row's OLake columns go first, so they win over a
// source column of the same name.
func (t *Thread) buildChunk(S *arrow.Schema, cols *columns, rows []types.RawRecord, stop *atomic.Bool,
) (arrow.RecordBatch, *string, error) {
	rb := array.NewRecordBuilder(t.pool.mem, S)
	defer rb.Release()
	rb.Reserve(len(rows))
	set := make([]bool, len(cols.fields))                     // the columns this row filled
	olakeCol, sourceCol := map[string]int{}, map[string]int{} // key → column, -1 if S lacks it
	same := func(k string) string { return k }
	// fill appends a row's non-nil values. It returns the name of a column S lacks or a value can't go
	// in, nil when the whole row fits.
	fill := func(values map[string]any, name func(string) string, colOf map[string]int) (*string, error) {
		for k, v := range values {
			if v == nil {
				continue
			}
			i, ok := colOf[k]
			if !ok { // first time this chunk sees k: resolve it once
				i = -1
				if j, has := cols.index[name(k)]; has {
					i = j
				}
				colOf[k] = i
			}
			if i < 0 {
				missing := name(k)
				return &missing, nil
			}
			if set[i] {
				continue // this row already filled the column
			}
			bad, err := appendValue(rb.Field(i), cols, i, v)
			if err != nil {
				return nil, err
			}
			if bad {
				return &cols.fields[i].Name, nil
			}
			set[i] = true
		}
		return nil, nil //nolint:nilnil // nil is "the whole row fits", not a missing value
	}
	for r := range rows {
		if stop.Load() {
			return nil, nil, nil // another chunk found a misfit: this batch is built again
		}
		clear(set)
		misfit, err := fill(rows[r].OlakeColumns, same, olakeCol)
		if misfit == nil && err == nil {
			misfit, err = fill(rows[r].Data, t.stream.settings.ResolveColumn, sourceCol)
		}
		if misfit != nil || err != nil {
			if misfit != nil {
				stop.Store(true)
			}
			return nil, misfit, err
		}
		for i, filled := range set {
			if !filled {
				rb.Field(i).AppendNull()
			}
		}
	}
	return rb.NewRecordBatch(), nil, nil // its Schema() is S; with T, the pointer the table published
}

// appendValue appends v to column i: flattened (nested values as JSON text), checked with fits and
// appended by appendValueToBuilder. bad: the column can't hold v without a schema change; nothing appended.
// An append error is a WriteFailure naming the column; a flatten error is returned as it is.
func appendValue(b array.Builder, cols *columns, i int, v any) (bad bool, err error) {
	fv, err := typeutils.FlattenValue(v)
	if err != nil {
		return false, err
	}
	// A string column holds any string: skip TypeFromValue, whose date parse is ~5% of CPU.
	if _, isString := fv.(string); !isString || cols.olake[i] != types.String {
		if !cols.fits(i, typeutils.TypeFromValue(fv)) {
			return true, nil
		}
	}
	if err := appendValueToBuilder(b, fv); err != nil {
		return false, destination.WriteFailure(fmt.Errorf("column %s: %w", cols.fields[i].Name, err))
	}
	return false, nil
}

// detectChunks flattens every row again, into one reused map per chunk, and notes the type of
// every value T can't hold as is. The chunks' findings are merged with the common ancestor.
func (t *Thread) detectChunks(cols *columns, chunks [][]types.RawRecord,
) (map[string]types.DataType, error) {
	seen := make([]map[string]types.DataType, len(chunks))
	err := t.parallel(len(chunks), func(c int) error {
		fl, row := typeutils.NewFlattener(t.stream.settings.ResolveColumn), make(map[string]any, len(cols.fields))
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
// answer, and a refusal there fails the unit.
func widen(T *arrow.Schema, seen map[string]types.DataType) *arrow.Schema {
	fields := T.Fields()
	for _, name := range slices.Sorted(maps.Keys(seen)) { // sorted: the same proposal on every run
		typ := seen[name]
		if idx := T.FieldIndices(name); len(idx) > 0 {
			f := &fields[idx[0]]
			f.Type = destination.ArrowType(types.GetCommonAncestorType(destination.OlakeType(f.Type), typ))
			continue
		}
		fields = append(fields, arrow.Field{Name: name, Type: destination.ArrowType(typ), Nullable: true})
	}
	return arrow.NewSchema(fields, nil)
}

// appendValueToBuilder appends one value to a column builder, converting it as earlier OLake
// versions did so existing tables get the same values. A timestamp is written in the column's own
// unit, and a NaN into a decimal column is null (as typeutils.ReformatValue makes it) instead of
// failing the batch.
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
	case *array.Date32Builder:
		timeVal, err := typeutils.ReformatDate(val, true)
		if err != nil {
			return err
		}
		builder.Append(arrow.Date32(typeutils.NewDate(timeVal).EpochDays()))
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
		// a map is JSON text, as convertRaw writes it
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

// timestampIn is t in a timestamp column's unit. ArrowType makes every timestamp column µs; a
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
				if err != nil { // NaN or ±Inf fails the batch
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
// PartitionField.Source, the text as written, else by the resolved name (the two differ only when
// a source row has both keys). A column that is no partition column, or a key the row lacks, is
// null.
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
