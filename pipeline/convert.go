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
	"golang.org/x/sync/errgroup"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// Convert runs on the batch's goroutine. Rows become Arrow once, here, for every destination. It is
// an optimistic build: almost every batch fits the table's schema, so convert builds with it
// straight away. Only when a row doesn't fit does it detect over the batch and build again.
//
//	tableSchema = table.Schema()           atomic load, once per batch: the latest committed schema
//	raw mode → raw path, no filter; done
//	split rows into n chunks               n = min(rows/256, GOMAXPROCS), at least 1; contiguous
//	build with tableSchema, in parallel:   append each value straight to its column (no per-row map)
//	                                         a key it lacks, or a value that doesn't fit → stop
//	no chunk stopped (almost every batch) → one record per chunk, same schema pointer; done
//	a chunk stopped                       → drop the records built so far, then:
//	detect, chunks in parallel:            flatten again; note every value tableSchema can't hold; merge
//	evolvedSchema = writer.EvolveSchema(widen(tableSchema, seen))
//	                                       the table evolves and returns its schema, field IDs included
//	build with evolvedSchema, in parallel: every value fits

// toArrow turns one batch of rows into Arrow records: one per chunk, in chunk order, all with one
// schema: the table's, or the evolved one when the batch needs new or wider columns.
func (t *Thread) toArrow(ctx context.Context, rows []types.RawRecord) ([]arrow.RecordBatch, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	tableSchema := t.stream.table.Schema()
	if t.stream.settings.Raw {
		start := time.Now()
		defer t.metrics.since(&t.metrics.build, start)
		return t.convertRaw(tableSchema, rows)
	}
	chunks := split(rows, chunkCount(len(rows))) // contiguous, so chunk order is source order
	cols := newColumns(tableSchema)

	// Almost every batch ends here: built once, with the table's schema.
	start := time.Now()
	records, misfit, err := t.buildChunks(tableSchema, cols, chunks)
	t.metrics.since(&t.metrics.build, start)
	if err != nil || misfit == nil {
		return records, err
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
	evolvedSchema, err := t.writer.EvolveSchema(ctx, widen(tableSchema, seen)) // an error: the table can't take it
	t.metrics.since(&t.metrics.evolve, start)
	t.metrics.evolutions.Add(1)
	if err != nil {
		return nil, fmt.Errorf("failed to evolve schema: %w", err)
	}
	if evolvedSchema == nil {
		return nil, errors.New("failed to evolve schema: the destination returned no schema")
	}
	start = time.Now()
	records, misfit, err = t.buildChunks(evolvedSchema, newColumns(evolvedSchema), chunks)
	t.metrics.since(&t.metrics.build, start)
	if err == nil && misfit != nil {
		// evolvedSchema holds every detected column, same type or wider, unless the engine answered with a
		// schema that ignores the proposal: a retry can't fix it.
		err = fmt.Errorf("batch doesn't fit the evolved schema: column [%s]", *misfit)
	}
	return records, err
}

// chunkRows is the fewest rows worth a chunk of their own: below it, a goroutine costs more than
// it saves.
const chunkRows = 256

// chunkCount is one chunk per chunkRows rows, at most GOMAXPROCS chunks.
// A small batch is one chunk.
// TODO: add a Pool-wide cap on parallel convert workers across writers
func chunkCount(rows int) int {
	return max(1, min(rows/chunkRows, runtime.GOMAXPROCS(0)))
}

// split cuts rows into count contiguous parts, in order; their sizes differ by at most one row.
func split(rows []types.RawRecord, count int) [][]types.RawRecord {
	count = max(1, min(count, len(rows)))
	chunks := make([][]types.RawRecord, count)
	size, extra := len(rows)/count, len(rows)%count
	start := 0
	for chunkIndex := range chunks {
		end := start + size
		if chunkIndex < extra {
			end++
		}
		chunks[chunkIndex] = rows[start:end:end]
		start = end
	}
	return chunks
}

// parallel runs work for every chunk at once, waits for all of them and returns the first error.
func (t *Thread) parallel(count int, work func(chunkIndex int) error) error {
	var group errgroup.Group
	for chunkIndex := range count {
		group.Go(func() (err error) {
			defer recoverPanic("thread["+t.opts.ThreadID+"]", &err)
			return work(chunkIndex)
		})
	}
	return group.Wait()
}

// buildChunks builds one record per chunk, in parallel. A chunk stops at its first row schema can't
// hold, and the others stop at their next row; the first such column in chunk order is returned
// as misfit and every record built is released. misfit is nil when every row fits: a pointer, not a
// name, because a source column can be named "".
func (t *Thread) buildChunks(schema *arrow.Schema, cols *columns, chunks [][]types.RawRecord,
) (_ []arrow.RecordBatch, misfit *string, _ error) {
	records := make([]arrow.RecordBatch, len(chunks))
	misfits := make([]*string, len(chunks))
	var stop atomic.Bool
	err := t.parallel(len(chunks), func(chunkIndex int) (err error) {
		records[chunkIndex], misfits[chunkIndex], err = t.buildChunk(schema, cols, chunks[chunkIndex], &stop)
		return err
	})
	for _, chunkMisfit := range misfits {
		if chunkMisfit != nil {
			misfit = chunkMisfit
			break
		}
	}
	if err != nil || misfit != nil {
		releaseRecords(records)
		return nil, misfit, err
	}
	return records, nil, nil
}

// buildChunk appends each row's values straight to schema's builders, with no per-row map. A row with
// a key schema lacks or a value that doesn't fit its column stops the chunk and sets stop, so the other
// chunks stop too; the builders are dropped, so a half-appended row does no harm.
//
// Builders are per column, so every row appends exactly one value to every column: filledColumns marks the
// columns a row filled, and the rest get a null. A row's OLake columns go first, so they win over a
// source column of the same name.
func (t *Thread) buildChunk(schema *arrow.Schema, cols *columns, rows []types.RawRecord, stop *atomic.Bool,
) (arrow.RecordBatch, *string, error) {
	recordBuilder := array.NewRecordBuilder(t.pool.mem, schema)
	defer recordBuilder.Release()
	recordBuilder.Reserve(len(rows))
	filledColumns := make([]bool, len(cols.fields))           // the columns this row filled
	olakeCol, sourceCol := map[string]int{}, map[string]int{} // key → column, -1 if schema lacks it
	same := func(key string) string { return key }
	// fill appends a row's non-nil values. It returns the name of a column schema lacks or a value can't go
	// in, nil when the whole row fits.
	fill := func(values map[string]any, resolveName func(string) string, columnIndexes map[string]int) (*string, error) {
		for key, value := range values {
			if value == nil {
				continue
			}
			columnIndex, ok := columnIndexes[key]
			if !ok { // first time this chunk sees key: resolve it once
				columnIndex = -1
				if foundIndex, exists := cols.index[resolveName(key)]; exists {
					columnIndex = foundIndex
				}
				columnIndexes[key] = columnIndex
			}
			if columnIndex < 0 {
				missing := resolveName(key)
				return &missing, nil
			}
			// TODO: handle two source columns of a row that resolve to one name. The value kept depends on
			// map order, as in earlier versions, and the batch can fail when their types differ.
			if filledColumns[columnIndex] {
				continue // this row already filled the column
			}
			isMisfit, err := appendValue(recordBuilder.Field(columnIndex), cols, columnIndex, value)
			if err != nil {
				return nil, err
			}
			if isMisfit {
				return &cols.fields[columnIndex].Name, nil
			}
			filledColumns[columnIndex] = true
		}
		return nil, nil //nolint:nilnil // nil is "the whole row fits", not a missing value
	}
	for rowIndex := range rows {
		if stop.Load() {
			return nil, nil, nil // another chunk found a misfit: this batch is built again
		}
		clear(filledColumns)
		misfit, err := fill(rows[rowIndex].OlakeColumns, same, olakeCol)
		if misfit == nil && err == nil {
			misfit, err = fill(rows[rowIndex].Data, t.stream.settings.ResolveColumn, sourceCol)
		}
		if misfit != nil || err != nil {
			if misfit != nil {
				stop.Store(true)
			}
			return nil, misfit, err
		}
		for columnIndex, filled := range filledColumns {
			if !filled {
				recordBuilder.Field(columnIndex).AppendNull()
			}
		}
	}
	return recordBuilder.NewRecordBatch(), nil, nil // its Schema() is schema, the pointer the table published
}

// appendValue appends value to column columnIndex: flattened (nested values as JSON text), checked with fits and
// appended by appendValueToBuilder. isMisfit: the column can't hold value without a schema change; nothing appended.
// An append error is a WriteFailure naming the column; a flatten error is returned as it is.
func appendValue(builder array.Builder, cols *columns, columnIndex int, value any) (isMisfit bool, err error) {
	flattenedValue, err := typeutils.FlattenValue(value)
	if err != nil {
		return false, err
	}
	// A string column holds any string: skip TypeFromValue, whose date parse is ~5% of CPU.
	if _, isString := flattenedValue.(string); !isString || cols.olake[columnIndex] != types.String {
		if !cols.fits(columnIndex, typeutils.TypeFromValue(flattenedValue)) {
			return true, nil
		}
	}
	if err := appendValueToBuilder(builder, flattenedValue); err != nil {
		return false, destination.WriteFailure(fmt.Errorf("column %s: %w", cols.fields[columnIndex].Name, err))
	}
	return false, nil
}

// detectChunks flattens every row again, into one reused map per chunk, and notes the type of
// every value the table's schema can't hold as is. The chunks' findings are merged with the common ancestor.
func (t *Thread) detectChunks(cols *columns, chunks [][]types.RawRecord,
) (map[string]types.DataType, error) {
	seen := make([]map[string]types.DataType, len(chunks))
	err := t.parallel(len(chunks), func(chunkIndex int) error {
		flattener := typeutils.NewFlattener(t.stream.settings.ResolveColumn)
		seen[chunkIndex] = map[string]types.DataType{}
		for rowIndex := range chunks[chunkIndex] {
			row, err := flattener.Flatten(&chunks[chunkIndex][rowIndex])
			if err != nil {
				return err
			}
			detect(cols, row, seen[chunkIndex])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, chunkSeen := range seen[1:] {
		for columnName, dataType := range chunkSeen {
			if seenType, ok := seen[0][columnName]; ok {
				dataType = types.GetCommonAncestorType(seenType, dataType)
			}
			seen[0][columnName] = dataType
		}
	}
	return seen[0], nil
}

// detect records the type of every value that cols can't hold as is: a new column, or a misfit.
func detect(cols *columns, row map[string]any, seen map[string]types.DataType) {
	for columnName, value := range row {
		columnIndex, ok := cols.index[columnName]
		if _, isString := value.(string); ok && isString && cols.olake[columnIndex] == types.String {
			continue // a string column holds any string
		}
		dataType := typeutils.TypeFromValue(value)
		if ok && cols.fits(columnIndex, dataType) {
			continue
		}
		if seenType, exists := seen[columnName]; exists {
			dataType = types.GetCommonAncestorType(seenType, dataType) // int + string → string
		}
		seen[columnName] = dataType
	}
}

// widen proposes tableSchema plus what the batch needs. A column the table has keeps its place and
// field ID and gets the common ancestor of its type and the detected type. A new column is
// appended, nullable, with no field ID. The proposal goes to Writer.EvolveSchema, which returns the table's own
// schema. Convert has no engine rules: whether the table may widen a column is the engine's
// answer, and a refusal there fails the unit.
func widen(tableSchema *arrow.Schema, seen map[string]types.DataType) *arrow.Schema {
	fields := tableSchema.Fields()
	for _, columnName := range slices.Sorted(maps.Keys(seen)) { // sorted: the same proposal on every run
		dataType := seen[columnName]
		if indexes := tableSchema.FieldIndices(columnName); len(indexes) > 0 {
			tableField := &fields[indexes[0]]
			commonType := types.GetCommonAncestorType(destination.OlakeType(tableField.Type), dataType)
			tableField.Type = destination.ArrowType(commonType)
			continue
		}
		fields = append(fields, arrow.Field{Name: columnName, Type: destination.ArrowType(dataType), Nullable: true})
	}
	return arrow.NewSchema(fields, nil)
}

// appendValueToBuilder appends one value to a column builder, converting it as earlier OLake
// versions did so existing tables get the same values. A timestamp is written in the column's own
// unit, and a NaN into a decimal column is null (as typeutils.ReformatValue makes it) instead of
// failing the batch.
func appendValueToBuilder(builder array.Builder, value any) error {
	switch builder := builder.(type) {
	case *array.BooleanBuilder:
		boolVal, err := typeutils.ReformatBool(value)
		if err != nil {
			return err
		}
		builder.Append(boolVal)
	case *array.Int32Builder:
		intVal, err := typeutils.ReformatInt32(value)
		if err != nil {
			return err
		}
		builder.Append(intVal)
	case *array.Int64Builder:
		longVal, err := typeutils.ReformatInt64(value)
		if err != nil {
			return err
		}
		builder.Append(longVal)
	case *array.Float32Builder:
		floatVal, err := typeutils.ReformatFloat32(value)
		if err != nil {
			return err
		}
		builder.Append(floatVal)
	case *array.Float64Builder:
		doubleVal, err := typeutils.ReformatFloat64(value)
		if err != nil {
			return err
		}
		builder.Append(doubleVal)
	case *array.TimestampBuilder:
		timeVal, err := typeutils.ReformatDate(value, true)
		if err != nil {
			return err
		}
		builder.Append(timestampIn(builder.Type().(*arrow.TimestampType).Unit, timeVal))
	case *array.Date32Builder:
		timeVal, err := typeutils.ReformatDate(value, true)
		if err != nil {
			return err
		}
		builder.Append(arrow.Date32(typeutils.NewDate(timeVal).EpochDays()))
	case *array.BinaryBuilder:
		bytesValue, err := typeutils.ReformatBytes(value)
		if err != nil {
			return err
		}
		builder.Append(bytesValue)
	case *array.FixedSizeBinaryBuilder:
		bytesValue, err := typeutils.ReformatBytes(value)
		if err != nil {
			return err
		}
		if width := builder.Type().(*arrow.FixedSizeBinaryType).ByteWidth; len(bytesValue) != width {
			return fmt.Errorf("fixed[%d] holds exactly %d bytes, got %d", width, width, len(bytesValue))
		}
		builder.Append(bytesValue)
	case *array.Decimal128Builder:
		decimalType := builder.Type().(*arrow.Decimal128Type)
		unscaled, err := typeutils.DecimalUnscaled(value, decimalType.Precision, decimalType.Scale)
		if err != nil {
			if isNaNDecimal(value) {
				builder.AppendNull()
				return nil
			}
			return err
		}
		builder.Append(unscaled)
	case *array.StringBuilder:
		// a map is JSON text, as convertRaw writes it
		if mapVal, ok := value.(map[string]any); ok {
			jsonBytes, err := json.Marshal(mapVal)
			if err != nil {
				return fmt.Errorf("failed to marshal map to JSON: %s", err)
			}
			builder.Append(string(jsonBytes))
		} else {
			builder.Append(utils.ConvertToString(value))
		}
	default:
		return fmt.Errorf("unsupported builder type: %T", builder)
	}
	return nil
}

// timestampIn is timestamp in a timestamp column's unit. ArrowType makes every timestamp column µs; a
// column the table already had in another unit keeps it.
func timestampIn(unit arrow.TimeUnit, timestamp time.Time) arrow.Timestamp {
	switch unit {
	case arrow.Second:
		return arrow.Timestamp(timestamp.Unix())
	case arrow.Millisecond:
		return arrow.Timestamp(timestamp.UnixMilli())
	case arrow.Nanosecond:
		return arrow.Timestamp(timestamp.UnixNano())
	}
	return arrow.Timestamp(timestamp.UnixMicro())
}

// isNaNDecimal reports whether a value a decimal column refused is a NaN, which
// typeutils.ReformatValue turns into a null (and warns once a sync).
func isNaNDecimal(value any) bool {
	_, err := typeutils.ReformatValue(types.BigDecimal, value)
	return errors.Is(err, typeutils.ErrNullValue)
}

// releaseRecords releases every non-nil record.
func releaseRecords(records []arrow.RecordBatch) {
	for _, record := range records {
		if record != nil {
			record.Release()
		}
	}
}

// convertRaw builds the fixed raw layout (normalization off): no flatten, no check against the schema, no
// evolve, no filter. tableSchema is the schema built once in tableSettings (rawSchema), with the engine's
// field IDs. One record per chunk, as in convert.
func (t *Thread) convertRaw(tableSchema *arrow.Schema, rows []types.RawRecord) ([]arrow.RecordBatch, error) {
	fields := tableSchema.Fields()
	chunks := split(rows, chunkCount(len(rows)))
	records := make([]arrow.RecordBatch, len(chunks))
	err := t.parallel(len(chunks), func(chunkIndex int) (err error) {
		records[chunkIndex], err = t.buildRawChunk(tableSchema, fields, chunks[chunkIndex])
		return err
	})
	if err != nil {
		releaseRecords(records)
		return nil, err
	}
	return records, nil
}

// buildRawChunk builds one raw record: data, the OLake columns and the partition source columns.
func (t *Thread) buildRawChunk(tableSchema *arrow.Schema, fields []arrow.Field, rows []types.RawRecord,
) (arrow.RecordBatch, error) {
	recordBuilder := array.NewRecordBuilder(t.pool.mem, tableSchema)
	defer recordBuilder.Release()
	recordBuilder.Reserve(len(rows))
	for rowIndex := range rows {
		record := &rows[rowIndex]
		for columnIndex := range fields {
			columnName, builder := fields[columnIndex].Name, recordBuilder.Field(columnIndex)
			var value any
			if columnName == constants.StringifiedData {
				// encoding/json, not a faster encoder: users read data with JSON functions, so the
				// bytes must not change (sorted keys, HTML escaping, nulls kept, RFC 3339 times).
				text, err := json.Marshal(record.Data)
				if err != nil { // NaN or ±Inf fails the batch
					return nil, destination.WriteFailure(fmt.Errorf("failed to marshal raw data: %w", err))
				}
				value = string(text)
			} else {
				var ok bool
				if value, ok = record.OlakeColumns[columnName]; !ok { // _olake_id, _op_type, _olake_timestamp, driver extras
					value = t.rawPartitionValue(record, columnName)
				}
			}
			if value == nil {
				builder.AppendNull()
				continue
			}
			if err := appendValueToBuilder(builder, value); err != nil {
				return nil, destination.WriteFailure(fmt.Errorf("column %s: %w", columnName, err))
			}
		}
	}
	return recordBuilder.NewRecordBatch(), nil
}

// rawPartitionValue reads a partition column's value from the source row: by
// PartitionField.Source, the text as written, else by the resolved name (the two differ only when
// a source row has both keys). A column that is no partition column, or a key the row lacks, is
// null.
func (t *Thread) rawPartitionValue(record *types.RawRecord, columnName string) any {
	for _, partitionField := range t.stream.settings.Partition {
		if partitionField.Column != columnName {
			continue
		}
		if value, ok := record.Data[partitionField.Source]; ok {
			return value
		}
		return record.Data[partitionField.Column]
	}
	return nil
}
