package iceberg

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/twmb/murmur3"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// The Iceberg partition transforms, as the spec defines them, run over whole Arrow columns. day
// and hour are floor divisions of Unix time (1969-12-31T12:00 is day −1, not 0), and a zero
// time.Time gets the partition of the value the column stores (0001-01-01), not null.
//
// Bytes partition the way Iceberg reads them: a bucket hashes the stored bytes, a truncate keeps
// their first width bytes, and the path carries the base64 Iceberg prints for a binary value.

// nullPath is the path text of a null partition value.
const nullPath = "null"

// transformKind is one Iceberg partition transform.
type transformKind int

const (
	transformIdentity transformKind = iota
	transformYear
	transformMonth
	transformDay
	transformHour
	transformBucket
	transformTruncate
	transformVoid
)

// transformPattern is a transform name with an optional [N] argument.
var transformPattern = regexp.MustCompile(`^([a-zA-Z]+)(?:\[(\d+)\])?$`)

// transformNames are the transforms by the name the spec writes.
var transformNames = map[string]transformKind{
	"identity": transformIdentity, "year": transformYear, "month": transformMonth,
	"day": transformDay, "hour": transformHour, "bucket": transformBucket,
	"truncate": transformTruncate, "void": transformVoid,
}

// parseTransform reads a transform as the spec writes it: "identity", "day", "bucket[16]",
// "truncate[10]", "void". Bucket and truncate need a positive argument; the others take none.
func parseTransform(transform string) (transformKind, int, error) {
	match := transformPattern.FindStringSubmatch(strings.ToLower(strings.TrimSpace(transform)))
	if match == nil {
		return 0, 0, fmt.Errorf("invalid partition transform %q", transform)
	}
	kind, ok := transformNames[match[1]]
	if !ok {
		return 0, 0, fmt.Errorf("unknown partition transform %q", transform)
	}
	takesArg := kind == transformBucket || kind == transformTruncate
	switch {
	case takesArg && match[2] == "":
		return 0, 0, fmt.Errorf("partition transform %q needs an argument", transform)
	case !takesArg && match[2] != "":
		return 0, 0, fmt.Errorf("partition transform %q takes no argument", transform)
	case !takesArg:
		return kind, 0, nil
	}
	argument, err := strconv.ParseInt(match[2], 10, 32)
	if err != nil || argument <= 0 {
		return 0, 0, fmt.Errorf("partition transform %q needs a positive argument below 2^31", transform)
	}
	return kind, int(argument), nil
}

// partitionField is one field of the table's partition spec, resolved against its schema.
type partitionField struct {
	columnIndex int           // position of the source column in the record; −1: a void field whose column is gone
	column      string        // source column name: the path segment's name
	kind        transformKind // the transform
	argument    int           // bucket count or truncate width
}

// partitioner is built once in OpenTable from the table's partition spec (not the stream's regex).
type partitioner struct {
	fields []partitionField // in spec order
}

// newPartitioner resolves the table's partition spec, as Java describes it (TableDescription's
// partition_fields, in spec order), against the table's schema. No fields: an unpartitioned
// table. A source column is found by field ID; its position is the same in every later schema,
// since evolve only appends and widens. Each transform must apply to its source type as the
// Iceberg spec says, and identity on a uuid column is refused: the commit carries no uuid
// partition value. A void field may outlive its column (a v1 table drops a partition field that
// way); its value is always null, so it needs none.
func newPartitioner(spec []*proto.PartitionSpecField, schema *arrow.Schema) (*partitioner, error) {
	result := &partitioner{}
	indexByID := make(map[int]int, schema.NumFields())
	for columnIndex, field := range schema.Fields() {
		if id, ok := fieldID(field); ok {
			indexByID[id] = columnIndex
		}
	}
	for _, specField := range spec {
		kind, argument, err := parseTransform(specField.GetTransform())
		if err != nil {
			return nil, fmt.Errorf("partition field %q: %w", specField.GetName(), err)
		}
		columnIndex, ok := indexByID[int(specField.GetSourceId())]
		switch {
		case !ok && kind == transformVoid:
			column := specField.GetSourceColumn()
			if column == "" {
				column = specField.GetName()
			}
			result.fields = append(result.fields, partitionField{columnIndex: -1, column: column, kind: kind})
			continue
		case !ok:
			return nil, fmt.Errorf("partition field %q: source column ID %d is not in the table schema",
				specField.GetName(), specField.GetSourceId())
		}
		field := schema.Field(columnIndex)
		if err := checkSource(kind, field.Type); err != nil {
			return nil, fmt.Errorf("partition field %q on column %q: %w", specField.GetName(), field.Name, err)
		}
		result.fields = append(result.fields, partitionField{columnIndex: columnIndex, column: field.Name, kind: kind, argument: argument})
	}
	return result, nil
}

// checkSource reports whether a transform applies to a source column type (Iceberg spec,
// "Partition Transforms").
func checkSource(kind transformKind, sourceType arrow.DataType) error {
	var ok bool
	switch kind {
	case transformVoid:
		ok = true
	case transformIdentity:
		_, isUUID := sourceType.(*extensions.UUIDType)
		ok = !isUUID && isPartitionSource(sourceType)
	case transformYear, transformMonth, transformDay:
		ok = isTimestamp(sourceType) || sourceType.ID() == arrow.DATE32
	case transformHour:
		ok = isTimestamp(sourceType)
	case transformBucket:
		switch sourceType := sourceType.(type) {
		case *arrow.Int32Type, *arrow.Int64Type, *arrow.Decimal128Type, *arrow.Date32Type, *arrow.StringType,
			*arrow.BinaryType, *arrow.FixedSizeBinaryType, *extensions.UUIDType:
			ok = true
		case *arrow.Time64Type:
			ok = sourceType.Unit == arrow.Microsecond
		default:
			ok = isTimestamp(sourceType)
		}
	case transformTruncate:
		switch sourceType.(type) {
		case *arrow.Int32Type, *arrow.Int64Type, *arrow.Decimal128Type, *arrow.StringType, *arrow.BinaryType:
			ok = true
		}
	}
	if !ok {
		return fmt.Errorf("the transform does not apply to type %s", sourceType)
	}
	return nil
}

// isPartitionSource reports whether dataType is a type arrowTypeOf produces.
func isPartitionSource(dataType arrow.DataType) bool {
	_, err := icebergTypeOf(dataType)
	return err == nil
}

// isTimestamp reports whether dataType is a timestamp Iceberg has: micro- or nanoseconds.
func isTimestamp(dataType arrow.DataType) bool {
	timestampType, ok := dataType.(*arrow.TimestampType)
	return ok && (timestampType.Unit == arrow.Microsecond || timestampType.Unit == arrow.Nanosecond)
}

// Split runs on the built record and groups its rows by partition (filewriter.Split): each
// partition's rows in source order, partitions in first-seen order. Each slice's Rows maps its rows
// back to the record's. The caller releases every slice's record (filewriter.ReleaseSlices). A
// record with no rows has no slice.
func (p *partitioner) Split(ctx context.Context, record arrow.RecordBatch) ([]filewriter.Slice, error) {
	if record.NumRows() == 0 {
		return nil, nil
	}
	if len(p.fields) == 0 {
		record.Retain()
		return []filewriter.Slice{{Record: record}}, nil // unpartitioned table
	}
	// One transformed array per partition field, a column at a time.
	columns, err := p.transform(ctx, record)
	if err != nil {
		return nil, err
	}
	defer releaseArrays(columns)
	return filewriter.Split(ctx, record, rowKeys{partitioner: p, columns: columns})
}

// rowKeys is the Iceberg partition rule for filewriter.Split: a row's key is its transformed
// values.
type rowKeys struct {
	partitioner *partitioner
	columns     []arrow.Array // per partition field, its transformed values; nil for void
}

// Key appends row's partition key; same when its values equal the previous row's, so no key
// is built.
func (k rowKeys) Key(buffer []byte, row int) ([]byte, bool) {
	if row > 0 && sameRow(k.columns, row-1, row) {
		return buffer, true
	}
	for _, column := range k.columns {
		buffer = appendKey(buffer, column, row)
	}
	return buffer, false
}

// Partition builds the partition of row: its key, its Iceberg values and its path.
func (k rowKeys) Partition(row int, key string) (filewriter.Partition, error) {
	return k.partitioner.partition(k.columns, row, key), nil
}

// releaseArrays releases every array; nil entries are skipped.
func releaseArrays(arrays []arrow.Array) {
	for _, column := range arrays {
		if column != nil {
			column.Release()
		}
	}
}

// transform computes every partition field's values over the record. A void field's entry is nil:
// every value is null.
func (p *partitioner) transform(ctx context.Context, record arrow.RecordBatch) ([]arrow.Array, error) {
	allocator := compute.GetAllocator(ctx)
	columns := make([]arrow.Array, len(p.fields))
	for fieldIndex := range p.fields {
		field := &p.fields[fieldIndex]
		if field.kind == transformVoid {
			continue // nil: every value is null
		}
		if field.columnIndex >= int(record.NumCols()) || record.ColumnName(field.columnIndex) != field.column {
			releaseArrays(columns)
			return nil, fmt.Errorf("partition source column %q is not at position %d of the record", field.column, field.columnIndex)
		}
		column, err := field.apply(allocator, record.Column(field.columnIndex))
		if err != nil {
			releaseArrays(columns)
			return nil, fmt.Errorf("failed to partition column %q: %w", field.column, err)
		}
		columns[fieldIndex] = column
	}
	return columns, nil
}

// apply runs the field's transform over its source column. Void has no values to compute: the
// caller keeps a nil array for it.
func (f *partitionField) apply(allocator memory.Allocator, column arrow.Array) (arrow.Array, error) {
	switch f.kind {
	case transformIdentity:
		column.Retain()
		return column, nil
	case transformYear, transformMonth, transformDay, transformHour:
		return timeTransform(allocator, column, f.kind)
	case transformBucket:
		return bucketTransform(allocator, column, f.argument)
	case transformTruncate:
		return truncateTransform(allocator, column, f.argument)
	}
	return nil, fmt.Errorf("transform %d has no values to compute", f.kind)
}

// partition builds the partition of one row: its key, its Iceberg values and its path.
func (p *partitioner) partition(columns []arrow.Array, row int, key string) filewriter.Partition {
	values := make([]any, len(p.fields))
	segments := make([]string, len(p.fields))
	for fieldIndex := range p.fields {
		values[fieldIndex] = partitionValue(columns[fieldIndex], row)
		segments[fieldIndex] = pathSegment(humanValue(&p.fields[fieldIndex], columns[fieldIndex], row),
			p.fields[fieldIndex].column, p.fields[fieldIndex].kind)
	}
	return filewriter.Partition{Key: key, Values: values, Path: strings.Join(segments, "/")}
}

// sameRow reports whether two rows have the same partition values.
func sameRow(columns []arrow.Array, first, second int) bool {
	for _, column := range columns {
		if !sameValue(column, first, second) {
			return false
		}
	}
	return true
}

// sameValue reports whether two rows of a transformed array hold the same value; two nulls are
// the same. Floats compare by their bits, as appendKey writes them apart.
func sameValue(column arrow.Array, first, second int) bool {
	if column == nil {
		return true
	}
	firstNull, secondNull := column.IsNull(first), column.IsNull(second)
	if firstNull || secondNull {
		return firstNull == secondNull
	}
	switch column := column.(type) {
	case *array.Boolean:
		return column.Value(first) == column.Value(second)
	case *array.Int32:
		return column.Value(first) == column.Value(second)
	case *array.Int64:
		return column.Value(first) == column.Value(second)
	case *array.Float32:
		return math.Float32bits(column.Value(first)) == math.Float32bits(column.Value(second))
	case *array.Float64:
		return math.Float64bits(column.Value(first)) == math.Float64bits(column.Value(second))
	case *array.String:
		return column.Value(first) == column.Value(second)
	case *array.Binary:
		return bytes.Equal(column.Value(first), column.Value(second))
	case *array.FixedSizeBinary:
		return bytes.Equal(column.Value(first), column.Value(second))
	case *array.Decimal128:
		return column.Value(first) == column.Value(second)
	case *array.Date32:
		return column.Value(first) == column.Value(second)
	case *array.Time64:
		return column.Value(first) == column.Value(second)
	case *array.Timestamp:
		return column.Value(first) == column.Value(second)
	}
	return false // appendKey decides
}

// appendKey appends row i's value to a partition key. Each value is "n" for null or "v" with its
// length, ":" and its text, so a key names exactly one tuple of values: the key of two different
// tuples never matches, however their texts look. A number's text doesn't depend on its width,
// so an int column widened to long keeps its partitions; a float is written as the double it
// widens to, so a widened float lands with an equal double.
func appendKey(buffer []byte, column arrow.Array, row int) []byte {
	if column == nil || column.IsNull(row) {
		return append(buffer, 'n')
	}
	var digits [64]byte
	var text []byte
	switch column := column.(type) {
	case *array.Boolean:
		text = strconv.AppendBool(digits[:0], column.Value(row))
	case *array.Int32:
		text = strconv.AppendInt(digits[:0], int64(column.Value(row)), 10)
	case *array.Int64:
		text = strconv.AppendInt(digits[:0], column.Value(row), 10)
	case *array.Float32:
		text = strconv.AppendFloat(digits[:0], float64(column.Value(row)), 'g', -1, 64)
	case *array.Float64:
		text = strconv.AppendFloat(digits[:0], column.Value(row), 'g', -1, 64)
	case *array.String:
		return appendKeyString(buffer, column.Value(row))
	case *array.Binary:
		text = column.Value(row)
	case *array.FixedSizeBinary:
		text = column.Value(row)
	case *array.Decimal128:
		unscaled := column.Value(row) // the unscaled value: a column widens its precision only, never its scale
		text = strconv.AppendUint(append(strconv.AppendInt(digits[:0], unscaled.HighBits(), 10), ','), unscaled.LowBits(), 10)
	case *array.Date32:
		text = strconv.AppendInt(digits[:0], int64(column.Value(row)), 10)
	case *array.Time64:
		text = strconv.AppendInt(digits[:0], int64(column.Value(row)), 10)
	case *array.Timestamp:
		text = strconv.AppendInt(digits[:0], int64(column.Value(row)), 10)
	default:
		return appendKeyString(buffer, column.ValueStr(row))
	}
	buffer = strconv.AppendInt(append(buffer, 'v'), int64(len(text)), 10)
	return append(append(buffer, ':'), text...)
}

func appendKeyString(buffer []byte, text string) []byte {
	buffer = strconv.AppendInt(append(buffer, 'v'), int64(len(text)), 10)
	return append(append(buffer, ':'), text...)
}

// decimalText is a decimal partition value's exact text, sent as decimal_value so Java reads a
// BigDecimal.
type decimalText string

// partitionValue is the Iceberg partition value of one row, as the commit sends it: nil, bool,
// int32 (int, date, and every year, month, day, hour, bucket result), int64 (long, time, and
// timestamps in their own unit), float32, float64, string, []byte or decimalText. Strings and
// bytes are copied: the record's buffers are released after Write.
func partitionValue(column arrow.Array, row int) any {
	if column == nil || column.IsNull(row) {
		return nil
	}
	switch column := column.(type) {
	case *array.Boolean:
		return column.Value(row)
	case *array.Int32:
		return column.Value(row)
	case *array.Int64:
		return column.Value(row)
	case *array.Float32:
		return column.Value(row)
	case *array.Float64:
		return column.Value(row)
	case *array.String:
		return strings.Clone(column.Value(row))
	case *array.Binary:
		return bytes.Clone(column.Value(row))
	case *array.FixedSizeBinary:
		return bytes.Clone(column.Value(row))
	case *array.Decimal128:
		return decimalText(typeutils.DecimalText(column.Value(row), column.DataType().(*arrow.Decimal128Type).Scale))
	case *array.Date32:
		return int32(column.Value(row))
	case *array.Time64:
		return int64(column.Value(row))
	case *array.Timestamp:
		return int64(column.Value(row))
	}
	return column.ValueStr(row)
}

// humanValue is the path text of row i's partition value, the same text earlier versions wrote.
func humanValue(field *partitionField, column arrow.Array, row int) string {
	if column == nil || column.IsNull(row) {
		return nullPath
	}
	if ordinals, ok := column.(*array.Int32); ok {
		sinceEpoch := int64(ordinals.Value(row))
		switch field.kind {
		case transformYear:
			return strconv.FormatInt(1970+sinceEpoch, 10)
		case transformMonth:
			return time.Date(int(1970+floorDiv(sinceEpoch, 12)), time.Month(floorMod(sinceEpoch, 12)+1), 1, 0, 0, 0, 0,
				time.UTC).Format("2006-01")
		case transformDay:
			return time.Unix(sinceEpoch*secondsPerDay, 0).UTC().Format("2006-01-02")
		case transformHour:
			return time.Unix(sinceEpoch*secondsPerHour, 0).UTC().Format("2006-01-02-15")
		}
		return strconv.FormatInt(sinceEpoch, 10)
	}
	switch column := column.(type) {
	case *array.Boolean:
		return strconv.FormatBool(column.Value(row))
	case *array.Int64:
		return strconv.FormatInt(column.Value(row), 10)
	case *array.Float32:
		return strconv.FormatFloat(float64(column.Value(row)), 'g', -1, 32)
	case *array.Float64:
		return strconv.FormatFloat(column.Value(row), 'g', -1, 64)
	case *array.String:
		return column.Value(row)
	case *array.Binary:
		return base64.StdEncoding.EncodeToString(column.Value(row))
	case *array.FixedSizeBinary:
		return base64.StdEncoding.EncodeToString(column.Value(row))
	case *array.Decimal128:
		return typeutils.DecimalText(column.Value(row), column.DataType().(*arrow.Decimal128Type).Scale)
	case *array.Date32:
		return time.Unix(int64(column.Value(row))*secondsPerDay, 0).UTC().Format("2006-01-02")
	case *array.Time64:
		return time.UnixMicro(int64(column.Value(row))).UTC().Format("15:04:05.999999")
	case *array.Timestamp:
		timestampType := column.DataType().(*arrow.TimestampType)
		timestamp := column.Value(row).ToTime(timestampType.Unit)
		if timestampType.TimeZone == "" {
			return timestamp.Format("2006-01-02T15:04:05")
		}
		return timestamp.Format("2006-01-02T15:04:05-07:00")
	}
	return column.ValueStr(row)
}

// pathSegment is one partition's path segment, as Iceberg names a partition field after its source
// column: "col=v", "col_bucket=v", "col_trunc=v", "col_day=v".
func pathSegment(value, column string, kind transformKind) string {
	column, value = url.QueryEscape(column), url.QueryEscape(value)
	switch kind {
	case transformIdentity:
		return column + "=" + value
	case transformBucket:
		return column + "_bucket=" + value
	case transformTruncate:
		return column + "_trunc=" + value
	case transformYear:
		return column + "_year=" + value
	case transformMonth:
		return column + "_month=" + value
	case transformDay:
		return column + "_day=" + value
	case transformHour:
		return column + "_hour=" + value
	}
	return column + "_void=" + value
}

const (
	secondsPerHour = 3600
	secondsPerDay  = 86400
)

// timeTransform is year, month, day or hour over a timestamp column (micro- or nanoseconds, with
// or without zone) or a date column (not hour). Every result is a floor division, as Iceberg
// Java computes it (DateTimeUtil.microsToDays and the others): 1969-12-31T23:59:59.999999 is
// year, month, day and hour −1.
func timeTransform(allocator memory.Allocator, column arrow.Array, kind transformKind) (arrow.Array, error) {
	builder := array.NewInt32Builder(allocator)
	defer builder.Release()
	builder.Reserve(column.Len())
	switch typed := column.(type) {
	case *array.Timestamp:
		perSecond, err := unitsPerSecond(typed.DataType().(*arrow.TimestampType).Unit)
		if err != nil {
			return nil, err
		}
		for row := range typed.Len() {
			if typed.IsNull(row) {
				builder.UnsafeAppendBoolToBitmap(false)
				continue
			}
			result, err := timestampOrdinal(int64(typed.Value(row)), perSecond, kind)
			if err != nil {
				return nil, err
			}
			builder.UnsafeAppend(result)
		}
	case *array.Date32:
		if kind == transformHour {
			return nil, errors.New("hour does not apply to a date")
		}
		for row := range typed.Len() {
			if typed.IsNull(row) {
				builder.UnsafeAppendBoolToBitmap(false)
				continue
			}
			result, err := dayOrdinal(int64(typed.Value(row)), kind)
			if err != nil {
				return nil, err
			}
			builder.UnsafeAppend(result)
		}
	default:
		return nil, fmt.Errorf("a time transform does not apply to type %s", column.DataType())
	}
	return builder.NewArray(), nil
}

// unitsPerSecond is how many units of a timestamp make a second. Iceberg has micro- and
// nanosecond timestamps only.
func unitsPerSecond(unit arrow.TimeUnit) (int64, error) {
	switch unit {
	case arrow.Microsecond:
		return 1_000_000, nil
	case arrow.Nanosecond:
		return 1_000_000_000, nil
	}
	return 0, fmt.Errorf("timestamp unit %s is not supported", unit)
}

// timestampOrdinal is the year, month, day or hour of a timestamp, counted from 1970.
func timestampOrdinal(value, perSecond int64, kind transformKind) (int32, error) {
	if kind == transformHour {
		return ordinal(floorDiv(value, secondsPerHour*perSecond))
	}
	return dayOrdinal(floorDiv(value, secondsPerDay*perSecond), kind)
}

// dayOrdinal is the year, month or day of a day counted from 1970-01-01, counted from 1970.
func dayOrdinal(days int64, kind transformKind) (int32, error) {
	switch kind {
	case transformYear:
		year, _ := civilFromDays(days)
		return ordinal(year - 1970)
	case transformMonth:
		year, month := civilFromDays(days)
		return ordinal((year-1970)*12 + month - 1)
	}
	return ordinal(days)
}

// ordinal narrows a transform result to Iceberg's int. Only an hour after the year 245,000 or so
// is out of range; Java would wrap it, Go fails the record.
func ordinal(value int64) (int32, error) {
	if value < math.MinInt32 || value > math.MaxInt32 {
		return 0, fmt.Errorf("partition value %d is out of the int range", value)
	}
	return int32(value), nil
}

// civilFromDays is the proleptic Gregorian year and month (1-12) of a day counted from
// 1970-01-01: Howard Hinnant's civil_from_days, exact for every int64 day an int64 timestamp
// reaches.
func civilFromDays(days int64) (year, month int64) {
	shiftedDays := days + 719468 // days from 0000-03-01
	era := floorDiv(shiftedDays, 146097)
	dayOfEra := shiftedDays - era*146097                                             // day of the era, [0, 146096]
	yearOfEra := (dayOfEra - dayOfEra/1460 + dayOfEra/36524 - dayOfEra/146096) / 365 // year of the era, [0, 399]
	dayOfYear := dayOfEra - (365*yearOfEra + yearOfEra/4 - yearOfEra/100)            // day of the year from March 1, [0, 365]
	marchMonth := (5*dayOfYear + 2) / 153                                            // month from March, [0, 11]
	year, month = yearOfEra+era*400, marchMonth+3
	if month > 12 {
		month -= 12
	}
	if month <= 2 {
		year++
	}
	return year, month
}

// floorDiv is the quotient rounded toward negative infinity, for a positive divisor (Java's
// Math.floorDiv).
func floorDiv(dividend, divisor int64) int64 {
	quotient := dividend / divisor
	if dividend%divisor != 0 && dividend < 0 {
		quotient--
	}
	return quotient
}

// floorMod is what floorDiv leaves over, never negative, for a positive divisor (Java's
// Math.floorMod).
func floorMod(dividend, divisor int64) int64 {
	return dividend - floorDiv(dividend, divisor)*divisor
}

// bucketTransform is bucket[n]: Iceberg's 32-bit murmur3 hash of the value (spec appendix B),
// sign bit dropped, modulo n.
func bucketTransform(allocator memory.Allocator, column arrow.Array, bucketCount int) (arrow.Array, error) {
	hash, err := bucketHasher(column)
	if err != nil {
		return nil, err
	}
	builder := array.NewInt32Builder(allocator)
	defer builder.Release()
	builder.Reserve(column.Len())
	buckets := int64(bucketCount)
	for row := range column.Len() {
		if column.IsNull(row) {
			builder.UnsafeAppendBoolToBitmap(false)
			continue
		}
		builder.UnsafeAppend(int32(int64(hash(row)&math.MaxInt32) % buckets)) // #nosec G115 -- below bucketCount, which fits an int32
	}
	return builder.NewArray(), nil
}

// bucketHasher returns the hash of a column's row, per type (spec appendix B).
func bucketHasher(column arrow.Array) (func(row int) uint32, error) {
	switch typed := column.(type) {
	case *array.Int32:
		return func(row int) uint32 { return hashLong(int64(typed.Value(row))) }, nil
	case *array.Int64:
		return func(row int) uint32 { return hashLong(typed.Value(row)) }, nil
	case *array.Date32:
		return func(row int) uint32 { return hashLong(int64(typed.Value(row))) }, nil
	case *array.Time64:
		return func(row int) uint32 { return hashLong(int64(typed.Value(row))) }, nil
	case *array.Timestamp:
		perSecond, err := unitsPerSecond(typed.DataType().(*arrow.TimestampType).Unit)
		if err != nil {
			return nil, err
		}
		perMicro := perSecond / 1_000_000 // a nanosecond timestamp hashes as its microseconds
		return func(row int) uint32 { return hashLong(floorDiv(int64(typed.Value(row)), perMicro)) }, nil
	case *array.String:
		return func(row int) uint32 { return murmur3.StringSum32(typed.Value(row)) }, nil
	case *array.Binary:
		return func(row int) uint32 { return murmur3.Sum32(typed.Value(row)) }, nil
	case *array.FixedSizeBinary:
		return func(row int) uint32 { return murmur3.Sum32(typed.Value(row)) }, nil
	case *extensions.UUIDArray:
		return func(row int) uint32 { value := typed.Value(row); return murmur3.Sum32(value[:]) }, nil
	case *array.Decimal128:
		return func(row int) uint32 { return murmur3.Sum32(minBigEndian(typed.Value(row))) }, nil
	}
	return nil, fmt.Errorf("bucket does not apply to type %s", column.DataType())
}

// hashLong is Iceberg's hash of a long: murmur3 of its 8 little-endian bytes. An int hashes as the
// long it widens to.
func hashLong(value int64) uint32 {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], uint64(value)) // #nosec G115 -- the bits of value, as Java writes them
	return murmur3.Sum32(encoded[:])
}

// minBigEndian is the fewest big endian two's complement bytes of number, as Java's
// BigInteger.toByteArray gives them to the decimal bucket hash.
func minBigEndian(number decimal128.Num) []byte {
	var encoded [16]byte
	binary.BigEndian.PutUint64(encoded[:8], uint64(number.HighBits())) // #nosec G115 -- the bits of the high half
	binary.BigEndian.PutUint64(encoded[8:], number.LowBits())
	start := 0
	for start < len(encoded)-1 && (encoded[start] == 0x00 && encoded[start+1]&0x80 == 0 || encoded[start] == 0xff && encoded[start+1]&0x80 != 0) {
		start++
	}
	return encoded[start:]
}

// truncateTransform is truncate[w]: an int or long, or a decimal's unscaled value, rounded down
// to a multiple of w; a string cut to w code points; binary cut to w bytes (Iceberg spec,
// "Truncate Transform Details").
func truncateTransform(allocator memory.Allocator, column arrow.Array, width int) (arrow.Array, error) {
	switch typed := column.(type) {
	case *array.Int32:
		builder := array.NewInt32Builder(allocator)
		defer builder.Release()
		width32 := int32(width) // #nosec G115 -- parseTransform keeps the width below 2^31
		return buildTruncated(builder, typed, func(row int) {
			value := typed.Value(row)
			builder.UnsafeAppend(value - (((value % width32) + width32) % width32)) // Iceberg's formula: the remainder is positive
		}), nil
	case *array.Int64:
		builder := array.NewInt64Builder(allocator)
		defer builder.Release()
		width64 := int64(width)
		return buildTruncated(builder, typed, func(row int) {
			value := typed.Value(row)
			builder.UnsafeAppend(value - (((value % width64) + width64) % width64))
		}), nil
	case *array.Decimal128:
		// The result can need one more digit than the column (decimal(3,0) −999 → −1000), so the
		// array has the widest precision; the scale stays.
		scale := typed.DataType().(*arrow.Decimal128Type).Scale
		builder := array.NewDecimal128Builder(allocator, &arrow.Decimal128Type{Precision: 38, Scale: scale})
		defer builder.Release()
		decimalWidth := decimal128.FromI64(int64(width))
		return buildTruncated(builder, typed, func(row int) {
			value := typed.Value(row)
			_, remainder := value.Div(decimalWidth)
			_, floorRemainder := remainder.Add(decimalWidth).Div(decimalWidth)
			builder.UnsafeAppend(value.Sub(floorRemainder))
		}), nil
	case *array.String:
		builder := array.NewStringBuilder(allocator)
		defer builder.Release()
		return buildTruncated(builder, typed, func(row int) { builder.Append(truncateString(typed.Value(row), width)) }), nil
	case *array.Binary:
		builder := array.NewBinaryBuilder(allocator, arrow.BinaryTypes.Binary)
		defer builder.Release()
		return buildTruncated(builder, typed, func(row int) {
			value := typed.Value(row)
			builder.Append(value[:min(len(value), width)])
		}), nil
	}
	return nil, fmt.Errorf("truncate does not apply to type %s", column.DataType())
}

// buildTruncated fills builder with one value per row of column: null for a null, else what
// appendRow appends.
func buildTruncated(builder array.Builder, column arrow.Array, appendRow func(row int)) arrow.Array {
	builder.Reserve(column.Len())
	for row := range column.Len() {
		if column.IsNull(row) {
			builder.AppendNull()
			continue
		}
		appendRow(row)
	}
	return builder.NewArray()
}

// truncateString keeps the first width code points of text, cut at a rune boundary of the bytes as
// they are: invalid UTF-8 is kept, not turned into U+FFFD as a []rune conversion would.
func truncateString(text string, width int) string {
	end := 0
	for kept := 0; kept < width && end < len(text); kept++ {
		_, size := utf8.DecodeRuneInString(text[end:])
		end += size
	}
	return text[:end]
}

// toProtoPartitionValues turns a Partition's values into the commit's proto values; nil stays an
// empty message (all oneof fields unset).
func toProtoPartitionValues(values []any) ([]*proto.ArrowPayload_FileMetadata_PartitionValue, error) {
	result := make([]*proto.ArrowPayload_FileMetadata_PartitionValue, len(values))
	for valueIndex, value := range values {
		protoValue := &proto.ArrowPayload_FileMetadata_PartitionValue{}
		switch typed := value.(type) {
		case nil:
		case int32:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_IntValue{IntValue: typed}
		case int64:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_LongValue{LongValue: typed}
		case float32:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_FloatValue{FloatValue: typed}
		case float64:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_DoubleValue{DoubleValue: typed}
		case string:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_StringValue{StringValue: typed}
		case bool:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_BoolValue{BoolValue: typed}
		case []byte:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_BytesValue{BytesValue: typed}
		case decimalText:
			protoValue.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_DecimalValue{DecimalValue: string(typed)}
		default:
			return nil, fmt.Errorf("unsupported partition value type: %T", typed)
		}
		result[valueIndex] = protoValue
	}
	return result, nil
}
