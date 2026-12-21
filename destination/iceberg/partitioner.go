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
	m := transformPattern.FindStringSubmatch(strings.ToLower(strings.TrimSpace(transform)))
	if m == nil {
		return 0, 0, fmt.Errorf("invalid partition transform %q", transform)
	}
	kind, ok := transformNames[m[1]]
	if !ok {
		return 0, 0, fmt.Errorf("unknown partition transform %q", transform)
	}
	takesArg := kind == transformBucket || kind == transformTruncate
	switch {
	case takesArg && m[2] == "":
		return 0, 0, fmt.Errorf("partition transform %q needs an argument", transform)
	case !takesArg && m[2] != "":
		return 0, 0, fmt.Errorf("partition transform %q takes no argument", transform)
	case !takesArg:
		return kind, 0, nil
	}
	arg, err := strconv.ParseInt(m[2], 10, 32)
	if err != nil || arg <= 0 {
		return 0, 0, fmt.Errorf("partition transform %q needs a positive argument below 2^31", transform)
	}
	return kind, int(arg), nil
}

// partField is one field of the table's partition spec, resolved against its schema.
type partField struct {
	col    int           // position of the source column in the record; −1: a void field whose column is gone
	column string        // source column name: the path segment's name
	kind   transformKind // the transform
	arg    int           // bucket count or truncate width
}

// partitioner is built once in OpenTable from the table's partition spec (not the stream's regex).
type partitioner struct {
	fields []partField // in spec order
}

// newPartitioner resolves the table's partition spec, as Java describes it (TableDescription's
// partition_fields, in spec order), against the table's schema. No fields: an unpartitioned
// table. A source column is found by field ID; its position is the same in every later schema,
// since evolve only appends and widens. Each transform must apply to its source type as the
// Iceberg spec says, and identity on a uuid column is refused: the commit carries no uuid
// partition value. A void field may outlive its column (a v1 table drops a partition field that
// way); its value is always null, so it needs none.
func newPartitioner(spec []*proto.PartitionSpecField, s *arrow.Schema) (*partitioner, error) {
	p := &partitioner{}
	byID := make(map[int]int, s.NumFields())
	for i, f := range s.Fields() {
		if id, ok := fieldID(f); ok {
			byID[id] = i
		}
	}
	for _, sf := range spec {
		kind, arg, err := parseTransform(sf.GetTransform())
		if err != nil {
			return nil, fmt.Errorf("partition field %q: %w", sf.GetName(), err)
		}
		col, ok := byID[int(sf.GetSourceId())]
		switch {
		case !ok && kind == transformVoid:
			column := sf.GetSourceColumn()
			if column == "" {
				column = sf.GetName()
			}
			p.fields = append(p.fields, partField{col: -1, column: column, kind: kind})
			continue
		case !ok:
			return nil, fmt.Errorf("partition field %q: source column ID %d is not in the table schema",
				sf.GetName(), sf.GetSourceId())
		}
		f := s.Field(col)
		if err := checkSource(kind, f.Type); err != nil {
			return nil, fmt.Errorf("partition field %q on column %q: %w", sf.GetName(), f.Name, err)
		}
		p.fields = append(p.fields, partField{col: col, column: f.Name, kind: kind, arg: arg})
	}
	return p, nil
}

// checkSource reports whether a transform applies to a source column type (Iceberg spec,
// "Partition Transforms").
func checkSource(kind transformKind, t arrow.DataType) error {
	var ok bool
	switch kind {
	case transformVoid:
		ok = true
	case transformIdentity:
		_, isUUID := t.(*extensions.UUIDType)
		ok = !isUUID && isPartitionSource(t)
	case transformYear, transformMonth, transformDay:
		ok = isTimestamp(t) || t.ID() == arrow.DATE32
	case transformHour:
		ok = isTimestamp(t)
	case transformBucket:
		switch t := t.(type) {
		case *arrow.Int32Type, *arrow.Int64Type, *arrow.Decimal128Type, *arrow.Date32Type, *arrow.StringType,
			*arrow.BinaryType, *arrow.FixedSizeBinaryType, *extensions.UUIDType:
			ok = true
		case *arrow.Time64Type:
			ok = t.Unit == arrow.Microsecond
		default:
			ok = isTimestamp(t)
		}
	case transformTruncate:
		switch t.(type) {
		case *arrow.Int32Type, *arrow.Int64Type, *arrow.Decimal128Type, *arrow.StringType, *arrow.BinaryType:
			ok = true
		}
	}
	if !ok {
		return fmt.Errorf("the transform does not apply to type %s", t)
	}
	return nil
}

// isPartitionSource reports whether t is a type arrowTypeOf produces.
func isPartitionSource(t arrow.DataType) bool {
	_, err := icebergTypeOf(t)
	return err == nil
}

// isTimestamp reports whether t is a timestamp Iceberg has: micro- or nanoseconds.
func isTimestamp(t arrow.DataType) bool {
	ts, ok := t.(*arrow.TimestampType)
	return ok && (ts.Unit == arrow.Microsecond || ts.Unit == arrow.Nanosecond)
}

// Split runs on the built record and groups its rows by partition (filewriter.Split): each
// partition's rows in source order, partitions in first-seen order. Write planned the deletes
// before Split and maps rows back through each slice's Rows. The caller releases every slice's
// record (filewriter.ReleaseSlices). A record with no rows has no slice.
func (p *partitioner) Split(ctx context.Context, rec arrow.RecordBatch) ([]filewriter.Slice, error) {
	if rec.NumRows() == 0 {
		return nil, nil
	}
	if len(p.fields) == 0 {
		rec.Retain()
		return []filewriter.Slice{{Rec: rec}}, nil // unpartitioned table
	}
	// One transformed array per partition field, a column at a time.
	vals, err := p.transform(ctx, rec)
	if err != nil {
		return nil, err
	}
	defer releaseArrays(vals)
	return filewriter.Split(ctx, rec, rowKeys{p: p, vals: vals})
}

// rowKeys is the Iceberg partition rule for filewriter.Split: a row's key is its transformed
// values.
type rowKeys struct {
	p    *partitioner
	vals []arrow.Array // per partition field, its transformed values; nil for void
}

// Key appends row's partition key; same when its values equal the previous row's, so no key
// is built.
func (k rowKeys) Key(b []byte, row int) ([]byte, bool) {
	if row > 0 && sameRow(k.vals, row-1, row) {
		return b, true
	}
	for _, v := range k.vals {
		b = appendKey(b, v, row)
	}
	return b, false
}

// Partition builds the partition of row: its key, its Iceberg values and its path.
func (k rowKeys) Partition(row int, key string) (filewriter.Partition, error) {
	return k.p.partition(k.vals, row, key), nil
}

// releaseArrays releases every array; nil entries are skipped.
func releaseArrays(arrs []arrow.Array) {
	for _, a := range arrs {
		if a != nil {
			a.Release()
		}
	}
}

// transform computes every partition field's values over rec. A void field's entry is nil: every
// value is null.
func (p *partitioner) transform(ctx context.Context, rec arrow.RecordBatch) ([]arrow.Array, error) {
	mem := compute.GetAllocator(ctx)
	vals := make([]arrow.Array, len(p.fields))
	for i := range p.fields {
		f := &p.fields[i]
		if f.kind == transformVoid {
			continue // nil: every value is null
		}
		if f.col >= int(rec.NumCols()) || rec.ColumnName(f.col) != f.column {
			releaseArrays(vals)
			return nil, fmt.Errorf("partition source column %q is not at position %d of the record", f.column, f.col)
		}
		v, err := f.apply(mem, rec.Column(f.col))
		if err != nil {
			releaseArrays(vals)
			return nil, fmt.Errorf("failed to partition column %q: %w", f.column, err)
		}
		vals[i] = v
	}
	return vals, nil
}

// apply runs the field's transform over its source column. Void has no values to compute: the
// caller keeps a nil array for it.
func (f *partField) apply(mem memory.Allocator, col arrow.Array) (arrow.Array, error) {
	switch f.kind {
	case transformIdentity:
		col.Retain()
		return col, nil
	case transformYear, transformMonth, transformDay, transformHour:
		return timeTransform(mem, col, f.kind)
	case transformBucket:
		return bucketTransform(mem, col, f.arg)
	case transformTruncate:
		return truncateTransform(mem, col, f.arg)
	}
	return nil, fmt.Errorf("transform %d has no values to compute", f.kind)
}

// partition builds the partition of row i: its key, its Iceberg values and its path.
func (p *partitioner) partition(vals []arrow.Array, i int, key string) filewriter.Partition {
	values := make([]any, len(p.fields))
	segments := make([]string, len(p.fields))
	for f := range p.fields {
		values[f] = partitionValue(vals[f], i)
		segments[f] = colPath(humanValue(&p.fields[f], vals[f], i), p.fields[f].column, p.fields[f].kind)
	}
	return filewriter.Partition{Key: key, Values: values, Path: strings.Join(segments, "/")}
}

// sameRow reports whether rows i and j have the same partition values.
func sameRow(vals []arrow.Array, i, j int) bool {
	for _, v := range vals {
		if !sameValue(v, i, j) {
			return false
		}
	}
	return true
}

// sameValue reports whether rows i and j of a transformed array hold the same value; two nulls
// are the same. Floats compare by their bits, as appendKey writes them apart.
func sameValue(a arrow.Array, i, j int) bool {
	if a == nil {
		return true
	}
	ni, nj := a.IsNull(i), a.IsNull(j)
	if ni || nj {
		return ni == nj
	}
	switch a := a.(type) {
	case *array.Boolean:
		return a.Value(i) == a.Value(j)
	case *array.Int32:
		return a.Value(i) == a.Value(j)
	case *array.Int64:
		return a.Value(i) == a.Value(j)
	case *array.Float32:
		return math.Float32bits(a.Value(i)) == math.Float32bits(a.Value(j))
	case *array.Float64:
		return math.Float64bits(a.Value(i)) == math.Float64bits(a.Value(j))
	case *array.String:
		return a.Value(i) == a.Value(j)
	case *array.Binary:
		return bytes.Equal(a.Value(i), a.Value(j))
	case *array.FixedSizeBinary:
		return bytes.Equal(a.Value(i), a.Value(j))
	case *array.Decimal128:
		return a.Value(i) == a.Value(j)
	case *array.Date32:
		return a.Value(i) == a.Value(j)
	case *array.Time64:
		return a.Value(i) == a.Value(j)
	case *array.Timestamp:
		return a.Value(i) == a.Value(j)
	}
	return false // appendKey decides
}

// appendKey appends row i's value to a partition key. Each value is "n" for null or "v" with its
// length, ":" and its text, so a key names exactly one tuple of values: the key of two different
// tuples never matches, however their texts look. A number's text doesn't depend on its width,
// so an int column widened to long keeps its partitions; a float is written as the double it
// widens to, so a widened float lands with an equal double.
func appendKey(b []byte, a arrow.Array, i int) []byte {
	if a == nil || a.IsNull(i) {
		return append(b, 'n')
	}
	var num [64]byte
	var text []byte
	switch a := a.(type) {
	case *array.Boolean:
		text = strconv.AppendBool(num[:0], a.Value(i))
	case *array.Int32:
		text = strconv.AppendInt(num[:0], int64(a.Value(i)), 10)
	case *array.Int64:
		text = strconv.AppendInt(num[:0], a.Value(i), 10)
	case *array.Float32:
		text = strconv.AppendFloat(num[:0], float64(a.Value(i)), 'g', -1, 64)
	case *array.Float64:
		text = strconv.AppendFloat(num[:0], a.Value(i), 'g', -1, 64)
	case *array.String:
		return appendKeyString(b, a.Value(i))
	case *array.Binary:
		text = a.Value(i)
	case *array.FixedSizeBinary:
		text = a.Value(i)
	case *array.Decimal128:
		v := a.Value(i) // the unscaled value: a column widens its precision only, never its scale
		text = strconv.AppendUint(append(strconv.AppendInt(num[:0], v.HighBits(), 10), ','), v.LowBits(), 10)
	case *array.Date32:
		text = strconv.AppendInt(num[:0], int64(a.Value(i)), 10)
	case *array.Time64:
		text = strconv.AppendInt(num[:0], int64(a.Value(i)), 10)
	case *array.Timestamp:
		text = strconv.AppendInt(num[:0], int64(a.Value(i)), 10)
	default:
		return appendKeyString(b, a.ValueStr(i))
	}
	b = strconv.AppendInt(append(b, 'v'), int64(len(text)), 10)
	return append(append(b, ':'), text...)
}

func appendKeyString(b []byte, s string) []byte {
	b = strconv.AppendInt(append(b, 'v'), int64(len(s)), 10)
	return append(append(b, ':'), s...)
}

// decimalText is a decimal partition value's exact text, sent as decimal_value so Java reads a
// BigDecimal.
type decimalText string

// partitionValue is the Iceberg partition value of row i, as the commit sends it: nil, bool,
// int32 (int, date, and every year, month, day, hour, bucket result), int64 (long, time, and
// timestamps in their own unit), float32, float64, string, []byte or decimalText. Strings and
// bytes are copied: the record's buffers are released after Write.
func partitionValue(a arrow.Array, i int) any {
	if a == nil || a.IsNull(i) {
		return nil
	}
	switch a := a.(type) {
	case *array.Boolean:
		return a.Value(i)
	case *array.Int32:
		return a.Value(i)
	case *array.Int64:
		return a.Value(i)
	case *array.Float32:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.String:
		return strings.Clone(a.Value(i))
	case *array.Binary:
		return bytes.Clone(a.Value(i))
	case *array.FixedSizeBinary:
		return bytes.Clone(a.Value(i))
	case *array.Decimal128:
		return decimalText(typeutils.DecimalText(a.Value(i), a.DataType().(*arrow.Decimal128Type).Scale))
	case *array.Date32:
		return int32(a.Value(i))
	case *array.Time64:
		return int64(a.Value(i))
	case *array.Timestamp:
		return int64(a.Value(i))
	}
	return a.ValueStr(i)
}

// humanValue is the path text of row i's partition value, the same text earlier versions wrote.
func humanValue(f *partField, a arrow.Array, i int) string {
	if a == nil || a.IsNull(i) {
		return nullPath
	}
	if ords, ok := a.(*array.Int32); ok {
		ord := int64(ords.Value(i))
		switch f.kind {
		case transformYear:
			return strconv.FormatInt(1970+ord, 10)
		case transformMonth:
			return time.Date(int(1970+floorDiv(ord, 12)), time.Month(floorMod(ord, 12)+1), 1, 0, 0, 0, 0,
				time.UTC).Format("2006-01")
		case transformDay:
			return time.Unix(ord*secondsPerDay, 0).UTC().Format("2006-01-02")
		case transformHour:
			return time.Unix(ord*secondsPerHour, 0).UTC().Format("2006-01-02-15")
		}
		return strconv.FormatInt(ord, 10)
	}
	switch a := a.(type) {
	case *array.Boolean:
		return strconv.FormatBool(a.Value(i))
	case *array.Int64:
		return strconv.FormatInt(a.Value(i), 10)
	case *array.Float32:
		return strconv.FormatFloat(float64(a.Value(i)), 'g', -1, 32)
	case *array.Float64:
		return strconv.FormatFloat(a.Value(i), 'g', -1, 64)
	case *array.String:
		return a.Value(i)
	case *array.Binary:
		return base64.StdEncoding.EncodeToString(a.Value(i))
	case *array.FixedSizeBinary:
		return base64.StdEncoding.EncodeToString(a.Value(i))
	case *array.Decimal128:
		return typeutils.DecimalText(a.Value(i), a.DataType().(*arrow.Decimal128Type).Scale)
	case *array.Date32:
		return time.Unix(int64(a.Value(i))*secondsPerDay, 0).UTC().Format("2006-01-02")
	case *array.Time64:
		return time.UnixMicro(int64(a.Value(i))).UTC().Format("15:04:05.999999")
	case *array.Timestamp:
		ts := a.DataType().(*arrow.TimestampType)
		t := a.Value(i).ToTime(ts.Unit)
		if ts.TimeZone == "" {
			return t.Format("2006-01-02T15:04:05")
		}
		return t.Format("2006-01-02T15:04:05-07:00")
	}
	return a.ValueStr(i)
}

// colPath is one partition's path segment, as Iceberg names a partition field after its source
// column: "col=v", "col_bucket=v", "col_trunc=v", "col_day=v".
func colPath(value, column string, kind transformKind) string {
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
func timeTransform(mem memory.Allocator, col arrow.Array, kind transformKind) (arrow.Array, error) {
	b := array.NewInt32Builder(mem)
	defer b.Release()
	b.Reserve(col.Len())
	switch c := col.(type) {
	case *array.Timestamp:
		perSecond, err := unitsPerSecond(c.DataType().(*arrow.TimestampType).Unit)
		if err != nil {
			return nil, err
		}
		for i := range c.Len() {
			if c.IsNull(i) {
				b.UnsafeAppendBoolToBitmap(false)
				continue
			}
			ord, err := timestampOrdinal(int64(c.Value(i)), perSecond, kind)
			if err != nil {
				return nil, err
			}
			b.UnsafeAppend(ord)
		}
	case *array.Date32:
		if kind == transformHour {
			return nil, errors.New("hour does not apply to a date")
		}
		for i := range c.Len() {
			if c.IsNull(i) {
				b.UnsafeAppendBoolToBitmap(false)
				continue
			}
			ord, err := dayOrdinal(int64(c.Value(i)), kind)
			if err != nil {
				return nil, err
			}
			b.UnsafeAppend(ord)
		}
	default:
		return nil, fmt.Errorf("a time transform does not apply to type %s", col.DataType())
	}
	return b.NewArray(), nil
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
func timestampOrdinal(v, perSecond int64, kind transformKind) (int32, error) {
	if kind == transformHour {
		return ordinal(floorDiv(v, secondsPerHour*perSecond))
	}
	return dayOrdinal(floorDiv(v, secondsPerDay*perSecond), kind)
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
func ordinal(v int64) (int32, error) {
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, fmt.Errorf("partition value %d is out of the int range", v)
	}
	return int32(v), nil
}

// civilFromDays is the proleptic Gregorian year and month (1-12) of a day counted from
// 1970-01-01: Howard Hinnant's civil_from_days, exact for every int64 day an int64 timestamp
// reaches.
func civilFromDays(days int64) (year, month int64) {
	z := days + 719468 // days from 0000-03-01
	era := floorDiv(z, 146097)
	doe := z - era*146097                                  // day of the era, [0, 146096]
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365 // year of the era, [0, 399]
	doy := doe - (365*yoe + yoe/4 - yoe/100)               // day of the year from March 1, [0, 365]
	mp := (5*doy + 2) / 153                                // month from March, [0, 11]
	year, month = yoe+era*400, mp+3
	if month > 12 {
		month -= 12
	}
	if month <= 2 {
		year++
	}
	return year, month
}

// floorDiv is a / b rounded toward negative infinity, for b > 0 (Java's Math.floorDiv).
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && a < 0 {
		q--
	}
	return q
}

// floorMod is a - floorDiv(a, b) * b, for b > 0 (Java's Math.floorMod).
func floorMod(a, b int64) int64 {
	return a - floorDiv(a, b)*b
}

// bucketTransform is bucket[n]: Iceberg's 32-bit murmur3 hash of the value (spec appendix B),
// sign bit dropped, modulo n.
func bucketTransform(mem memory.Allocator, col arrow.Array, n int) (arrow.Array, error) {
	hash, err := bucketHasher(col)
	if err != nil {
		return nil, err
	}
	b := array.NewInt32Builder(mem)
	defer b.Release()
	b.Reserve(col.Len())
	buckets := int64(n)
	for i := range col.Len() {
		if col.IsNull(i) {
			b.UnsafeAppendBoolToBitmap(false)
			continue
		}
		b.UnsafeAppend(int32(int64(hash(i)&math.MaxInt32) % buckets)) // #nosec G115 -- below n, which is an int32
	}
	return b.NewArray(), nil
}

// bucketHasher returns the hash of row i of col, per type (spec appendix B).
func bucketHasher(col arrow.Array) (func(i int) uint32, error) {
	switch c := col.(type) {
	case *array.Int32:
		return func(i int) uint32 { return hashLong(int64(c.Value(i))) }, nil
	case *array.Int64:
		return func(i int) uint32 { return hashLong(c.Value(i)) }, nil
	case *array.Date32:
		return func(i int) uint32 { return hashLong(int64(c.Value(i))) }, nil
	case *array.Time64:
		return func(i int) uint32 { return hashLong(int64(c.Value(i))) }, nil
	case *array.Timestamp:
		perSecond, err := unitsPerSecond(c.DataType().(*arrow.TimestampType).Unit)
		if err != nil {
			return nil, err
		}
		perMicro := perSecond / 1_000_000 // a nanosecond timestamp hashes as its microseconds
		return func(i int) uint32 { return hashLong(floorDiv(int64(c.Value(i)), perMicro)) }, nil
	case *array.String:
		return func(i int) uint32 { return murmur3.StringSum32(c.Value(i)) }, nil
	case *array.Binary:
		return func(i int) uint32 { return murmur3.Sum32(c.Value(i)) }, nil
	case *array.FixedSizeBinary:
		return func(i int) uint32 { return murmur3.Sum32(c.Value(i)) }, nil
	case *extensions.UUIDArray:
		return func(i int) uint32 { u := c.Value(i); return murmur3.Sum32(u[:]) }, nil
	case *array.Decimal128:
		return func(i int) uint32 { return murmur3.Sum32(minBigEndian(c.Value(i))) }, nil
	}
	return nil, fmt.Errorf("bucket does not apply to type %s", col.DataType())
}

// hashLong is Iceberg's hash of a long: murmur3 of its 8 little-endian bytes. An int hashes as the
// long it widens to.
func hashLong(v int64) uint32 {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v)) // #nosec G115 -- the bits of v, as Java writes them
	return murmur3.Sum32(buf[:])
}

// minBigEndian is the fewest big endian two's complement bytes of n, as Java's
// BigInteger.toByteArray gives them to the decimal bucket hash.
func minBigEndian(n decimal128.Num) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(n.HighBits())) // #nosec G115 -- the bits of the high half
	binary.BigEndian.PutUint64(b[8:], n.LowBits())
	i := 0
	for i < len(b)-1 && (b[i] == 0x00 && b[i+1]&0x80 == 0 || b[i] == 0xff && b[i+1]&0x80 != 0) {
		i++
	}
	return b[i:]
}

// truncateTransform is truncate[w]: an int or long, or a decimal's unscaled value, rounded down
// to a multiple of w; a string cut to w code points; binary cut to w bytes (Iceberg spec,
// "Truncate Transform Details").
func truncateTransform(mem memory.Allocator, col arrow.Array, w int) (arrow.Array, error) {
	switch c := col.(type) {
	case *array.Int32:
		b := array.NewInt32Builder(mem)
		defer b.Release()
		w32 := int32(w) // #nosec G115 -- parseTransform keeps the width below 2^31
		return buildTruncated(b, c, func(i int) {
			v := c.Value(i)
			b.UnsafeAppend(v - (((v % w32) + w32) % w32)) // Iceberg's formula: the remainder is positive
		}), nil
	case *array.Int64:
		b := array.NewInt64Builder(mem)
		defer b.Release()
		w64 := int64(w)
		return buildTruncated(b, c, func(i int) {
			v := c.Value(i)
			b.UnsafeAppend(v - (((v % w64) + w64) % w64))
		}), nil
	case *array.Decimal128:
		// The result can need one more digit than the column (decimal(3,0) −999 → −1000), so the
		// array has the widest precision; the scale stays.
		scale := c.DataType().(*arrow.Decimal128Type).Scale
		b := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 38, Scale: scale})
		defer b.Release()
		width := decimal128.FromI64(int64(w))
		return buildTruncated(b, c, func(i int) {
			v := c.Value(i)
			_, remainder := v.Div(width)
			_, floorRemainder := remainder.Add(width).Div(width)
			b.UnsafeAppend(v.Sub(floorRemainder))
		}), nil
	case *array.String:
		b := array.NewStringBuilder(mem)
		defer b.Release()
		return buildTruncated(b, c, func(i int) { b.Append(truncateString(c.Value(i), w)) }), nil
	case *array.Binary:
		b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer b.Release()
		return buildTruncated(b, c, func(i int) {
			v := c.Value(i)
			b.Append(v[:min(len(v), w)])
		}), nil
	}
	return nil, fmt.Errorf("truncate does not apply to type %s", col.DataType())
}

// buildTruncated fills b with one value per row of col: null for a null, else what appendRow
// appends.
func buildTruncated(b array.Builder, col arrow.Array, appendRow func(i int)) arrow.Array {
	b.Reserve(col.Len())
	for i := range col.Len() {
		if col.IsNull(i) {
			b.AppendNull()
			continue
		}
		appendRow(i)
	}
	return b.NewArray()
}

// truncateString keeps the first w code points of s, cut at a rune boundary of the bytes as they
// are: invalid UTF-8 is kept, not turned into U+FFFD as a []rune conversion would.
func truncateString(s string, w int) string {
	cut := 0
	for n := 0; n < w && cut < len(s); n++ {
		_, size := utf8.DecodeRuneInString(s[cut:])
		cut += size
	}
	return s[:cut]
}

// toProtoPartitionValues turns a Partition's values into the commit's proto values; nil stays an
// empty message (all oneof fields unset).
func toProtoPartitionValues(values []any) ([]*proto.ArrowPayload_FileMetadata_PartitionValue, error) {
	result := make([]*proto.ArrowPayload_FileMetadata_PartitionValue, len(values))
	for i, val := range values {
		pv := &proto.ArrowPayload_FileMetadata_PartitionValue{}
		switch v := val.(type) {
		case nil:
		case int32:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_IntValue{IntValue: v}
		case int64:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_LongValue{LongValue: v}
		case float32:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_FloatValue{FloatValue: v}
		case float64:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_DoubleValue{DoubleValue: v}
		case string:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_StringValue{StringValue: v}
		case bool:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_BoolValue{BoolValue: v}
		case []byte:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_BytesValue{BytesValue: v}
		case decimalText:
			pv.Value = &proto.ArrowPayload_FileMetadata_PartitionValue_DecimalValue{DecimalValue: string(v)}
		default:
			return nil, fmt.Errorf("unsupported partition value type: %T", v)
		}
		result[i] = pv
	}
	return result, nil
}
