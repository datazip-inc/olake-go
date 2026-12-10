package pipeline

import (
	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/types"
)

// arrowType is the only OLake → Arrow type map (today's table: types/data_types.go, where both
// engines already share one row per type). Every engine must store each of these Arrow types as
// is; a type an engine would change sends every batch down convert's slow path.
func arrowType(t types.DataType) arrow.DataType {
	switch t {
	case types.Bool:
		return arrow.FixedWidthTypes.Boolean
	case types.Int32:
		return arrow.PrimitiveTypes.Int32
	case types.Int64:
		return arrow.PrimitiveTypes.Int64
	case types.Float32:
		return arrow.PrimitiveTypes.Float32
	case types.Float64:
		return arrow.PrimitiveTypes.Float64
	case types.Timestamp, types.TimestampMilli, types.TimestampMicro, types.TimestampNano:
		return arrow.FixedWidthTypes.Timestamp_us // µs, UTC: Iceberg timestamptz, as today
	case types.Binary:
		return arrow.BinaryTypes.Binary
	}
	return arrowParamType(t)
}

// arrowParamType maps the parameterised types: decimal(p,s) → decimal128(p, s), fixed_binary(n) →
// fixed_size_binary(n). Everything else (string, object, array, null, unknown, a type OLake does
// not declare) travels as a string, as today's fallback type does: nested values are JSON text.
func arrowParamType(t types.DataType) arrow.DataType {
	if isDecimal, precision, scale := types.IsDecimal(t); isDecimal {
		return &arrow.Decimal128Type{Precision: precision, Scale: scale}
	}
	if width, isFixed := types.FixedBinaryWidth(t); isFixed {
		return &arrow.FixedSizeBinaryType{ByteWidth: width}
	}
	return arrow.BinaryTypes.String
}

// olakeType is the reverse of arrowType: a column's type, for the fits check and for typing filter
// values. A timestamp reads back as timestamp_micro, as an Iceberg timestamptz does today
// (types/data_types.go icebergToDataType). An Arrow type arrowType never makes (a column created
// outside OLake) is Unknown: no value fits it, so a batch with values for it asks the engine,
// which refuses with a SchemaConflict.
func olakeType(t arrow.DataType) types.DataType {
	switch t.ID() {
	case arrow.BOOL:
		return types.Bool
	case arrow.INT32:
		return types.Int32
	case arrow.INT64:
		return types.Int64
	case arrow.FLOAT32:
		return types.Float32
	case arrow.FLOAT64:
		return types.Float64
	case arrow.TIMESTAMP:
		return types.TimestampMicro
	case arrow.BINARY:
		return types.Binary
	case arrow.FIXED_SIZE_BINARY:
		return types.FixedBinaryOf(t.(*arrow.FixedSizeBinaryType).ByteWidth)
	case arrow.DECIMAL128:
		d := t.(*arrow.Decimal128Type)
		return types.DecimalOf(int(d.Precision), int(d.Scale))
	case arrow.STRING:
		return types.String
	}
	return types.Unknown
}

// columns is what convert needs from a schema: built once per batch from T, and once from S when
// the batch changes the schema. A few fields each, so no cache.
type columns struct {
	fields []arrow.Field    // schema.Fields(), copied once
	index  map[string]int   // column name → position
	olake  []types.DataType // olakeType of every field, for fits
}

// newColumns reads a schema once: its fields, name → position and every field's OLake type.
func newColumns(s *arrow.Schema) *columns {
	fields := s.Fields()
	c := &columns{
		fields: fields,
		index:  make(map[string]int, len(fields)),
		olake:  make([]types.DataType, len(fields)),
	}
	for i, f := range fields {
		if _, dup := c.index[f.Name]; !dup { // a duplicate name keeps its first position
			c.index[f.Name] = i
		}
		c.olake[i] = olakeType(f.Type)
	}
	return c
}

// fits reports whether column i holds a value of type v without a schema change, as today:
//   - v is the column's own value type: a fixed_binary(n) column holds binary values, since a
//     value can't show its width (types.DataType.ValueType);
//   - or their common ancestor is the column's type: an int into a long column, an int into a
//     string column. Compared as Arrow types, as Iceberg compares after its own mapping: the four
//     timestamp kinds are all µs (arrowType), so time.Now(), detected as nanoseconds on Linux,
//     fits a column read back as timestamp_micro.
func (c *columns) fits(i int, v types.DataType) bool {
	cur := c.olake[i]
	if v == cur || v == cur.ValueType() {
		return true
	}
	wider := types.GetCommonAncestorType(cur, v)
	return wider == cur || arrow.TypeEqual(arrowType(wider), c.fields[i].Type)
}
