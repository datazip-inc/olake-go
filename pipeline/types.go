package pipeline

import (
	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// columns is what convert needs from a schema: built once per batch from the table's schema,
// and once more from the evolved one when the batch changes it. A few fields each, so no cache.
type columns struct {
	fields []arrow.Field    // schema.Fields(), copied once
	index  map[string]int   // column name → position
	olake  []types.DataType // destination.OlakeType of every field, for fits
}

// newColumns reads a schema once: its fields, name → position and every field's OLake type.
func newColumns(schema *arrow.Schema) *columns {
	fields := schema.Fields()
	cols := &columns{
		fields: fields,
		index:  make(map[string]int, len(fields)),
		olake:  make([]types.DataType, len(fields)),
	}
	for columnIndex, schemaField := range fields {
		if _, exists := cols.index[schemaField.Name]; !exists { // a duplicate name keeps its first position
			cols.index[schemaField.Name] = columnIndex
		}
		cols.olake[columnIndex] = destination.OlakeType(schemaField.Type)
	}
	return cols
}

// fits reports whether column columnIndex holds a value of type valueType without a schema change:
//   - valueType is the column's own value type: a fixed_binary(n) column holds binary values, since a
//     value can't show its width (types.DataType.ValueType);
//   - or their common ancestor is the column's type: an int into a long column, an int into a
//     string column. Compared as Arrow types, as Iceberg compares after its own mapping: the four
//     timestamp kinds are all µs (destination.ArrowType), so time.Now(), detected as nanoseconds on Linux,
//     fits a column read back as timestamp_micro;
//   - or valueType is any timestamp and the column is a timestamp with zone, in any unit: timestampIn
//     writes the value in the column's unit. A column without zone holds wall clocks, not instants.
func (c *columns) fits(columnIndex int, valueType types.DataType) bool {
	columnType := c.olake[columnIndex]
	if valueType == columnType || valueType == columnType.ValueType() {
		return true
	}
	if columnType == types.TimestampMicro && isTimestamp(valueType) {
		return true
	}
	wider := types.GetCommonAncestorType(columnType, valueType)
	return wider == columnType || arrow.TypeEqual(destination.ArrowType(wider), c.fields[columnIndex].Type)
}

// isTimestamp reports whether dataType is one of OLake's timestamp types.
func isTimestamp(dataType types.DataType) bool {
	switch dataType {
	case types.Timestamp, types.TimestampMilli, types.TimestampMicro, types.TimestampNano:
		return true
	}
	return false
}
