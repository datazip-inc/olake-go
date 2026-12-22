package pipeline

import (
	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// columns is what convert needs from a schema: built once per batch from T, and once from S when
// the batch changes the schema. A few fields each, so no cache.
type columns struct {
	fields []arrow.Field    // schema.Fields(), copied once
	index  map[string]int   // column name → position
	olake  []types.DataType // destination.OlakeType of every field, for fits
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
		c.olake[i] = destination.OlakeType(f.Type)
	}
	return c
}

// fits reports whether column i holds a value of type v without a schema change:
//   - v is the column's own value type: a fixed_binary(n) column holds binary values, since a
//     value can't show its width (types.DataType.ValueType);
//   - or their common ancestor is the column's type: an int into a long column, an int into a
//     string column. Compared as Arrow types, as Iceberg compares after its own mapping: the four
//     timestamp kinds are all µs (destination.ArrowType), so time.Now(), detected as nanoseconds on Linux,
//     fits a column read back as timestamp_micro;
//   - or v is any timestamp and the column is a timestamp with zone (µs or ns): timestampIn writes
//     the value in the column's unit. A column without zone holds wall-clock times, so an instant
//     does not fit it: its UTC time would be stored as if it were the wall clock.
func (c *columns) fits(i int, v types.DataType) bool {
	cur := c.olake[i]
	if v == cur || v == cur.ValueType() {
		return true
	}
	if t, ok := c.fields[i].Type.(*arrow.TimestampType); ok && t.TimeZone != "" && isTimestamp(v) {
		return true
	}
	wider := types.GetCommonAncestorType(cur, v)
	return wider == cur || arrow.TypeEqual(destination.ArrowType(wider), c.fields[i].Type)
}

// isTimestamp reports whether v is one of OLake's timestamp types.
func isTimestamp(v types.DataType) bool {
	switch v {
	case types.Timestamp, types.TimestampMilli, types.TimestampMicro, types.TimestampNano:
		return true
	}
	return false
}
