package typeutils

import (
	"time"

	"github.com/goccy/go-json"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
)

// Flattener flattens rows into a reused map: destination column names, nils dropped, scalars as
// they are, bytes as text when binary is off, anything nested as JSON text. Not safe for concurrent
// use: create one per goroutine.
type Flattener struct {
	resolveColumnName  func(string) string // source column → destination column (stream.ResolveColumnName)
	destinationColumns map[string]string   // cache: each source column is resolved once
	row                map[string]any      // the flattened row, reused by every Flatten call
}

// NewFlattener returns a Flattener that names columns with resolveColumnName. Pass stream.ResolveColumnName.
func NewFlattener(resolveColumnName func(string) string) *Flattener {
	return &Flattener{resolveColumnName: resolveColumnName, destinationColumns: make(map[string]string), row: make(map[string]any)}
}

// Flatten returns record's data and its OLake columns, which win over a source column of the same
// name. When two source keys resolve to one name, the key that sorts first wins, so flattening the
// same row again gives the same result. The next call reuses the returned map: copy it to keep it.
func (f *Flattener) Flatten(record *types.RawRecord) (map[string]any, error) {
	clear(f.row) // a key of the previous row must not leak into this one
	for sourceColumn, value := range record.Data {
		if value == nil {
			continue
		}
		columnName := f.destinationColumn(sourceColumn)
		flattenedValue, err := FlattenValue(value)
		if err != nil {
			return nil, err
		}
		if _, exists := f.row[columnName]; exists && f.firstSourceColumn(record.Data, columnName) != sourceColumn {
			continue // another source key of this row resolves to the same name and wins
		}
		f.row[columnName] = flattenedValue
	}
	for sourceColumn, value := range record.OlakeColumns {
		if value != nil {
			f.row[sourceColumn] = value
		}
	}
	return f.row, nil
}

// destinationColumn is a source column's destination name, resolved once per Flattener.
func (f *Flattener) destinationColumn(sourceColumn string) string {
	columnName, ok := f.destinationColumns[sourceColumn]
	if !ok {
		columnName = f.resolveColumnName(sourceColumn)
		f.destinationColumns[sourceColumn] = columnName
	}
	return columnName
}

// firstSourceColumn is the source key that sorts first among the row's non-nil keys that resolve to
// columnName.
// Called only when two keys of one row resolve to one name.
func (f *Flattener) firstSourceColumn(data map[string]any, columnName string) string {
	first, found := "", false
	for sourceColumn, value := range data {
		if value != nil && f.destinationColumn(sourceColumn) == columnName && (!found || sourceColumn < first) {
			first, found = sourceColumn, true
		}
	}
	return first
}

// FlattenValue flattens one value: scalars as they are, bytes as text when binary is off, anything
// else as JSON text.
func FlattenValue(value any) (any, error) {
	switch typedValue := value.(type) {
	// json.Number is included because the Kafka driver decodes numbers with UseNumber()
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64,
		string, time.Time, json.Number, Decimal, Date, DateTime:
		return typedValue, nil
	case []byte:
		if !utils.IsBinarySupported() {
			return string(typedValue), nil
		}
		return typedValue, nil
	default:
		jsonBytes, err := json.Marshal(typedValue)
		if err != nil {
			return nil, err
		}
		return string(jsonBytes), nil
	}
}
