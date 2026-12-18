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
	resolve func(string) string // source column → destination column (stream.ResolveColumnName)
	names   map[string]string   // resolve cache: each source column is resolved once
}

// NewFlattener returns a Flattener that names columns with resolve. Pass stream.ResolveColumnName.
func NewFlattener(resolve func(string) string) *Flattener {
	return &Flattener{resolve: resolve, names: make(map[string]string)}
}

// Flatten clears row and fills it from rec's data, then its OLake columns, which win over a source
// column of the same name. When two source keys resolve to one name, the key that sorts first wins,
// so flattening the same row again gives the same result.
func (f *Flattener) Flatten(rec *types.RawRecord, row map[string]any) error {
	clear(row) // the map is reused: a key of the previous row must not leak into this one
	for k, v := range rec.Data {
		if v == nil {
			continue
		}
		name := f.name(k)
		fv, err := FlattenValue(v)
		if err != nil {
			return err
		}
		if _, dup := row[name]; dup && f.winner(rec.Data, name) != k {
			continue // another source key of this row resolves to the same name and wins
		}
		row[name] = fv
	}
	for k, v := range rec.OlakeColumns {
		if v != nil {
			row[k] = v
		}
	}
	return nil
}

// name resolves a source column, once per Flattener.
func (f *Flattener) name(source string) string {
	name, ok := f.names[source]
	if !ok {
		name = f.resolve(source)
		f.names[source] = name
	}
	return name
}

// winner is the source key that sorts first among the row's non-nil keys that resolve to name.
// Called only when two keys of one row resolve to one name.
func (f *Flattener) winner(data map[string]any, name string) string {
	first, found := "", false
	for k, v := range data {
		if v != nil && f.name(k) == name && (!found || k < first) {
			first, found = k, true
		}
	}
	return first
}

// FlattenValue flattens one value: scalars as they are, bytes as text when binary is off, anything
// else as JSON text.
func FlattenValue(value any) (any, error) {
	switch v := value.(type) {
	// json.Number is included because the Kafka driver decodes numbers with UseNumber()
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64,
		string, time.Time, json.Number, Decimal, Date, DateTime:
		return v, nil
	case []byte:
		if !utils.IsBinarySupported() {
			return string(v), nil
		}
		return v, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
}
