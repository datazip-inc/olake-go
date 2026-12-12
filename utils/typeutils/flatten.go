package typeutils

import (
	"fmt"
	"sync"
	"time"

	"github.com/goccy/go-json"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
)

type Flattener interface {
	Flatten(json types.Record) (types.Record, error)
}

// FlattenerImpl holds a per-batch key cache (sync.Map) so the resolve function
// is called at most once per unique column name per batch, not once per record.
// Create one flattener per batch and reuse it across all records in that batch.
type FlattenerImpl struct {
	omitNilValues     bool
	resolveColumnName func(string) string
	keyCache          sync.Map // batch-scoped: write-once per key, then read-only
}

// NewFlattener returns a flattener that resolves record keys using the provided
// function. Pass stream.ResolveColumnName to honor the stream's naming strategy:
// source-name mode returns keys unchanged, destination-name mode applies utils.Reformat.
// Create one instance per batch and reuse it across all records — the internal
// cache amortizes repeated resolve calls for the same column names.
func NewFlattener(resolve func(string) string) Flattener {
	return &FlattenerImpl{omitNilValues: true, resolveColumnName: resolve}
}

func (f *FlattenerImpl) Flatten(data types.Record) (types.Record, error) {
	destination := make(types.Record, len(data))

	// Two source keys resolving to one output key would overwrite each other in
	// destination, losing a value with no trace. Fail the record instead. Keys
	// whose values are omitted as nil write nothing, so they cannot collide.
	claimed := make(map[string]string, len(data))
	for key, value := range data {
		if value == nil && f.omitNilValues {
			continue
		}
		resolved := f.resolveKey(key)
		if other, exists := claimed[resolved]; exists && other != key {
			first, second := other, key
			if second < first {
				first, second = second, first
			}
			return nil, fmt.Errorf("destination column name collision: source columns %s, %s all map to %q; rename a source column or enable use_source_column_names", first, second, resolved)
		}
		claimed[resolved] = key
	}

	for key, value := range data {
		if err := f.flatten(key, value, destination); err != nil {
			return nil, err
		}
	}

	return destination, nil
}

// resolveKey returns the output key for a column, using the instance-level cache
// to avoid calling resolveColumnName more than once per unique column name per batch.
func (f *FlattenerImpl) resolveKey(key string) string {
	if cached, ok := f.keyCache.Load(key); ok {
		return cached.(string)
	}
	resolved := f.resolveColumnName(key)
	f.keyCache.Store(key, resolved)
	return resolved
}

func (f *FlattenerImpl) flatten(key string, value any, destination types.Record) error {
	if value == nil {
		if !f.omitNilValues {
			destination[f.resolveKey(key)] = nil
		}
		return nil
	}

	outKey := f.resolveKey(key)

	// Type switch is faster than reflection for known types
	switch v := value.(type) {
	// json.Number is included because Kafka driver uses decoder.UseNumber() for number handling
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, string, time.Time, json.Number, Decimal:
		destination[outKey] = v
	case []byte:
		switch {
		case !utils.IsBinarySupported():
			destination[outKey] = string(v)
		default:
			destination[outKey] = v
		}
	default:
		// Fallback for other types
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		destination[outKey] = string(b)
	}

	return nil
}
