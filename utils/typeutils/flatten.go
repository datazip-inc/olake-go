package typeutils

import (
	"fmt"
	"sync"
	"time"

	"github.com/goccy/go-json"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
)

type Flattener interface {
	Flatten(json types.Record) (types.Record, error)
}

// FlattenerImpl holds a key cache (sync.Map) so the resolve function is called
// at most once per unique column name, not once per record. Create one flattener
// and reuse it across records.
type FlattenerImpl struct {
	omitNilValues     bool
	resolveColumnName func(string) string
	keyCache          sync.Map // write-once per key, then read-only
	sourceByKey       sync.Map // output key -> the one source column written to it
}

// NewFlattener returns a flattener that resolves record keys using the provided
// function. Pass stream.ResolveColumnName to honor the stream's naming strategy:
// source-name mode returns keys unchanged, destination-name mode applies utils.Reformat.
// Create one instance and reuse it across records — the internal cache
// amortizes repeated resolve calls for the same column names.
func NewFlattener(resolve func(string) string) Flattener {
	return &FlattenerImpl{omitNilValues: true, resolveColumnName: resolve}
}

func (f *FlattenerImpl) Flatten(data types.Record) (types.Record, error) {
	destination := make(types.Record, len(data))

	for key, value := range data {
		if err := f.flatten(key, value, destination); err != nil {
			return nil, err
		}
	}

	return destination, nil
}

// resolveKey returns the output key for a column, using the instance-level cache
// to avoid calling resolveColumnName more than once per unique column name.
// It fails when another source column already has that output key, as their values would mix.
func (f *FlattenerImpl) resolveKey(key string) (string, error) {
	if cached, ok := f.keyCache.Load(key); ok {
		return cached.(string), nil
	}
	resolved := f.resolveColumnName(key)
	if source, taken := f.sourceByKey.LoadOrStore(resolved, key); taken && source != key {
		return "", fmt.Errorf("%w: columns %q and %q both resolve to [%s]; run discover and unselect one of them, or enable \"Source Naming Convention\" (use_source_column_names)", constants.ErrNonRetryable, source, key, resolved)
	}
	f.keyCache.Store(key, resolved)
	return resolved, nil
}

func (f *FlattenerImpl) flatten(key string, value any, destination types.Record) error {
	// resolved for a null value too: the column still takes its output key
	outKey, err := f.resolveKey(key)
	if err != nil {
		return err
	}
	if value == nil {
		if !f.omitNilValues {
			destination[outKey] = nil
		}
		return nil
	}

	// Type switch is faster than reflection for known types
	switch v := value.(type) {
	// json.Number is included because Kafka driver uses decoder.UseNumber() for number handling
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, string, time.Time, json.Number, Decimal, Date, DateTime:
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
