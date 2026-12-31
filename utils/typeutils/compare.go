package typeutils

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strings"
	"time"

	"github.com/datazip-inc/olake/utils"
)

// return 0 for equal, -1 if a < b else 1 if a>b
func Compare(a, b any) int {
	// Handle nil cases first
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	// a number cannot be converted to a non number b (it panics), so compare their
	// string forms the same way the default case does for the reverse order
	if isNumber(a) && !isNumber(b) {
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
	}

	// converting one kind of number to another can truncate (30.5 to 30) or wrap (-1 to a huge
	// uint64), so numbers of different kinds compare by their exact values
	if isNumber(a) && isNumber(b) && numberKind(a) != numberKind(b) {
		return compareNumbers(a, b)
	}

	switch aVal := a.(type) {
	case uint, uint8, uint16, uint32, uint64:
		aUint := reflect.ValueOf(a).Convert(reflect.TypeOf(uint64(0))).Uint()
		bUint := reflect.ValueOf(b).Convert(reflect.TypeOf(uint64(0))).Uint()
		if aUint < bUint {
			return -1
		} else if aUint > bUint {
			return 1
		}
		return 0
	case int, int8, int16, int32, int64:
		aInt := reflect.ValueOf(a).Convert(reflect.TypeOf(int64(0))).Int()
		bInt := reflect.ValueOf(b).Convert(reflect.TypeOf(int64(0))).Int()
		if aInt < bInt {
			return -1
		} else if aInt > bInt {
			return 1
		}
		return 0
	case float32, float64:
		aFloat := reflect.ValueOf(a).Convert(reflect.TypeOf(float64(0))).Float()
		bFloat := reflect.ValueOf(b).Convert(reflect.TypeOf(float64(0))).Float()
		if aFloat < bFloat {
			return -1
		} else if aFloat > bFloat {
			return 1
		}
		return 0
	case time.Time:
		return compareTime(aVal, b)
	case Date:
		return compareTime(aVal.Time, b)
	case DateTime:
		return compareTime(aVal.Time, b)
	case bool:
		bBool := b.(bool)
		// false < true
		if !aVal && bBool {
			return -1
		} else if aVal && !bBool {
			return 1
		}
		return 0
	case []byte:
		bBytes, bIsBytes := b.([]byte)
		switch {
		case !utils.IsBinarySupported() || !bIsBytes:
			return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
		default:
			return bytes.Compare(aVal, bBytes)
		}
	case json.Number:
		// Try int64 first, float64 then fallback to string comparison
		if aInt, errA := ReformatInt64(aVal); errA == nil {
			if bInt, errB := ReformatInt64(b); errB == nil {
				return Compare(aInt, bInt)
			}
		}
		if aFloat, errA := ReformatFloat64(aVal); errA == nil {
			if bFloat, errB := ReformatFloat64(b); errB == nil {
				return Compare(aFloat, bFloat)
			}
		}
		return strings.Compare(aVal.String(), fmt.Sprintf("%v", b))
	case Decimal:
		if bVal, err := exactDecimal(b); err == nil {
			return aVal.Cmp(bVal)
		}
		return strings.Compare(aVal.String(), fmt.Sprintf("%v", b))
	default:
		// check for custom timestamp
		aTime, aOk := a.(Time)
		bTime, bOk := b.(Time)

		if aOk && bOk {
			return aTime.Compare(bTime)
		}
		// For any other types, convert to string for comparison
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
	}
}

// compareTime compares a with b, where b is a time.Time, a Date or a DateTime: a wall-clock value
// meets an instant as the wall clock read as UTC. Any other b compares by its string form.
func compareTime(a time.Time, b any) int {
	var bTime time.Time
	switch bVal := b.(type) {
	case time.Time:
		bTime = bVal
	case Date:
		bTime = bVal.Time
	case DateTime:
		bTime = bVal.Time
	default:
		return strings.Compare(fmt.Sprintf("%v", a), fmt.Sprintf("%v", b))
	}
	return a.Compare(bTime)
}

// isNumber reports whether v is a Go integer or float value.
func isNumber(v any) bool {
	switch reflect.ValueOf(v).Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}

// numberKind groups a number as a signed integer, an unsigned integer or a float.
func numberKind(v any) reflect.Kind {
	switch rv := reflect.ValueOf(v); {
	case rv.CanInt():
		return reflect.Int
	case rv.CanUint():
		return reflect.Uint
	default:
		return reflect.Float64
	}
}

// compareNumbers compares two Go numbers of any kind by their exact values. NaN compares
// equal to everything, as it does when two floats are compared.
func compareNumbers(a, b any) int {
	aBig, bBig := exactNumber(a), exactNumber(b)
	if aBig == nil || bBig == nil {
		return 0
	}
	return aBig.Cmp(bBig)
}

// exactNumber holds a Go number as a big.Float without rounding it, or returns nil for NaN.
func exactNumber(v any) *big.Float {
	switch rv := reflect.ValueOf(v); {
	case rv.CanInt():
		return new(big.Float).SetInt64(rv.Int())
	case rv.CanUint():
		return new(big.Float).SetUint64(rv.Uint())
	default:
		f := rv.Float()
		if math.IsNaN(f) {
			return nil
		}
		return new(big.Float).SetFloat64(f)
	}
}
