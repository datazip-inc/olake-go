package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// rawDataColumn is the column a stream synced with normalization off keeps each source row in, as JSON text
// (constants.StringifiedData in the root module, which this module cannot import).
const rawDataColumn = "data"

// matchNonNormalizedRows is RowExpectation.match for a table synced with normalization off: the key column is read
// from the row's "data" JSON when it is not a column.
func (e RowExpectation) matchNonNormalizedRows(t *testing.T, actual []map[string]any, destination string) []map[string]any {
	t.Helper()
	expanded, err := rawRows(actual, destination)
	require.NoError(t, err)
	return e.match(t, expanded, destination)
}

// rawRows are the rows of a table synced with normalization off in the form the row expectation matches: each
// row's own columns, and beside them the fields of its "data" JSON, under the source name and under the destination
// name (testutils.Reformat). A column wins over a field of the same name: Iceberg keeps the partition columns as
// columns, with the destination's types. A whole number is an int64, any other number a float64.
func rawRows(rows []map[string]any, destination string) ([]map[string]any, error) {
	expanded := make([]map[string]any, len(rows))
	for rowIdx, row := range rows {
		text, ok := row[rawDataColumn].(string)
		if !ok {
			return nil, fmt.Errorf("row %d: the %s row has no %q text column, which a stream synced with normalization off keeps its source row in (got %T)",
				rowIdx, destination, rawDataColumn, row[rawDataColumn])
		}
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		var fields map[string]any
		if err := decoder.Decode(&fields); err != nil {
			return nil, fmt.Errorf("row %d: the %q column of the %s row is not a JSON object: %s", rowIdx, rawDataColumn, destination, err)
		}
		expanded[rowIdx] = make(map[string]any, len(row)+2*len(fields))
		for name, value := range fields {
			if number, isNumber := value.(json.Number); isNumber {
				if whole, err := number.Int64(); err == nil {
					value = whole
				} else if fraction, err := number.Float64(); err == nil {
					value = fraction
				}
			}
			expanded[rowIdx][name] = value
			expanded[rowIdx][testutils.Reformat(name)] = value
		}
		for column, value := range row {
			expanded[rowIdx][column] = value
		}
	}
	return expanded, nil
}

// rawSchemaFailures checks the schema of a table synced with normalization off: the "data" column is there, and no
// source column is a column, except the ones named in kept (the Iceberg partition columns). It returns what is
// wrong, one line per column.
func rawSchemaFailures(schema map[string]string, sourceColumns map[string]string, kept map[string]bool) []string {
	var failures []string
	if _, ok := schema[rawDataColumn]; !ok {
		failures = append(failures, fmt.Sprintf("the %q column is missing", rawDataColumn))
	}
	for column := range sourceColumns {
		_, found := schema[column]
		switch {
		case kept[column] && !found:
			failures = append(failures, fmt.Sprintf("the partition column %s is missing", column))
		case !kept[column] && found && column != rawDataColumn:
			failures = append(failures, fmt.Sprintf("the source column %s is a column of the table", column))
		}
	}
	return failures
}

// decodeRawJSON parses a string as a JSON object or array using json.Decoder.UseNumber.
// Ordinary strings that do not start with '{' or '[' return (nil, false).
func decodeRawJSON(s string) (any, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 2 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil, false
	}
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.UseNumber()
	var parsed any
	if err := decoder.Decode(&parsed); err != nil {
		return nil, false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, false
	}
	return parsed, true
}

// isNestedOrJSONString reports whether v is a nested JSON container (map/slice)
// or a string holding a serialized JSON object or array.
func isNestedOrJSONString(v any) bool {
	switch val := v.(type) {
	case map[string]any, []any:
		return true
	case string:
		_, ok := decodeRawJSON(val)
		return ok
	default:
		return false
	}
}

// rawFieldEqual compares an expected value against a value decoded from the raw "data" JSON column.
// It supports nested objects (key-order independent), nested arrays, null values, numeric values,
// and strings containing serialized JSON objects/arrays without treating ordinary strings as JSON.
func rawFieldEqual(expected, actual any) bool {
	if es, ok := expected.(string); ok {
		if parsed, isJSON := decodeRawJSON(es); isJSON {
			expected = parsed
		}
	}
	if as, ok := actual.(string); ok {
		if parsed, isJSON := decodeRawJSON(as); isJSON {
			actual = parsed
		}
	}
	return rawValueEqual(expected, actual)
}

func rawValueEqual(expected, actual any) bool {
	if expected == nil || actual == nil {
		return expected == nil && actual == nil
	}
	if eq, isNum := rawNumberEqual(expected, actual); isNum {
		return eq
	}
	switch ev := expected.(type) {
	case map[string]any:
		av, ok := actual.(map[string]any)
		if !ok || len(ev) != len(av) {
			return false
		}
		for k, eChild := range ev {
			aChild, exists := av[k]
			if !exists || !rawValueEqual(eChild, aChild) {
				return false
			}
		}
		return true
	case []any:
		av, ok := actual.([]any)
		if !ok || len(ev) != len(av) {
			return false
		}
		for i := range ev {
			if !rawValueEqual(ev[i], av[i]) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(expected, actual)
	}
}

func rawNumberEqual(a, b any) (bool, bool) {
	aInt, aIsInt := asInt64(a)
	bInt, bIsInt := asInt64(b)
	if aIsInt && bIsInt {
		return aInt == bInt, true
	}
	aRat, aIsNum := asRat(a)
	bRat, bIsNum := asRat(b)
	if aIsNum && bIsNum {
		return aRat.Cmp(bRat) == 0, true
	}
	return false, false
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	default:
		return 0, false
	}
}

func asRat(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case json.Number:
		r, ok := new(big.Rat).SetString(string(n))
		return r, ok
	case int:
		return big.NewRat(int64(n), 1), true
	case int32:
		return big.NewRat(int64(n), 1), true
	case int64:
		return big.NewRat(n, 1), true
	case float32:
		r := new(big.Rat).SetFloat64(float64(n))
		return r, r != nil
	case float64:
		r := new(big.Rat).SetFloat64(n)
		return r, r != nil
	default:
		return nil, false
	}
}

// verifyRawJSONField asserts that a non-materialized nested JSON field inside the raw "data"
// JSON column matches its expected value. Non-JSON scalar fields are left untouched.
func verifyRawJSONField(t *testing.T, rowIdx int, key string, expected any, rawMap map[string]any, destination string) {
	t.Helper()
	if !isNestedOrJSONString(expected) {
		return
	}
	actual, ok := rawMap[key]
	require.Truef(t, ok, "Row %d: missing nested JSON field %q in %s %q column", rowIdx, key, destination, rawDataColumn)
	require.Truef(t, rawFieldEqual(expected, actual),
		"Row %d: nested JSON mismatch on %q in %s %q column: got %#v, expected %#v",
		rowIdx, key, destination, rawDataColumn, actual, expected)
}
