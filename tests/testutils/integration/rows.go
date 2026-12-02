package integration

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/stretchr/testify/assert"
)

// DefaultRowKey is the key of the expected row that applies to every destination row no other key names.
const DefaultRowKey = "*"

// ExpectedRows is what a verify expects of the rows of a table: a map from the value of a unique column of the
// source rows (the table's RowKey, for example a row number or an id) to the row expected for it, so row 1 is
// checked against row 1 and never against row 2. The entry under DefaultRowKey applies to every row no other
// key names, so a table whose rows are all the same is Row(expected), one entry. Rows are checked on the columns
// their expected row names.
type ExpectedRows map[any]map[string]any

// Row is the expected rows of a table whose rows are all the same: one row for every destination row.
func Row(row map[string]any) ExpectedRows {
	return ExpectedRows{DefaultRowKey: row}
}

// hasColumn reports whether the expected rows name the column. With a default row that is the one that counts, which
// is the table's single expected row. A table with only keyed rows has the column when any of its rows does.
func (e ExpectedRows) hasColumn(name string) bool {
	if row, ok := e[DefaultRowKey]; ok {
		_, found := row[name]
		return found
	}
	for _, row := range e {
		if _, found := row[name]; found {
			return true
		}
	}
	return false
}

// keyNames lists the keys other than the default one, in order.
func (e ExpectedRows) keyNames() []string {
	names := make([]string, 0, len(e))
	for key := range e {
		if key != DefaultRowKey {
			names = append(names, fmt.Sprint(key))
		}
	}
	sort.Strings(names)
	return names
}

// RowExpectation is what one verify expects of a table's rows. KeyColumn is the unique column whose value picks a
// row's expected row out of Expected.
type RowExpectation struct {
	KeyColumn string
	Expected  ExpectedRows
	// Count, when set, is how many rows the verify must find, zero included (see TableSpec.ExpectedRowCount).
	Count *int
}

// sameKey reports whether a destination row's key value is the expected key. Integers compare by value whatever their
// width or sign, because the destination returns an INT column as int32 and a BIGINT one as int64, while a suite
// writes its keys in whichever type is handy. A whole-number double counts too.
func sameKey(key, value any) bool {
	value = sparkValueOf(key, value)
	if assert.ObjectsAreEqual(key, value) {
		return true
	}
	keyInt, keyOK := asInt64(key)
	valueInt, valueOK := asInt64(value)
	return keyOK && valueOK && keyInt == valueInt
}

func asInt64(value any) (int64, bool) {
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflected.Int(), true
	case reflect.Float32, reflect.Float64:
		// a whole-number column the destination returns as a double, such as Oracle's NUMBER
		if f := reflected.Float(); f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return int64(f), true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if reflected.Uint() > math.MaxInt64 {
			return 0, false
		}
		//nolint:gosec // G115: checked against MaxInt64 above
		return int64(reflected.Uint()), true
	}
	return 0, false
}

// expectedFor returns the row the destination row actual is checked against: the row of its key value, else the
// default row. A destination row with neither fails the test.
func (e RowExpectation) expectedFor(t *testing.T, rowIdx int, actual map[string]any, destination string) map[string]any {
	t.Helper()
	if e.KeyColumn != "" {
		value, ok := actual[e.KeyColumn]
		require.Truef(t, ok, "Row %d: the %s row has no key column %q", rowIdx, destination, e.KeyColumn)
		for key, row := range e.Expected {
			if key != DefaultRowKey && sameKey(key, value) {
				return row
			}
		}
	}
	if row, ok := e.Expected[DefaultRowKey]; ok {
		return row
	}
	require.Truef(t, false, "Row %d: the %s row has no expected row: key column %q = %#v, expected keys %s (a table with keyed rows needs RowKey)",
		rowIdx, destination, e.KeyColumn, actual[e.KeyColumn], strings.Join(e.Expected.keyNames(), ", "))
	return nil
}
