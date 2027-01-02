package integration

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func TestRawRowsReadsTheDataColumn(t *testing.T) {
	rows := []map[string]any{{
		"_olake_id": "a1",
		"_op_type":  "r",
		// Iceberg keeps a partition column as a column, with the destination's type
		"col_int": int32(7),
		"data":    `{"col_bigserial": 3, "col_int": 7, "Col_Text": "x", "col_double": 1.5, "col_null": null}`,
	}}
	got, err := rawRows(rows, "Iceberg")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"_olake_id":     "a1",
		"_op_type":      "r",
		"data":          rows[0]["data"],
		"col_bigserial": int64(3),
		"col_int":       int32(7), // the column wins over the JSON field
		"Col_Text":      "x",
		"col_text":      "x", // and the destination spelling of a source name
		"col_double":    1.5,
		"col_null":      nil,
	}
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("rawRows = %#v, want %#v", got[0], want)
	}
	if _, changed := rows[0]["col_bigserial"]; changed {
		t.Fatal("rawRows must not add fields to the destination row it was given")
	}
}

func TestRawRowsFailsWithoutAUsableDataColumn(t *testing.T) {
	for name, tc := range map[string]struct {
		row  map[string]any
		want string
	}{
		"no data column":    {map[string]any{"_olake_id": "a"}, `has no "data" text column`},
		"data is not text":  {map[string]any{"data": int64(1)}, `has no "data" text column`},
		"data is not JSON":  {map[string]any{"data": "not json"}, "is not a JSON object"},
		"data is an array":  {map[string]any{"data": "[1,2]"}, "is not a JSON object"},
		"data is JSON null": {map[string]any{"data": nil}, `has no "data" text column`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := rawRows([]map[string]any{tc.row}, "Parquet")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("rawRows error = %v, want it to hold %q", err, tc.want)
			}
		})
	}
}

// The key of a row synced with normalization off is read from its "data" JSON, so the same row checks hold: an
// unexpected row, a row written twice and a lost row all fail.
func TestRawRowsMatchByTheKeyInTheDataColumn(t *testing.T) {
	expectation := RowExpectation{KeyColumn: "id", Expected: testutils.ExpectedRows{1: {"name": "a"}, 2: {"name": "b"}}}
	row := func(data string) map[string]any { return map[string]any{"_op_type": "r", "data": data} }
	for name, tc := range map[string]struct {
		rows []map[string]any
		want string // "" expects a match
	}{
		"every expected row once": {[]map[string]any{row(`{"id":2}`), row(`{"id":1}`)}, ""},
		"an unexpected row":       {[]map[string]any{row(`{"id":1}`), row(`{"id":2}`), row(`{"id":9}`)}, "is not expected"},
		"a row written twice":     {[]map[string]any{row(`{"id":1}`), row(`{"id":1}`), row(`{"id":2}`)}, "a row was written twice"},
		"a lost row":              {[]map[string]any{row(`{"id":1}`)}, "is missing the expected rows"},
		"no key in the data":      {[]map[string]any{row(`{"other":1}`), row(`{"id":2}`)}, `has no key column "id"`},
	} {
		t.Run(name, func(t *testing.T) {
			expanded, err := rawRows(tc.rows, "Iceberg")
			if err != nil {
				t.Fatal(err)
			}
			matched, err := expectation.matchRows(expanded, "Iceberg")
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("matchRows failed: %v", err)
			case tc.want == "" && matched[0]["name"] != "b":
				t.Fatalf("row 0 has key 2, so its expected row is b, got %v", matched[0])
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("matchRows error = %v, want it to hold %q", err, tc.want)
			}
		})
	}
}

func TestRawSchemaFailures(t *testing.T) {
	source := map[string]string{"id": "int4", "name": "text", "ts": "timestamp"}
	for name, tc := range map[string]struct {
		schema map[string]string
		kept   map[string]bool
		want   []string
	}{
		"parquet: only data and the olake columns": {
			schema: map[string]string{"data": "string", "_olake_id": "string"},
		},
		"iceberg: the partition column is kept": {
			schema: map[string]string{"data": "string", "_olake_id": "string", "ts": "timestamp"},
			kept:   map[string]bool{"ts": true},
		},
		"no data column": {
			schema: map[string]string{"_olake_id": "string"},
			want:   []string{`the "data" column is missing`},
		},
		"a source column is a column": {
			schema: map[string]string{"data": "string", "name": "string"},
			want:   []string{"the source column name is a column of the table"},
		},
		"the partition column is missing": {
			schema: map[string]string{"data": "string"},
			kept:   map[string]bool{"ts": true},
			want:   []string{"the partition column ts is missing"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := rawSchemaFailures(tc.schema, source, tc.kept)
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("rawSchemaFailures = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRawFieldEqual(t *testing.T) {
	tests := []struct {
		name     string
		expected any
		actual   any
		want     bool
	}{
		{
			name:     "nested object preservation",
			expected: map[string]any{"user": map[string]any{"id": int64(7), "active": true}},
			actual:   map[string]any{"user": map[string]any{"id": json.Number("7"), "active": true}},
			want:     true,
		},
		{
			name:     "arrays with numbers null and nested objects",
			expected: []any{int64(1), nil, map[string]any{"b": "c"}},
			actual:   []any{json.Number("1"), nil, map[string]any{"b": "c"}},
			want:     true,
		},
		{
			name:     "json string containing nested json",
			expected: `{"a": [1, null, {"b": "c"}], "d": {"e": null}}`,
			actual:   map[string]any{"a": []any{json.Number("1"), nil, map[string]any{"b": "c"}}, "d": map[string]any{"e": nil}},
			want:     true,
		},
		{
			name:     "object key order independence",
			expected: `{"d": {"e": null}, "a": [1, null, {"b": "c"}]}`,
			actual:   `{"a":[1,null,{"b":"c"}],"d":{"e":null}}`,
			want:     true,
		},
		{
			name:     "mismatched nested value",
			expected: `{"a": [1, null, {"b": "c"}]}`,
			actual:   `{"a": [1, null, {"b": "different"}]}`,
			want:     false,
		},
		{
			name:     "missing nested key",
			expected: map[string]any{"a": int64(1), "b": map[string]any{"x": "y", "z": int64(2)}},
			actual:   map[string]any{"a": int64(1), "b": map[string]any{"x": "y"}},
			want:     false,
		},
		{
			name:     "ordinary strings are not parsed as json",
			expected: "hello world",
			actual:   "hello world",
			want:     true,
		},
		{
			name:     "ordinary string does not match object",
			expected: "123",
			actual:   int64(123),
			want:     false,
		},
		{
			name:     "valid json followed by corrupted trailing content",
			expected: `{"a":1}`,
			actual:   `{"a":1}CORRUPTED`,
			want:     false,
		},
		{
			name:     "valid json followed by trailing whitespace",
			expected: `{"a":1}`,
			actual:   "{\"a\":1}  \n\t",
			want:     true,
		},
		{
			name:     "large integer and rounded decimal are not equal",
			expected: `{"n":9007199254740993}`,
			actual:   `{"n":9007199254740992.0}`,
			want:     false,
		},
		{
			name:     "integer and equivalent decimal are equal",
			expected: `{"n":1}`,
			actual:   `{"n":1.0}`,
			want:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := rawFieldEqual(tc.expected, tc.actual); got != tc.want {
				t.Fatalf("rawFieldEqual(%#v, %#v) = %v, want %v", tc.expected, tc.actual, got, tc.want)
			}
		})
	}
}

func TestVerifyRawJSONField(t *testing.T) {
	t.Run("non-nested expected value returns early even when key is missing", func(t *testing.T) {
		verifyRawJSONField(t, 0, "name", "alice", map[string]any{}, "Iceberg")
	})

	t.Run("nested expected value fails when key is missing", func(t *testing.T) {
		mockT := &testing.T{}
		done := make(chan struct{})
		go func() {
			defer close(done)
			verifyRawJSONField(mockT, 0, "col_jsonb_nested", map[string]any{"a": int64(1)}, map[string]any{}, "Iceberg")
		}()
		<-done
		if !mockT.Failed() {
			t.Fatal("expected verifyRawJSONField to fail when nested JSON field is missing")
		}
	})
}
