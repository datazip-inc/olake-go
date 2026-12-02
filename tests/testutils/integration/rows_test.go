package integration

import (
	"reflect"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func TestRowExpectation(t *testing.T) {
	single := map[string]any{"name": "single"}
	rows := ExpectedRows{
		int64(1): {"id": int64(1), "name": "a"},
		int64(2): {"id": int64(2), "name": "b"},
		int64(3): {"id": int64(3), "name": "c"},
	}

	t.Run("a default row is every row's expected row", func(t *testing.T) {
		expectation := RowExpectation{Expected: Row(single)}
		for i := 0; i < 3; i++ {
			if got := expectation.expectedFor(t, i, map[string]any{"id": int64(i)}, "Iceberg"); !reflect.DeepEqual(got, single) {
				t.Fatalf("row %d: got %v, want %v", i, got, single)
			}
		}
	})

	t.Run("each destination row is checked against the row of its own key, in any order", func(t *testing.T) {
		expectation := RowExpectation{KeyColumn: "id", Expected: rows}
		for i, key := range []int64{3, 1, 2} {
			actual := map[string]any{"id": key, "name": "whatever", "extra": "ignored"}
			if got := expectation.expectedFor(t, i, actual, "Iceberg"); !reflect.DeepEqual(got, rows[key]) {
				t.Fatalf("row %d: got %v, want %v", i, got, rows[key])
			}
		}
	})

	t.Run("a row no key names takes the default row", func(t *testing.T) {
		withDefault := ExpectedRows{int64(1): rows[int64(1)], DefaultRowKey: single}
		expectation := RowExpectation{KeyColumn: "id", Expected: withDefault}
		if got := expectation.expectedFor(t, 0, map[string]any{"id": int64(1)}, "Iceberg"); !reflect.DeepEqual(got, rows[int64(1)]) {
			t.Fatalf("a named key took %v", got)
		}
		if got := expectation.expectedFor(t, 1, map[string]any{"id": int64(99)}, "Iceberg"); !reflect.DeepEqual(got, single) {
			t.Fatalf("an unnamed key took %v, want the default row", got)
		}
	})

	t.Run("a decimal key compares by value", func(t *testing.T) {
		expectation := RowExpectation{KeyColumn: "cursor", Expected: ExpectedRows{testutils.Decimal("1.0000"): {"n": "one"}}}
		got := expectation.expectedFor(t, 0, map[string]any{"cursor": testutils.Decimal("1.0000")}, "Iceberg")
		if !reflect.DeepEqual(got, map[string]any{"n": "one"}) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestExpectedRows(t *testing.T) {
	rows := ExpectedRows{int64(2): {"v": "two"}, int64(10): {"v": "ten"}, int64(1): {"v": "one"}}
	if got, want := rows.keyNames(), []string{"1", "10", "2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("keyNames: got %v, want %v", got, want)
	}
	withDefault := ExpectedRows{int64(1): {"v": "one"}, DefaultRowKey: {"v": "default"}}
	if got := withDefault.keyNames(); !reflect.DeepEqual(got, []string{"1"}) {
		t.Fatalf("keyNames must leave out the default key, got %v", got)
	}
	if got := Row(map[string]any{"a": 1}); len(got) != 1 || got[DefaultRowKey]["a"] != 1 {
		t.Fatalf("Row must hold one default entry, got %v", got)
	}
}

func TestExpectedRowsHasColumn(t *testing.T) {
	cases := []struct {
		name string
		rows ExpectedRows
		want bool
	}{
		{"default row holds it", Row(map[string]any{"col_included": 1}), true},
		{"default row lacks it", Row(map[string]any{"other": 1}), false},
		{"the default row decides, not the keyed rows", ExpectedRows{DefaultRowKey: {"other": 1}, int64(1): {"col_included": 1}}, false},
		{"a keyed row holds it", ExpectedRows{int64(1): {"other": 1}, int64(2): {"col_included": 2}}, true},
		{"no keyed row holds it", ExpectedRows{int64(1): {"other": 1}}, false},
		{"no rows", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.rows.hasColumn("col_included"); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTableSpecInheritsRowKey(t *testing.T) {
	base := &TableSpec{RowKey: "id", ExpectedData: ExpectedRows{int64(1): {"v": "a"}}}
	clone := TableSpec{}
	clone.inheritFrom(base)
	if clone.RowKey != "id" || !reflect.DeepEqual(clone.ExpectedData, base.ExpectedData) {
		t.Fatalf("a clone did not inherit the first table's rows and key: %+v", clone)
	}
	custom := TableSpec{RowKey: "other", ExpectedData: Row(map[string]any{"v": "own"})}
	custom.inheritFrom(base)
	if custom.RowKey != "other" || custom.ExpectedData[DefaultRowKey]["v"] != "own" {
		t.Fatalf("inheritance replaced the table's own rows or key: %+v", custom)
	}
}

func TestSameKeyComparesIntegersByValue(t *testing.T) {
	cases := []struct {
		key, value any
		want       bool
	}{
		{int64(100), int32(100), true},
		{int64(100), int64(100), true},
		{int64(100), uint32(100), true},
		{int64(100), int32(101), false},
		{"a", "a", true},
		{"a", int32(97), false},
		{int64(1), "1", false},
		{int64(100), float64(100), true},
		{int64(100), float64(100.5), false},
	}
	for _, c := range cases {
		if got := sameKey(c.key, c.value); got != c.want {
			t.Errorf("sameKey(%#v, %#v) = %v, want %v", c.key, c.value, got, c.want)
		}
	}
}
