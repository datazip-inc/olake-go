package integration

import (
	"reflect"
	"testing"
)

func TestFilterTablesCloneTheFirstTableWithTheirOwnFilter(t *testing.T) {
	base := TableSettings{ColumnToExclude: "excluded", FilterConfig: "ignored", IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}"}
	tables := FilterTables(base, []FilterCase{
		{Key: "t1", FilterConfig: "filter one"},
		{Key: "t2", FilterConfig: "filter two"},
	}, nil)
	if len(tables) != 2 {
		t.Fatalf("got %d tables, want 2", len(tables))
	}
	want := map[string]TableSettings{
		"t1": {IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", ColumnToExclude: "excluded", FilterConfig: "filter one"},
		"t2": {IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", ColumnToExclude: "excluded", FilterConfig: "filter two"},
	}
	for key, settings := range want {
		spec := tables[key]
		if spec == nil || spec.Settings == nil || !reflect.DeepEqual(*spec.Settings, settings) {
			t.Fatalf("table %s: got %+v, want settings %+v", key, spec, settings)
		}
		if spec.ExpectedData != nil || spec.Operations != nil {
			t.Fatalf("table %s sets rows or operations of its own; it should inherit the first table's", key)
		}
	}
	if base.FilterConfig != "ignored" {
		t.Fatal("FilterTables changed the base settings")
	}
}

func TestFilterTablesRejectsDuplicateKeys(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("two cases with one key did not panic")
		}
	}()
	FilterTables(TableSettings{}, []FilterCase{{Key: "t1"}, {Key: "t1"}}, nil)
}

func TestFilterTablesCarryTheirRowCounts(t *testing.T) {
	tables := FilterTables(TableSettings{}, []FilterCase{
		{Key: "t1", FilterConfig: "keeps what the seed keeps"},
		{Key: "t2", FilterConfig: "the update leaves it", ExpectedRowCount: map[string]int{"update": 0}},
	}, map[string]int{"": 5, "insert": 1, "update": 1})
	want := map[string]map[string]int{
		"t1": {"": 5, "insert": 1, "update": 1},
		"t2": {"": 5, "insert": 1, "update": 0},
	}
	for key, counts := range want {
		got := tables[key].ExpectedRowCount
		if len(got) != len(counts) {
			t.Fatalf("table %s row counts = %v, want %v", key, got, counts)
		}
		for operation, count := range counts {
			if got[operation] != count {
				t.Fatalf("table %s row counts = %v, want %v", key, got, counts)
			}
		}
	}
}
