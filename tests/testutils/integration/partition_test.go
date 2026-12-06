package integration

import (
	"fmt"
	"reflect"
	"testing"
)

func TestPartitionTablesCloneTheFirstTableWithTheirOwnRegex(t *testing.T) {
	base := TableSettings{ColumnToExclude: "excluded", FilterConfig: "filter", IcebergPartitionRegex: "ignored", ParquetPartitionRegex: "ignored"}
	tables := PartitionTables(base, []PartitionCase{
		{Key: "p01", IcebergRegex: "/{a,identity}", ParquetRegex: "/{a,,}"},
		{Key: "p02", IcebergRegex: "/{b,bucket[4]}/{c,day}", ParquetRegex: "/{c,,DD}"},
	})
	if len(tables) != 2 {
		t.Fatalf("got %d tables, want 2", len(tables))
	}
	want := map[string]TableSettings{
		"p01": {IcebergPartitionRegex: "/{a,identity}", ParquetPartitionRegex: "/{a,,}", ColumnToExclude: "excluded", FilterConfig: "filter"},
		"p02": {IcebergPartitionRegex: "/{b,bucket[4]}/{c,day}", ParquetPartitionRegex: "/{c,,DD}", ColumnToExclude: "excluded", FilterConfig: "filter"},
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
	if base.IcebergPartitionRegex != "ignored" || base.ParquetPartitionRegex != "ignored" {
		t.Fatal("PartitionTables changed the base settings")
	}
}

func TestPartitionTablesRejectsDuplicateKeys(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("two cases with one key did not panic")
		}
	}()
	PartitionTables(TableSettings{}, []PartitionCase{{Key: "p01", IcebergRegex: "/{a,identity}"}, {Key: "p01", IcebergRegex: "/{b,identity}"}})
}

func TestPartitionStructNames(t *testing.T) {
	got := partitionStructNames("struct<a_bucket:int,b:decimal(10,2),c_day:date,d:struct<x:int,y:int>>")
	want := []string{"a_bucket", "b", "c_day", "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := partitionStructNames("struct<>"); len(got) != 0 {
		t.Fatalf("empty struct gave %v", got)
	}
}

func TestPartitionTransformSQL(t *testing.T) {
	cases := map[partitionField]string{
		{Column: "c", Transform: "identity"}:     "`c`",
		{Column: "c", Transform: "bucket[8]"}:    "olake_iceberg.system.bucket(8, `c`)",
		{Column: "c", Transform: "truncate[10]"}: "olake_iceberg.system.truncate(10, `c`)",
		{Column: "c", Transform: "year"}:         "olake_iceberg.system.years(`c`)",
		{Column: "c", Transform: "month"}:        "olake_iceberg.system.months(`c`)",
		{Column: "c", Transform: "day"}:          "olake_iceberg.system.days(`c`)",
		{Column: "c", Transform: "hour"}:         "olake_iceberg.system.hours(`c`)",
	}
	for field, want := range cases {
		if got := partitionTransformSQL(t, field); got != want {
			t.Errorf("%+v: got %s, want %s", field, got, want)
		}
	}
}

var seededCase = PartitionCase{
	Key:          "s1",
	IcebergRegex: "/{a,identity}/{b,bucket[4]}",
	Rows: []PartitionRow{
		{"a": {Source: "1", Expected: 1}},
		{"b": {Source: "2", Expected: 2}},
		{"b": {Source: "3", Expected: 3}},
	},
}

var seededBase = map[string]any{"a": 0, "b": 0, "c": "base"}

func TestPartitionTablesSeedACaseWithRows(t *testing.T) {
	spec := PartitionTables(TableSettings{}, []PartitionCase{seededCase, {Key: "s2", IcebergRegex: "/{a,identity}"}})
	if spec["s1"].partition == nil || spec["s1"].Operations["add"][0] != SeedAddOp || spec["s1"].Operations["delete"][1] != SeedDeleteOp {
		t.Fatalf("a case with rows does not seed: %+v", spec["s1"])
	}
	if spec["s2"].partition != nil || spec["s2"].Operations != nil {
		t.Fatal("a case without rows seeds")
	}
}

func TestPartitionTablesRejectARegexColumnNoRowSets(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a regex column without a row did not panic")
		}
	}()
	PartitionTables(TableSettings{}, []PartitionCase{{Key: "s1", IcebergRegex: "/{a,identity}/{c,day}", Rows: seededCase.Rows}})
}

func TestPartitionSeededRows(t *testing.T) {
	rows := seededCase.SeedRows()
	if len(rows) != 4 || fmt.Sprint(rows[3]) != fmt.Sprint(rows[0]) {
		t.Fatalf("SeedRows is %v, want the rows and a twin of the first", rows)
	}
	if got := seededCase.Columns(); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("Columns is %v", got)
	}
	expected := seededCase.seededData(seededBase)
	// the default row, the three rows, the twin and the three copies
	if len(expected) != 1+4+3 {
		t.Fatalf("seededData has %d entries: %v", len(expected), expected)
	}
	if expected[SeedID][("a")] != 1 || expected[SeedID]["b"] != 0 || expected[SeedID]["c"] != "base" {
		t.Fatalf("the first row is %v, want the base with a = 1", expected[SeedID])
	}
	if fmt.Sprint(expected[SeedID+3]) != fmt.Sprint(expected[SeedID]) || fmt.Sprint(expected[CopyID]) != fmt.Sprint(expected[SeedID]) {
		t.Fatal("the twin and the copy differ from the first row")
	}
}

func TestPartitionMovedRows(t *testing.T) {
	moved := seededCase.movedData(map[string]any{"a": 9, "b": 9, "c": "updated"}, seededBase)
	// row 0 takes row 1's partition columns, row 1 row 2's, the last row row 0's; the copies keep their own
	want := map[int64]map[string]any{
		SeedID:     {"a": 0, "b": 2},
		SeedID + 1: {"a": 0, "b": 3},
		SeedID + 2: {"a": 1, "b": 0},
		CopyID:     {"a": 1, "b": 0},
		CopyID + 1: {"a": 0, "b": 2},
		CopyID + 2: {"a": 0, "b": 3},
	}
	for id, values := range want {
		if !reflect.DeepEqual(moved[id], values) {
			t.Errorf("row %d is %v, want %v", id, moved[id], values)
		}
	}
	if moved[DefaultRowKey]["c"] != "updated" {
		t.Fatalf("the default row is %v, want the updated row", moved[DefaultRowKey])
	}
}

func TestPartitionIDKeyKeysTheExpectedRowsByTheKeyColumnValue(t *testing.T) {
	tables := PartitionTables(TableSettings{}, []PartitionCase{seededCase}, PartitionIDKey(func(id int64) any { return fmt.Sprintf(`{"id":%d}`, id) }))
	partitionCase := tables["s1"].partition
	expected := partitionCase.seededData(seededBase)
	if _, ok := expected[SeedID]; ok {
		t.Fatalf("an integer key is still there: %v", expected)
	}
	first, twin, copied := expected[`{"id":100}`], expected[`{"id":103}`], expected[`{"id":200}`]
	if first["a"] != 1 || fmt.Sprint(twin) != fmt.Sprint(first) || fmt.Sprint(copied) != fmt.Sprint(first) {
		t.Fatalf("the rows are keyed wrong: %v", expected)
	}
	moved := partitionCase.movedData(map[string]any{"a": 9, "b": 9, "c": "updated"}, seededBase)
	if moved[`{"id":100}`]["b"] != 2 {
		t.Fatalf("the moved rows are keyed wrong: %v", moved)
	}
}

func TestPartitionSeedOnlyKeepsRowsAndRunsOnlyTheAdd(t *testing.T) {
	tables := PartitionTables(TableSettings{}, []PartitionCase{seededCase}, PartitionSeedOnly())
	if ops := tables["s1"].Operations; len(ops) != 1 || ops["add"][0] != SeedAddOp {
		t.Fatalf("operations are %v, want only the seeded add", ops)
	}
	partitionCase := tables["s1"].partition
	if expected := partitionCase.seededData(seededBase); len(expected) != 1+4 {
		t.Fatalf("seededData has %d entries, want the default row, the rows and the twin: %v", len(expected), expected)
	}
	moved := partitionCase.movedData(map[string]any{"a": 9}, seededBase)
	if moved[SeedID]["a"] != 1 || moved[SeedID]["b"] != 0 {
		t.Fatalf("a seed-only row moved: %v", moved[SeedID])
	}
	if _, ok := moved[CopyID]; ok {
		t.Fatal("a seed-only table has a copy")
	}
}

func TestPartitionNoDeleteAndKeyColumn(t *testing.T) {
	tables := PartitionTables(TableSettings{}, []PartitionCase{{Key: "k1", IcebergRegex: "/{a,identity}/{id,identity}", Rows: seededCase.Rows}}, PartitionNoDelete(), PartitionKeyColumn("id"))
	ops := tables["k1"].Operations
	if _, ok := ops["delete"]; ok || ops["update"][1] != SeedUpdateOp {
		t.Fatalf("operations are %v", ops)
	}
}

// A case's partition counts reach its table's settings, keyed by which sync of the scenario they follow.
func TestPartitionTablesCarryThePartitionCounts(t *testing.T) {
	tables := PartitionTables(TableSettings{}, []PartitionCase{{
		Key: "p01", IcebergRegex: "/{a,identity}", ParquetRegex: "/{a,,}",
		IcebergPartitions: map[int]int{1: 3, 2: 5, 3: 6},
		ParquetFolders:    map[int]int{1: 4, 3: 7, 4: 1},
	}})
	settings := *tables["p01"].Settings
	// a sync with no entry reads as 0, which is not checked
	for sync, want := range map[int][2]int{1: {3, 4}, 2: {5, 0}, 3: {6, 7}, 4: {0, 1}, 0: {0, 0}} {
		if iceberg, parquet := settings.IcebergPartitions[sync], settings.ParquetPartitionFolders[sync]; iceberg != want[0] || parquet != want[1] {
			t.Errorf("sync %d: got %d Iceberg partitions and %d Parquet folders, want %v", sync, iceberg, parquet, want)
		}
	}
}
