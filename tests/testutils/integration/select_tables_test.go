package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

// selectTables must apply the TestConfig regex and excluded column to every table, and keep only
// the tables it was given.
func TestSelectTablesAppliesTestConfigToEachTable(t *testing.T) {
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_s", "namespace": "ns", "selectable_columns": []interface{}{"id", "x"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_events_s", "namespace": "ns", "selectable_columns": []interface{}{"event_id", "y"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_other_s", "namespace": "ns"}},
		},
		"selected_streams": map[string]interface{}{"ns": []interface{}{
			map[string]interface{}{"stream_name": "test_table_olake_s"},
			map[string]interface{}{"stream_name": "test_table_olake_events_s"},
			map[string]interface{}{"stream_name": "test_table_olake_other_s"},
		}},
	}
	dir := t.TempDir()
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir,
		IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", ColumnToExclude: "x"}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{
		"":       {ExpectedData: rowOf("a")},
		"events": {ExpectedData: rowOf("b")},
	}}

	if err := th.selectTables("iceberg", th.tables()...); err != nil {
		t.Fatal(err)
	}
	read, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	entries := read["selected_streams"].(map[string]interface{})["ns"].([]interface{})
	if len(entries) != 2 {
		t.Fatalf("only the two requested tables may stay selected, got %v", entries)
	}
	byName := map[string]map[string]interface{}{}
	for _, raw := range entries {
		entry := raw.(map[string]interface{})
		byName[entry["stream_name"].(string)] = entry
	}
	for name, entry := range byName {
		if got := entry["partition_regex"]; got != "/{id,identity}" {
			t.Errorf("%s must use the TestConfig regex, got %v", name, got)
		}
	}
	cols := func(name string) interface{} {
		return byName[name]["selected_columns"].(map[string]interface{})["columns"]
	}
	if got := cols("test_table_olake_s"); len(got.([]interface{})) != 1 || got.([]interface{})[0] != "id" {
		t.Errorf("the default table must drop x, got %v", got)
	}
	if got := cols("test_table_olake_events_s"); len(got.([]interface{})) != 2 {
		t.Errorf("the events table has no column x, so it keeps both, got %v", got)
	}

	// A catalog reset for Parquet writes the Parquet regex: the Parquet writer does not read the Iceberg one.
	if err := th.selectTables("parquet", th.tables()...); err != nil {
		t.Fatal(err)
	}
	read, err = cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range read["selected_streams"].(map[string]interface{})["ns"].([]interface{}) {
		entry := raw.(map[string]interface{})
		if got := entry["partition_regex"]; got != "/{id,,}" {
			t.Errorf("%s must use the TestConfig Parquet regex for a Parquet run, got %v", entry["stream_name"], got)
		}
	}
}

func TestTableSettingsInheritOrReplace(t *testing.T) {
	cfg := &testutils.TestConfig{IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", FilterConfig: "f", ColumnToExclude: "x"}
	th := &TestHandler{TestConfig: cfg}
	if got := th.settings(TableSpec{}); !reflect.DeepEqual(got, TableSettings{IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", FilterConfig: "f", ColumnToExclude: "x"}) {
		t.Fatalf("a table with no Settings inherits the TestConfig, got %+v", got)
	}
	own := TableSpec{Settings: &TableSettings{IcebergPartitionRegex: "/{k,bucket[4]}"}}
	if got := th.settings(own); !reflect.DeepEqual(got, TableSettings{IcebergPartitionRegex: "/{k,bucket[4]}"}) {
		t.Fatalf("Settings replaces all three, so the unset fields are empty, got %+v", got)
	}
}

// Each table is selected with its own settings; a table with none inherits the TestConfig's.
func TestSelectTablesUsesPerTableSettings(t *testing.T) {
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_s", "namespace": "ns", "selectable_columns": []interface{}{"id", "x"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_events_s", "namespace": "ns", "selectable_columns": []interface{}{"event_id", "y"}}},
		},
		"selected_streams": map[string]interface{}{"ns": []interface{}{
			map[string]interface{}{"stream_name": "test_table_olake_s"},
			map[string]interface{}{"stream_name": "test_table_olake_events_s"},
		}},
	}
	dir := t.TempDir()
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir,
		IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,,}", ColumnToExclude: "x"}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{
		"": {ExpectedData: rowOf("a")},
		"events": {ExpectedData: rowOf("b"),
			Settings: &TableSettings{IcebergPartitionRegex: "/{event_id,bucket[4]}", ColumnToExclude: "y"}},
	}}
	if err := th.selectTables("iceberg", th.tables()...); err != nil {
		t.Fatal(err)
	}
	read, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]map[string]interface{}{}
	for _, raw := range read["selected_streams"].(map[string]interface{})["ns"].([]interface{}) {
		entry := raw.(map[string]interface{})
		byName[entry["stream_name"].(string)] = entry
	}
	if got := byName["test_table_olake_s"]["partition_regex"]; got != "/{id,identity}" {
		t.Errorf("the default table inherits the TestConfig regex, got %v", got)
	}
	if got := byName["test_table_olake_events_s"]["partition_regex"]; got != "/{event_id,bucket[4]}" {
		t.Errorf("the events table uses its own regex, got %v", got)
	}
	eventsCols := byName["test_table_olake_events_s"]["selected_columns"].(map[string]interface{})["columns"].([]interface{})
	if len(eventsCols) != 1 || eventsCols[0] != "event_id" {
		t.Errorf("the events table drops its own excluded column y, got %v", eventsCols)
	}
}
