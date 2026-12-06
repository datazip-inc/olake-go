package testutils

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestTableName(t *testing.T) {
	cfg := &TestConfig{Driver: "postgres", Suite: "sync_x"}
	if got, want := cfg.TableName("postgres"), "test_table_olake_postgres_sync_x"; got != want {
		t.Fatalf("driver table name = %q, want %q", got, want)
	}
	if got, want := cfg.TableName("events"), "test_table_olake_events_sync_x"; got != want {
		t.Fatalf("keyed table name = %q, want %q", got, want)
	}
}

// twoStreamCatalog is a streams v1 document with two tables, both selected.
func twoStreamCatalog(t *testing.T, namespace string) *TestConfig {
	t.Helper()
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "t_a", "namespace": namespace, "selectable_columns": []interface{}{"id", "skip_a"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "t_b", "namespace": namespace, "selectable_columns": []interface{}{"id", "skip_b"}}},
		},
		"selected_streams": map[string]interface{}{
			namespace: []interface{}{
				map[string]interface{}{"stream_name": "t_a"},
				map[string]interface{}{"stream_name": "t_b"},
			},
		},
	}
	dir := t.TempDir()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return &TestConfig{Driver: "postgres", StreamsV1: true, TestWorkingDir: dir}
}

func selectedByName(t *testing.T, cfg *TestConfig, namespace string) map[string]map[string]interface{} {
	t.Helper()
	doc, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]interface{}{}
	selected, _ := doc["selected_streams"].(map[string]interface{})
	entries, _ := selected[namespace].([]interface{})
	for _, raw := range entries {
		entry := raw.(map[string]interface{})
		out[entry["stream_name"].(string)] = entry
	}
	return out
}

func TestUpdateSelectedStreamsKeepsEveryRequestedStreamWithItsOwnSettings(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{
		{Name: "t_a", PartitionRegex: "/{id,identity}", ExcludedColumns: []string{"skip_a"}},
		{Name: "t_b", PartitionRegex: "", FilterConfig: `{"logical_operator":"And","conditions":[]}`},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := selectedByName(t, cfg, "ns")
	if len(got) != 2 {
		t.Fatalf("both streams must stay selected, got %v", got)
	}
	if got["t_a"]["partition_regex"] != "/{id,identity}" || got["t_b"]["partition_regex"] != "" {
		t.Fatalf("partition regex is per stream: %v", got)
	}
	if got["t_a"]["normalization"] != true || got["t_b"]["normalization"] != true {
		t.Fatalf("normalization must be on for every selected stream: %v", got)
	}
	columns := got["t_a"]["selected_columns"].(map[string]interface{})["columns"]
	if !reflect.DeepEqual(columns, []interface{}{"id"}) {
		t.Fatalf("t_a must drop skip_a, got %v", columns)
	}
	if _, ok := got["t_b"]["selected_columns"]; ok {
		t.Fatalf("t_b excludes nothing, so it must keep every column: %v", got["t_b"])
	}
	if filter, _ := got["t_b"]["filter_config"].(map[string]interface{}); filter["logical_operator"] != "And" {
		t.Fatalf("filter is per stream: %v", got["t_b"]["filter_config"])
	}
}

func TestUpdateSelectedStreamsDropsTheStreamsNotRequested(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	if err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{{Name: "t_b"}}); err != nil {
		t.Fatal(err)
	}
	got := selectedByName(t, cfg, "ns")
	if _, ok := got["t_a"]; ok || len(got) != 1 {
		t.Fatalf("only t_b may stay selected, got %v", got)
	}
	doc, _ := cfg.Catalog().Read()
	if streams := doc["streams"].([]interface{}); len(streams) != 2 {
		t.Fatalf("streams[] must keep every entry, got %d", len(streams))
	}
}

func TestUpdateSelectedStreamsFailsOnAnUnknownStream(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{{Name: "t_a"}, {Name: "missing"}})
	if err == nil {
		t.Fatal("an unknown stream must be an error")
	}
	if got := selectedByName(t, cfg, "ns"); len(got) != 2 {
		t.Fatalf("a failed selection must leave the catalog untouched, got %v", got)
	}
}

func TestPartitionRegexForPicksTheDestinationsOwn(t *testing.T) {
	cfg := &TestConfig{IcebergPartitionRegex: "/{id, identity}/{ts,day}", ParquetPartitionRegex: "/{ts,,DD}"}
	if got := cfg.PartitionRegexFor("parquet"); got != "/{ts,,DD}" {
		t.Fatalf("parquet regex = %q", got)
	}
	if got := cfg.PartitionRegexFor("iceberg"); got != "/{id, identity}/{ts,day}" {
		t.Fatalf("iceberg regex = %q", got)
	}
	if got := cfg.PartitionColumns("parquet"); len(got) != 1 || got[0] != "ts" {
		t.Fatalf("parquet partition columns = %v", got)
	}
	if got := cfg.PartitionColumns("iceberg"); len(got) != 2 || got[0] != "id" || got[1] != "ts" {
		t.Fatalf("iceberg partition columns = %v", got)
	}
}
