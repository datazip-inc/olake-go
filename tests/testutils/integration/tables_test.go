package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func rowOf(v string) map[string]interface{} { return map[string]interface{}{"v": v} }

// catalogWithStream writes a streams v1 catalog holding one stream and returns a config reading it.
func catalogWithStream(t *testing.T, stream string) *testutils.TestConfig {
	t.Helper()
	dir := t.TempDir()
	doc := map[string]interface{}{"streams": []interface{}{
		map[string]interface{}{"stream": map[string]interface{}{"name": stream, "namespace": "ns"}},
	}, "selected_streams": map[string]interface{}{}}
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
}

func TestValidateTables(t *testing.T) {
	cfg := catalogWithStream(t, "test_table_olake_postgres_s")
	for _, tc := range []struct {
		name    string
		tables  map[string]*TableSpec
		wantErr string
	}{
		{"no table", nil, "at least one table"},
		{"bad key", map[string]*TableSpec{"Events-1": {ExpectedData: rowOf("a")}}, "lowercase letters"},
		{"empty key", map[string]*TableSpec{"postgres": {ExpectedData: rowOf("a")}, "": {ExpectedData: rowOf("b")}}, "lowercase letters"},
		{"no expected data", map[string]*TableSpec{"postgres": {}}, "no ExpectedData"},
		{"one table", map[string]*TableSpec{"postgres": {ExpectedData: rowOf("a")}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			th := &TestHandler{TestConfig: cfg, Tables: tc.tables}
			err := th.validateTables()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

// The first table must be keyed by the driver name and its stream must be in the catalog the suite
// rendered.
func TestValidateTablesNeedsTheFirstTable(t *testing.T) {
	cfg := catalogWithStream(t, "test_table_olake_postgres_s")
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{"events": {ExpectedData: rowOf("b")}}}
	err := th.validateTables()
	if err == nil || !strings.Contains(err.Error(), `keyed by the driver name "postgres"`) {
		t.Fatalf("error = %v, want one asking for the driver-named first table", err)
	}
	th = &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{"postgres": {ExpectedData: rowOf("a")}, "events": {ExpectedData: rowOf("b")}}}
	if err := th.validateTables(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// RenderCatalog renders the template once for every table and joins the streams, upper case where
// the template asks for it. A stream the template names without
// ${table} renders the same for every table and is kept once.
func TestRenderCatalogRendersEveryTable(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"stream_name":"TEST_TABLE_OLAKE_${TABLE}_${SUITE}"},{"stream_name":"fixed"}]},"streams":[{"stream":{"name":"TEST_TABLE_OLAKE_${TABLE}_${SUITE}","namespace":"ns","destination_table":"test_table_olake_${table}_${suite}"}},{"stream":{"name":"fixed","namespace":"ns"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{"postgres": {ExpectedData: rowOf("a")}, "events": {ExpectedData: rowOf("b")}}}
	catalog, err := th.TestConfig.RenderCatalog("", th.catalogTables(false)...)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"POSTGRES", "EVENTS"} {
		name := "TEST_TABLE_OLAKE_" + key + "_S"
		stream := testutils.AvailableStreamEntry(doc, "ns", name)
		if stream == nil || testutils.SelectedStreamEntry(doc, "ns", name) == nil {
			t.Fatalf("stream %s missing in %v", name, doc)
		}
		if want := strings.ToLower(name); stream["destination_table"] != want {
			t.Fatalf("destination_table = %v, want %s", stream["destination_table"], want)
		}
	}
	if selected := doc["selected_streams"].(map[string]interface{})["ns"].([]interface{}); len(selected) != 3 {
		t.Fatalf("selected_streams = %v, want one entry per table and the fixed stream once", selected)
	}
	if streams := doc["streams"].([]interface{}); len(streams) != 3 {
		t.Fatalf("streams = %v, want one stream per table and the fixed stream once", streams)
	}
}

// A reset renders each table's ${partition_regex} from its settings (the suite's when the table has
// none); the plain render, which discover compares against, leaves it empty.
func TestRenderCatalogFillsPartitionRegex(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"partition_regex":"${partition_regex}","stream_name":"test_table_olake_${table}_${suite}"}]},"streams":[{"stream":{"name":"test_table_olake_${table}_${suite}","namespace":"ns"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir, PartitionRegex: `/{a,identity}`}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{
		"postgres": {ExpectedData: rowOf("a")},
		"events":   {Settings: &testutils.StreamSettings{PartitionRegex: `/{b "q",identity}`}},
	}}
	regexOf := func(catalog testutils.CatalogFiles, table string) interface{} {
		doc, err := catalog.Read()
		if err != nil {
			t.Fatal(err)
		}
		return testutils.SelectedStreamEntry(doc, "ns", "test_table_olake_"+table+"_s")["partition_regex"]
	}
	catalog, err := cfg.RenderCatalog("", th.catalogTables(true)...)
	if err != nil {
		t.Fatal(err)
	}
	if got := regexOf(catalog, "postgres"); got != `/{a,identity}` {
		t.Fatalf("postgres partition_regex = %v, want the suite's", got)
	}
	if got := regexOf(catalog, "events"); got != `/{b "q",identity}` {
		t.Fatalf("events partition_regex = %v, want its own", got)
	}
	plain, err := th.TestConfig.RenderCatalog("plain_", th.catalogTables(false)...)
	if err != nil {
		t.Fatal(err)
	}
	if regexOf(plain, "postgres") != "" || regexOf(plain, "events") != "" {
		t.Fatalf("the plain render must leave partition_regex empty")
	}
}
