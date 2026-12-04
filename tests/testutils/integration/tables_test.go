package integration

import (
	"context"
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

// Extra tables are clones of the first table's stream, so the first table must be keyed by the
// driver name and its stream must be in the catalog the suite rendered.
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

// RenderCatalog adds a clone of the first stream for every other table.
func TestRenderCatalogClonesFirstStream(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"stream_name":"test_table_olake_postgres_${suite}"}]},"streams":[{"stream":{"name":"test_table_olake_postgres_${suite}","namespace":"ns","destination_table":"test_table_olake_postgres_${suite}"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{"postgres": {ExpectedData: rowOf("a")}, "events": {ExpectedData: rowOf("b")}}}
	catalog, err := th.RenderCatalog("")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	if testutils.AvailableStreamEntry(doc, "ns", "test_table_olake_events_s") == nil || testutils.SelectedStreamEntry(doc, "ns", "test_table_olake_events_s") == nil {
		t.Fatalf("clone missing in %v", doc)
	}
}

func TestSourceOperationsOverride(t *testing.T) {
	spec := TableSpec{Key: "events", Operations: map[string][]string{
		"update": {"update_events", "touch_events"},
		"delete": {},
	}}
	if got := spec.sourceOperations("insert"); len(got) != 1 || got[0] != "insert" {
		t.Fatalf("a table with no entry runs the scenario's operation, got %v", got)
	}
	if got := spec.sourceOperations("update"); len(got) != 2 || got[0] != "update_events" || got[1] != "touch_events" {
		t.Fatalf("update = %v, want the table's own operations in order", got)
	}
	if got := spec.sourceOperations("delete"); len(got) != 0 {
		t.Fatalf("an empty list runs nothing, got %v", got)
	}
}

func TestRunSourceOperationUsesPerTableOperations(t *testing.T) {
	var ran []string
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", ExecuteQuery: func(_ context.Context, _ *testing.T, _ *testutils.TestConfig, tableKey, operation string) {
		ran = append(ran, tableKey+":"+operation)
	}}
	th := &TestHandler{TestConfig: cfg}
	plain := TableSpec{Key: "postgres"}
	custom := TableSpec{Key: "events", Operations: map[string][]string{"update": {"update_events"}, "delete": {}}}
	for _, op := range []string{"update", "delete"} {
		th.runSourceOperation(t.Context(), t, plain, op)
		th.runSourceOperation(t.Context(), t, custom, op)
	}
	want := []string{"postgres:update", "events:update_events", "postgres:delete"}
	if strings.Join(ran, ",") != strings.Join(want, ",") {
		t.Fatalf("ran %v, want %v", ran, want)
	}
}

// A table inherits the expected rows and schemas it leaves unset from the first table, including values a
// suite assigns to the first table after the handler is built.
func TestTablesInheritFromTheFirstTable(t *testing.T) {
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s"}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{
		"postgres":     {ExpectedData: rowOf("a")},
		"postgres_two": {},
		"postgres_own": {ExpectedData: rowOf("own")},
	}}
	th.Tables["postgres"].ExpectedUpdatedData = rowOf("updated")
	got := map[string]TableSpec{}
	for _, spec := range th.tables() {
		got[spec.Key] = spec
	}
	if got["postgres_two"].ExpectedData["v"] != "a" || got["postgres_two"].ExpectedUpdatedData["v"] != "updated" {
		t.Fatalf("postgres_two = %+v, want the first table's rows", got["postgres_two"])
	}
	if got["postgres_own"].ExpectedData["v"] != "own" {
		t.Fatalf("postgres_own = %+v, want its own rows", got["postgres_own"])
	}
}

func TestFirstTableIsTheOneKeyedByTheDriver(t *testing.T) {
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s"}
	th := &TestHandler{TestConfig: cfg, Tables: map[string]*TableSpec{
		"postgres":     {ExpectedData: rowOf("a")},
		"postgres_two": {ExpectedData: rowOf("b")},
	}}
	if got := th.firstTable(); got.Key != "postgres" || got.ExpectedData["v"] != "a" {
		t.Fatalf("firstTable = %+v, want the postgres table", got)
	}
}
