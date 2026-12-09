package integration

import (
	"reflect"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func TestMergeSettingsReplacesOnlyTheSetFields(t *testing.T) {
	base := testutils.StreamSettings{PartitionRegex: "/{id,identity}", CursorField: "cursor", FilterConfig: "filter", ExcludedColumns: []string{"excluded"}}
	got := mergeSettings(base, testutils.StreamSettings{PartitionRegex: "/{a,day}", FilterConfig: "other"})
	want := testutils.StreamSettings{PartitionRegex: "/{a,day}", CursorField: "cursor", FilterConfig: "other", ExcludedColumns: []string{"excluded"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if got := mergeSettings(base, testutils.StreamSettings{}); !reflect.DeepEqual(got, base) {
		t.Fatalf("an empty override changed the settings: %+v", got)
	}
	got.ExcludedColumns[0] = "changed"
	if base.ExcludedColumns[0] != "excluded" {
		t.Fatal("mergeSettings shares ExcludedColumns with base")
	}
	override := testutils.StreamSettings{ExcludedColumns: []string{"own"}}
	merged := mergeSettings(base, override)
	merged.ExcludedColumns[0] = "changed"
	if override.ExcludedColumns[0] != "own" {
		t.Fatal("mergeSettings shares ExcludedColumns with the override")
	}
}

func TestCloneTablesMergeEachCaseOverBaseThenApplyItsFeature(t *testing.T) {
	base := testutils.StreamSettings{CursorField: "cursor", FilterConfig: "filter", ExcludedColumns: []string{"excluded"}}
	tables := CloneTables(base, []TableCase[int]{
		{Key: "same"},
		{Key: "both", Settings: testutils.StreamSettings{PartitionRegex: "/{a,identity}", FilterConfig: "other"}, Feature: 7},
		{Key: "columns", Settings: testutils.StreamSettings{ExcludedColumns: []string{"excluded", "more"}}},
	}, func(tableCase TableCase[int], spec *TableSpec) {
		if tableCase.Feature != 0 {
			spec.RowKey = "feature"
		}
	})
	want := map[string]testutils.StreamSettings{
		"same":    base,
		"both":    {PartitionRegex: "/{a,identity}", CursorField: "cursor", FilterConfig: "other", ExcludedColumns: []string{"excluded"}},
		"columns": {CursorField: "cursor", FilterConfig: "filter", ExcludedColumns: []string{"excluded", "more"}},
	}
	for key, settings := range want {
		if spec := tables[key]; spec == nil || !reflect.DeepEqual(spec.Settings, settings) {
			t.Fatalf("table %s: got %+v, want settings %+v", key, spec, settings)
		}
	}
	if tables["both"].RowKey != "feature" || tables["same"].RowKey != "" {
		t.Fatal("apply did not run on the case's feature only")
	}
}

func TestCloneTablesRejectsDuplicateKeys(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("two cases with one key did not panic")
		}
	}()
	CloneTables(testutils.StreamSettings{}, []TableCase[struct{}]{{Key: "a"}, {Key: "a"}}, nil)
}

func TestPartitionTablesPassTheCaseSettingsThrough(t *testing.T) {
	base := testutils.StreamSettings{CursorField: "cursor", FilterConfig: "filter"}
	cases := []PartitionCase{{Key: "p01", Settings: testutils.StreamSettings{PartitionRegex: "/{a,identity}", FilterConfig: "other"}}}
	tables := PartitionTables(&TableSpec{}, base, cases, PartitionNoDelete())
	want := testutils.StreamSettings{CursorField: "cursor", PartitionRegex: "/{a,identity}", FilterConfig: "other"}
	if got := tables["p01"].Settings; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if cases[0].Feature.noDelete {
		t.Fatal("PartitionTables changed the caller's case")
	}
}
