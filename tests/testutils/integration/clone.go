package integration

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// TableCase is one extra table of a suite, in the same shape for every feature: its key, the settings it changes,
// and the feature's own data. A partition table, for one, is a TableCase[PartitionData]. The table is a clone of the
// first table: it inherits the first table's expected rows and schemas (see TableSpec.inheritFrom) unless the
// feature sets its own.
type TableCase[T any] struct {
	Key string
	// Settings holds only what this table changes in the base settings, such as a partition regex or a filter.
	// An empty field keeps the base value (see mergeSettings).
	Settings testutils.StreamSettings
	// Feature is what the feature needs beyond the settings, such as the rows a partition table seeds.
	Feature T
}

// CloneTables builds one table per case: its settings are the case's Settings merged over base (normally the first
// table's, such as the driver's <driver>StreamSettings()), and apply then adds what the feature needs, such as
// expected rows or source operations. A nil apply adds nothing. This is the one place a table's settings are
// overridden. Two cases with one key panic.
func CloneTables[T any](base testutils.StreamSettings, cases []TableCase[T], apply func(tableCase TableCase[T], spec *TableSpec)) map[string]*TableSpec {
	tables := make(map[string]*TableSpec, len(cases))
	for _, tableCase := range cases {
		if _, exists := tables[tableCase.Key]; exists {
			panic(fmt.Sprintf("integration.CloneTables: two cases share the key %q", tableCase.Key))
		}
		spec := &TableSpec{Settings: mergeSettings(base, tableCase.Settings)}
		if apply != nil {
			apply(tableCase, spec)
		}
		tables[tableCase.Key] = spec
	}
	return tables
}

// mergeSettings returns base with every field override sets in place of base's: a non-empty value replaces
// base's, and an empty one keeps it. It walks the fields of testutils.StreamSettings, so a field added there
// later is merged too. Neither base nor override is changed: the result has its own ExcludedColumns.
func mergeSettings(base, override testutils.StreamSettings) testutils.StreamSettings {
	merged := base
	from, to := reflect.ValueOf(override), reflect.ValueOf(&merged).Elem()
	for i := range from.NumField() {
		if field := from.Field(i); !field.IsZero() {
			to.Field(i).Set(field)
		}
	}
	merged.ExcludedColumns = slices.Clone(merged.ExcludedColumns)
	return merged
}

// TestTablesSync runs the common sync (full load, CDC and incremental over the legacy and arrow Iceberg writers
// and Parquet) with the first table plus the given tables, such as the ones PartitionTables builds. Every table is
// verified with its own settings: an Iceberg verify, for one, checks a table's partition spec against its regex and
// the partition every row landed in. The first table stays; every other table the handler had is replaced by
// tables. The handler must come from the driver's sync config, so the first table's expected rows are set.
func (th *TestHandler) TestTablesSync(t *testing.T, tables map[string]*TableSpec) {
	t.Helper()
	require.NotEmpty(t, tables, "TestTablesSync needs at least one table")
	// this suite drives the first table and the given tables only
	for key := range th.Tables {
		if key != th.Driver {
			delete(th.Tables, key)
		}
	}
	maps.Copy(th.Tables, tables)
	th.TestCommonSync(t)

	if testutils.KeepTestData() {
		return
	}
	for _, spec := range th.tables() {
		th.ExecuteQuery(context.WithoutCancel(t.Context()), t, th.TestConfig, testutils.SourceTable{Key: spec.Key, PrimaryKey: spec.Settings.PrimaryKey}, "drop")
	}
}
