package integration

import (
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// FilterCase is one filter table of a suite: the table key and the filter it is synced with. A filter has at most 2
// conditions joined by one logical operator; a stream with more is skipped (protocol/sync.go).
type FilterCase struct {
	Key          string
	FilterConfig string
	// ExpectedRowCount overrides, per source operation ("" is the full refresh, then "insert", "update"), the rows
	// the table's destination holds, for a filter that does not keep what the first table keeps: it drops the seeded
	// rows, or the updated row leaves or enters it. An operation without an entry holds rowCount's number.
	ExpectedRowCount map[string]int
}

// FilterTables builds one table per case. rowCount is the rows a destination holds per source operation when the case's
// filter keeps every row the seed makes pass (see TableSpec.ExpectedRowCount); a case's own ExpectedRowCount replaces
// the operations it names. Every table is a clone of the first table (same schema, same rows, same
// default operations) and inherits its expected rows and schemas, so only its filter differs. A table's Settings
// replace the partition regex, filter and excluded column together, so base carries the partition regex and excluded
// column of the first table; its FilterConfig is ignored.
func FilterTables(base TableSettings, cases []FilterCase, rowCount map[string]int) map[string]*TableSpec {
	tables := make(map[string]*TableSpec, len(cases))
	for _, filterCase := range cases {
		if _, exists := tables[filterCase.Key]; exists {
			panic(fmt.Sprintf("integration.FilterTables: two cases share the key %q", filterCase.Key))
		}
		settings := base
		settings.FilterConfig = filterCase.FilterConfig
		counts := maps.Clone(rowCount)
		if counts == nil {
			counts = map[string]int{}
		}
		maps.Copy(counts, filterCase.ExpectedRowCount)
		tables[filterCase.Key] = &TableSpec{Settings: &settings, ExpectedRowCount: counts}
	}
	return tables
}

// TestFilterTablesSync runs the common sync (full load, CDC and incremental over the legacy and arrow Iceberg
// writers and Parquet) with the first table plus the given tables, each with its own filter. Verify compares every row
// with the first table's expected rows, and the number of rows each table holds per operation with its
// ExpectedRowCount. The first table stays; every other table the handler had is replaced by tables. The handler must come from the driver's sync config, so the first table's expected rows are set.
func (th *TestHandler) TestFilterTablesSync(t *testing.T, tables map[string]*TableSpec) {
	t.Helper()
	require.NotEmpty(t, tables, "TestFilterTablesSync needs at least one table")
	// this suite drives the first table and the filter tables only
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
		th.TestConfig.ExecuteQuery(context.WithoutCancel(t.Context()), t, th.TestConfig, spec.Key, "drop")
	}
}
