package integration

import "github.com/datazip-inc/olake/tests/testutils"

// selectTables keeps only the given tables selected in the catalog, each with its own settings
// (see TableSpec.Settings). It is one edit for all the tables, because a
// selection replaces the previous one. destinationType is the destination the next syncs run
// against, "iceberg" or "parquet": each table gets its partition regex for that destination, because
// the two writers read different formats (see TestConfig.IcebergPartitionRegex).
func (th *TestHandler) selectTables(destinationType string, specs ...TableSpec) error {
	selections := make([]testutils.StreamSelection, 0, len(specs))
	for _, spec := range specs {
		settings := th.settings(spec)
		selections = append(selections, testutils.StreamSelection{
			Name:            th.TestConfig.TableName(spec.Key),
			PartitionRegex:  th.partitionRegex(destinationType, spec),
			FilterConfig:    settings.FilterConfig,
			ExcludedColumns: []string{settings.ColumnToExclude},
		})
	}
	return testutils.UpdateSelectedStreams(th.TestConfig, th.Namespace, selections)
}
