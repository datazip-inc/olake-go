package pipeline

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// blockRegex finds the {...} blocks of a partition regex, in both engines' grammars.
var blockRegex = regexp.MustCompile(constants.PartitionRegexParquet)

// tableSettings turns a stream into what the destination needs. Once per stream, in NewPool.
func tableSettings(stream types.StreamInterface) (destination.TableSettings, error) {
	fields, err := partitionFields(stream.GetPartitionRegex(), stream.ResolveColumnName)
	if err != nil {
		return destination.TableSettings{}, err
	}
	settings := destination.TableSettings{
		Ref:                     tableRef(stream),
		ResolveColumn:           stream.ResolveColumnName,
		Raw:                     !stream.NormalizationEnabled(),
		Append:                  stream.AppendModeEnabled(),
		UpdateType:              stream.GetUpdateType(),
		UnmatchedUpdateAsInsert: stream.ResolveUpsertOp(),
		PartitionRegex:          stream.GetPartitionRegex(),
		Partition:               fields,
	}
	if settings.Raw {
		if err := checkRawPartition(stream, fields); err != nil {
			return destination.TableSettings{}, err
		}
		settings.Schema = rawSchema(stream, fields)
	} else {
		settings.Schema = arrowSchema(stream.Schema(), stream.ResolveColumnName, stream.IsSelectedColumn())
	}
	return settings, nil
}

// tableRef names the stream's destination table.
func tableRef(stream types.StreamInterface) destination.TableRef {
	return destination.TableRef{
		Key:                  stream.ID(),
		DestinationDatabase:  destinationDatabaseOverride(stream), // reformatted; "" when unset
		SourceNamespace:      stream.Namespace(),
		DestinationTableName: stream.GetDestinationTable(),
	}
}

// destinationDatabaseOverride is the stream's own destination database, reformatted, or "" when
// the stream sets none. A stream that has the DestinationDatabaseOverride accessor answers
// itself. Otherwise GetDestinationDatabase tells the two apart: it returns its argument only when
// the stream sets no database, and a reformatted name holds only [a-z0-9_], never the probe.
func destinationDatabaseOverride(stream types.StreamInterface) string {
	if override, ok := stream.(interface{ DestinationDatabaseOverride() string }); ok {
		return override.DestinationDatabaseOverride()
	}
	probe := "\x00"
	if database := stream.GetDestinationDatabase(&probe); database != probe {
		return database
	}
	return ""
}

// column is one discovered column under its destination name.
type column struct {
	source     string
	columnName string
	prop       *types.Property
}

// discoveredColumns lists the schema's columns sorted by destination name. When two source
// columns resolve to one name, the source column that sorts first keeps it, as flatten does.
func discoveredColumns(schema *types.TypeSchema, resolve func(string) string) []column {
	if schema == nil {
		return nil
	}
	byName := map[string]column{}
	for _, source := range schema.ColumnNames() { // sorted
		_, prop := schema.GetProperty(source)
		columnName := resolve(source)
		if _, taken := byName[columnName]; taken || prop == nil {
			continue
		}
		byName[columnName] = column{source: source, columnName: columnName, prop: prop}
	}
	// sorted by destination name: the same starting schema on every run
	return slices.SortedFunc(maps.Values(byName), func(left, right column) int {
		return strings.Compare(left.columnName, right.columnName)
	})
}

// field is a discovered column as an Arrow field, nullable: whether a table column is required is
// the engine's (Iceberg Java creates the table, Parquet writes every column optional).
func field(discovered column) arrow.Field {
	return arrow.Field{Name: discovered.columnName, Type: destination.ArrowType(discovered.prop.DataType()), Nullable: true}
}

// arrowSchema maps the discovered columns to Arrow under their destination names (destination.ArrowType),
// OLake columns included. No field IDs: the engine adds its own in OpenTable. A column the user
// didn't select is left out; OLake columns are always kept.
func arrowSchema(schema *types.TypeSchema, resolve func(string) string,
	selected func(string) bool) *arrow.Schema {
	var fields []arrow.Field
	for _, discovered := range discoveredColumns(schema, resolve) {
		if discovered.prop.OlakeColumn || selected(discovered.columnName) {
			fields = append(fields, field(discovered))
		}
	}
	return arrow.NewSchema(fields, nil)
}

// rawSchema is the fixed layout of a table with normalization off: the OLake columns, the
// partition source columns (discovered type, destination name) and data (string). A partition
// column the user didn't select is left out. Built once; it never evolves.
func rawSchema(stream types.StreamInterface, fields []destination.PartitionField) *arrow.Schema {
	sources := make(map[string]bool, len(fields))
	for _, partitionField := range fields {
		sources[partitionField.Source] = true
	}
	selected := stream.IsSelectedColumn()
	var rawFields []arrow.Field
	for _, discovered := range discoveredColumns(stream.Schema(), stream.ResolveColumnName) {
		if discovered.columnName == constants.StringifiedData {
			continue // data is the raw row itself
		}
		if discovered.prop.OlakeColumn || (sources[discovered.source] && selected(discovered.columnName)) {
			rawFields = append(rawFields, field(discovered))
		}
	}
	rawFields = append(rawFields, arrow.Field{Name: constants.StringifiedData, Type: arrow.BinaryTypes.String, Nullable: true})
	return arrow.NewSchema(rawFields, nil)
}

// checkRawPartition refuses a table with normalization off that is partitioned on data or on a
// column the catalog lacks. Its layout is fixed from the catalog, so such a value exists only
// inside data and no partition can read it. The user fixes it once; a retry can't.
func checkRawPartition(stream types.StreamInterface, fields []destination.PartitionField) error {
	known := map[string]bool{constants.OlakeID: true, constants.OlakeTimestamp: true,
		constants.OpType: true, constants.CdcTimestamp: true}
	for _, discovered := range discoveredColumns(stream.Schema(), stream.ResolveColumnName) {
		known[discovered.columnName] = true
	}
	for _, partitionField := range fields {
		switch {
		case partitionField.Column == constants.StringifiedData:
			return fmt.Errorf("%w: stream %s: partition column %q is the data column, which holds the whole row "+
				"with normalization off; partition on another column or turn on normalization",
				constants.ErrNonRetryable, stream.ID(), partitionField.Source)
		case partitionField.Column != "" && !known[partitionField.Column]:
			return fmt.Errorf("%w: stream %s: partition column %q is not in the catalog, and with normalization off "+
				"its value exists only inside data; re-run discover, partition on a discovered column or turn on "+
				"normalization", constants.ErrNonRetryable, stream.ID(), partitionField.Source)
		}
	}
	return nil
}

// partitionFields splits the regex into its {...} blocks without knowing the engine's grammar.
// Iceberg writes {column, transform}; Parquet writes {column, default, granularity} inside a path
// template. Both name the column first, and that is all the pipeline needs. The trim is Iceberg's;
// Parquet trims its blocks differently and parses the regex itself. Each engine validates Args in
// Check.
func partitionFields(regex string, resolve func(string) string) ([]destination.PartitionField, error) {
	var parsedFields []destination.PartitionField
	for _, block := range blockRegex.FindAllStringSubmatch(regex, -1) {
		parts := strings.Split(block[1], ",")
		for partIndex := range parts {
			parts[partIndex] = strings.TrimSpace(strings.Trim(strings.TrimSpace(parts[partIndex]), `'"`))
		}
		sourceColumn := strings.Replace(parts[0], "now()", constants.OlakeTimestamp, 1)
		parsedFields = append(parsedFields, destination.PartitionField{Column: resolve(sourceColumn), Source: sourceColumn, Args: parts[1:]})
	}
	return parsedFields, nil
}
