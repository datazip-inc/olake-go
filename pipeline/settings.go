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
func tableSettings(s types.StreamInterface) (destination.TableSettings, error) {
	fields, err := partitionFields(s.GetPartitionRegex(), s.ResolveColumnName)
	if err != nil {
		return destination.TableSettings{}, err
	}
	settings := destination.TableSettings{
		Ref:                     tableRef(s),
		ResolveColumn:           s.ResolveColumnName,
		Raw:                     !s.NormalizationEnabled(),
		Append:                  s.AppendModeEnabled(),
		UpdateType:              s.GetUpdateType(),
		UnmatchedUpdateAsInsert: s.ResolveUpsertOp(),
		PartitionRegex:          s.GetPartitionRegex(),
		Partition:               fields,
	}
	if settings.Raw {
		if err := checkRawPartition(s, fields); err != nil {
			return destination.TableSettings{}, err
		}
		settings.Schema = rawSchema(s, fields)
	} else {
		settings.Schema = arrowSchema(s.Schema(), s.ResolveColumnName, s.IsSelectedColumn())
	}
	return settings, nil
}

// tableRef names the stream's destination table.
func tableRef(s types.StreamInterface) destination.TableRef {
	return destination.TableRef{
		Key:                  s.ID(),
		DestinationDatabase:  destinationDatabaseOverride(s), // reformatted; "" when unset
		SourceNamespace:      s.Namespace(),
		DestinationTableName: s.GetDestinationTable(),
	}
}

// destinationDatabaseOverride is the stream's own destination database, reformatted, or "" when
// the stream sets none. A stream that has the DestinationDatabaseOverride accessor answers
// itself. Otherwise GetDestinationDatabase tells the two apart: it returns its argument only when
// the stream sets no database, and a reformatted name holds only [a-z0-9_], never the probe.
func destinationDatabaseOverride(s types.StreamInterface) string {
	if o, ok := s.(interface{ DestinationDatabaseOverride() string }); ok {
		return o.DestinationDatabaseOverride()
	}
	probe := "\x00"
	if db := s.GetDestinationDatabase(&probe); db != probe {
		return db
	}
	return ""
}

// column is one discovered column under its destination name.
type column struct {
	source string
	name   string
	prop   *types.Property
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
		name := resolve(source)
		if _, taken := byName[name]; taken || prop == nil {
			continue
		}
		byName[name] = column{source: source, name: name, prop: prop}
	}
	// sorted by destination name: the same starting schema on every run
	return slices.SortedFunc(maps.Values(byName), func(a, b column) int { return strings.Compare(a.name, b.name) })
}

// field is a discovered column as an Arrow field, nullable: whether a table column is required is
// the engine's (Iceberg Java creates the table, Parquet writes every column optional).
func field(c column) arrow.Field {
	return arrow.Field{Name: c.name, Type: destination.ArrowType(c.prop.DataType()), Nullable: true}
}

// arrowSchema maps the discovered columns to Arrow under their destination names (destination.ArrowType),
// OLake columns included. No field IDs: the engine adds its own in OpenTable. A column the user
// didn't select is left out; OLake columns are always kept.
func arrowSchema(schema *types.TypeSchema, resolve func(string) string,
	selected func(string) bool) *arrow.Schema {
	var fields []arrow.Field
	for _, c := range discoveredColumns(schema, resolve) {
		if c.prop.OlakeColumn || selected(c.name) {
			fields = append(fields, field(c))
		}
	}
	return arrow.NewSchema(fields, nil)
}

// rawSchema is the fixed layout of a table with normalization off: the OLake columns, the
// partition source columns (discovered type, destination name) and data (string). A partition
// column the user didn't select is left out. Built once; it never evolves.
func rawSchema(s types.StreamInterface, fields []destination.PartitionField) *arrow.Schema {
	sources := make(map[string]bool, len(fields))
	for _, f := range fields {
		sources[f.Source] = true
	}
	selected := s.IsSelectedColumn()
	var out []arrow.Field
	for _, c := range discoveredColumns(s.Schema(), s.ResolveColumnName) {
		if c.name == constants.StringifiedData {
			continue // data is the raw row itself
		}
		if c.prop.OlakeColumn || (sources[c.source] && selected(c.name)) {
			out = append(out, field(c))
		}
	}
	out = append(out, arrow.Field{Name: constants.StringifiedData, Type: arrow.BinaryTypes.String, Nullable: true})
	return arrow.NewSchema(out, nil)
}

// checkRawPartition refuses a table with normalization off that is partitioned on data or on a
// column the catalog lacks. Its layout is fixed from the catalog, so such a value exists only
// inside data and no partition can read it. The user fixes it once; a retry can't.
func checkRawPartition(s types.StreamInterface, fields []destination.PartitionField) error {
	known := map[string]bool{constants.OlakeID: true, constants.OlakeTimestamp: true,
		constants.OpType: true, constants.CdcTimestamp: true}
	for _, c := range discoveredColumns(s.Schema(), s.ResolveColumnName) {
		known[c.name] = true
	}
	for _, f := range fields {
		switch {
		case f.Column == constants.StringifiedData:
			return fmt.Errorf("%w: stream %s: partition column %q is the data column, which holds the whole row "+
				"with normalization off; partition on another column or turn on normalization",
				constants.ErrNonRetryable, s.ID(), f.Source)
		case f.Column != "" && !known[f.Column]:
			return fmt.Errorf("%w: stream %s: partition column %q is not in the catalog, and with normalization off "+
				"its value exists only inside data; re-run discover, partition on a discovered column or turn on "+
				"normalization", constants.ErrNonRetryable, s.ID(), f.Source)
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
	var out []destination.PartitionField
	for _, m := range blockRegex.FindAllStringSubmatch(regex, -1) {
		parts := strings.Split(m[1], ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(strings.Trim(strings.TrimSpace(parts[i]), `'"`))
		}
		col := strings.Replace(parts[0], "now()", constants.OlakeTimestamp, 1)
		out = append(out, destination.PartitionField{Column: resolve(col), Source: col, Args: parts[1:]})
	}
	return out, nil
}
