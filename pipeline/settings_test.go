package pipeline

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// fieldList is a schema's fields as name → type text, in order, with nullability.
func fieldList(schema *arrow.Schema) [][3]any {
	result := make([][3]any, 0, schema.NumFields())
	for _, schemaField := range schema.Fields() {
		result = append(result, [3]any{schemaField.Name, schemaField.Type.String(), schemaField.Nullable})
	}
	return result
}

func TestTableSettingsNormalized(t *testing.T) {
	appendMode := true
	updateType := string(types.UpdateTypePosition)
	stream := testStream("orders", map[string]types.DataType{
		"Name":       types.String,
		"age":        types.Int32,
		"Created At": types.TimestampNano,
		"price":      types.DecimalOf(10, 2),
		"uuid":       types.FixedBinaryOf(16),
		"tags":       types.Array,
		"blob":       types.Binary,
	}, withPartition(`/{ "Created At" , day}/{now(), hour}`))
	stream.StreamMetadata.DestinationDatabase = "Sales DB"
	stream.StreamMetadata.DestinationTable = "orders_v2"
	stream.StreamMetadata.AppendMode = &appendMode
	stream.StreamMetadata.UpdateType = &updateType
	stream.StreamMetadata.DedupKeys = []string{"Name"}

	got, err := tableSettings(stream)
	require.NoError(t, err)
	assert.Equal(t, destination.TableRef{Key: "db.orders", DestinationDatabase: "sales_db", SourceNamespace: "db", DestinationTableName: "orders_v2"}, got.Ref)
	assert.False(t, got.Raw)
	assert.True(t, got.Append)
	assert.Equal(t, types.UpdateTypePosition, got.UpdateType)
	assert.False(t, got.UnmatchedUpdateAsInsert, "append mode never upserts")
	assert.Equal(t, `/{ "Created At" , day}/{now(), hour}`, got.PartitionRegex)
	assert.Equal(t, []destination.PartitionField{
		{Column: "created_at", Source: "Created At", Args: []string{"day"}},
		{Column: constants.OlakeTimestamp, Source: constants.OlakeTimestamp, Args: []string{"hour"}},
	}, got.Partition)
	assert.Equal(t, [][3]any{
		{constants.CdcTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OlakeID, "utf8", true},
		{constants.OlakeTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OpType, "utf8", true},
		{"age", "int32", true},
		{"blob", "binary", true},
		{"created_at", "timestamp[us, tz=UTC]", true},
		{"name", "utf8", true},
		{"price", "decimal(10, 2)", true},
		{"tags", "utf8", true},
		{"uuid", "fixed_size_binary[16]", true},
	}, fieldList(got.Schema))
	for _, schemaField := range got.Schema.Fields() {
		assert.False(t, schemaField.HasMetadata(), "no field IDs before the engine opens the table")
	}
	assert.Equal(t, "created_at", got.ResolveColumn("Created At"))
	assert.Equal(t, constants.OlakeID, got.ResolveColumn(constants.OlakeID))
}

func TestTableSettingsUpsertAndDefaults(t *testing.T) {
	stream := testStream("plain", map[string]types.DataType{"id": types.Int64})
	stream.Stream.DestinationDatabase = "" // discover sets one; a stream without one is possible
	stream.StreamMetadata.DedupKeys = []string{"id"}
	got, err := tableSettings(stream)
	require.NoError(t, err)
	assert.Equal(t, destination.TableRef{Key: "db.plain", SourceNamespace: "db", DestinationTableName: "plain"}, got.Ref,
		"no database override: the engine picks its default")
	assert.False(t, got.Append)
	assert.True(t, got.UnmatchedUpdateAsInsert)
	assert.Equal(t, types.UpdateTypeEquality, got.UpdateType)
	assert.Empty(t, got.Partition)
}

func TestTableSettingsSourceColumnNames(t *testing.T) {
	stream := testStream("src", map[string]types.DataType{"Mixed Case": types.Int64})
	stream.StreamMetadata.UseSourceColumnNames = true
	got, err := tableSettings(stream)
	require.NoError(t, err)
	assert.Len(t, got.Schema.FieldIndices("Mixed Case"), 1)
	assert.Equal(t, "Mixed Case", got.ResolveColumn("Mixed Case"))
}

// A column the source adds after discover follows the stream's setting, also when no discovered
// column shows which one it is: id and val are named the same either way.
func TestTableSettingsResolvesColumnAddedAfterDiscover(t *testing.T) {
	for keepSourceNames, want := range map[bool]string{true: "NewCol", false: "newcol"} {
		stream := testStream("added", map[string]types.DataType{"id": types.Int64, "val": types.String})
		stream.StreamMetadata.UseSourceColumnNames = keepSourceNames
		got, err := tableSettings(stream)
		require.NoError(t, err)
		assert.Equal(t, want, got.ResolveColumn("NewCol"), "use_source_column_names=%t", keepSourceNames)
	}
}

func TestTableSettingsSelectedColumns(t *testing.T) {
	stream := testStream("sel", map[string]types.DataType{"a": types.Int64, "b": types.String, "c": types.Bool},
		withPartition("/{c, identity}"))
	stream.StreamMetadata.SelectedColumns = &types.SelectedColumns{Columns: []string{"a"}}
	got, err := tableSettings(stream)
	require.NoError(t, err)
	names := []string{}
	for _, schemaField := range got.Schema.Fields() {
		names = append(names, schemaField.Name)
	}
	assert.Equal(t, []string{constants.CdcTimestamp, constants.OlakeID, constants.OlakeTimestamp, constants.OpType, "a"},
		names, "unselected columns are left out; OLake columns are always kept")

	// Raw: a partition column the user didn't select is left out too.
	raw := testStream("selraw", map[string]types.DataType{"a": types.Int64, "c": types.Bool},
		withRaw(), withPartition("/{c, identity}/{a, identity}"))
	raw.StreamMetadata.SelectedColumns = &types.SelectedColumns{Columns: []string{"a"}}
	got, err = tableSettings(raw)
	require.NoError(t, err)
	assert.Equal(t, [][3]any{
		{constants.CdcTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OlakeID, "utf8", true},
		{constants.OlakeTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OpType, "utf8", true},
		{"a", "int64", true},
		{constants.StringifiedData, "utf8", true},
	}, fieldList(got.Schema))
}

func TestTableSettingsRaw(t *testing.T) {
	stream := testStream("raw", map[string]types.DataType{
		"Region":  types.String,
		"day":     types.TimestampMilli,
		"payload": types.Object,
		"data":    types.String, // a source column named data: the raw layout's data is the row
	}, withRaw(), withPartition("/{Region, identity}/{day, day}/{now(), day}"))
	got, err := tableSettings(stream)
	require.NoError(t, err)
	assert.True(t, got.Raw)
	assert.Equal(t, [][3]any{
		{constants.CdcTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OlakeID, "utf8", true},
		{constants.OlakeTimestamp, "timestamp[us, tz=UTC]", true},
		{constants.OpType, "utf8", true},
		{"day", "timestamp[us, tz=UTC]", true},
		{"region", "utf8", true},
		{constants.StringifiedData, "utf8", true},
	}, fieldList(got.Schema))
	assert.Equal(t, []destination.PartitionField{
		{Column: "region", Source: "Region", Args: []string{"identity"}},
		{Column: "day", Source: "day", Args: []string{"day"}},
		{Column: constants.OlakeTimestamp, Source: constants.OlakeTimestamp, Args: []string{"day"}},
	}, got.Partition)
}

// With normalization off, a partition on data or on a column the catalog lacks is refused before
// anything is written: the layout is fixed from the catalog, so the value exists only inside data.
func TestTableSettingsRawPartitionChecks(t *testing.T) {
	columns := map[string]types.DataType{"Region": types.String, "data": types.String}
	for _, testCase := range []struct{ regex, err string }{
		{"/{Status,null_Status,}", `partition column "Status" is not in the catalog`},
		{"/{Region, identity}/{missing, identity}", `partition column "missing" is not in the catalog`},
		{"/{data, identity}", `partition column "data" is the data column`},
		{"/{Data,,}", `partition column "Data" is the data column`},
	} {
		_, err := tableSettings(testStream("rawcheck", columns, withRaw(), withPartition(testCase.regex)))
		require.ErrorIs(t, err, constants.ErrNonRetryable, testCase.regex)
		assert.ErrorContains(t, err, testCase.err, testCase.regex)
	}

	unselected := testStream("rawcheck", columns, withRaw(), withPartition("/{Region, identity}"))
	unselected.StreamMetadata.SelectedColumns = &types.SelectedColumns{Columns: []string{"data"}}
	_, err := tableSettings(unselected)
	require.NoError(t, err, "a catalog column the user didn't select passes, as today")

	_, err = tableSettings(testStream("normalized", columns, withPartition("/{Status,null_Status,}")))
	require.NoError(t, err, "normalization on: a new column is added when it arrives")
}

func TestPartitionFields(t *testing.T) {
	resolve := testStream("p", nil).ResolveColumnName
	cases := []struct {
		regex string
		want  []destination.PartitionField
	}{
		{"", nil},
		{"/plain/path", nil},
		{"/{id, bucket[16]}", []destination.PartitionField{{Column: "id", Source: "id", Args: []string{"bucket[16]"}}}},
		// Parquet's grammar: column, default, granularity; quotes and spaces trimmed.
		{`/{"Event Time", 'unknown', day}/year={now(),year}`, []destination.PartitionField{
			{Column: "event_time", Source: "Event Time", Args: []string{"unknown", "day"}},
			{Column: constants.OlakeTimestamp, Source: constants.OlakeTimestamp, Args: []string{"year"}},
		}},
		{"/{col}", []destination.PartitionField{{Column: "col", Source: "col", Args: []string{}}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.regex, func(t *testing.T) {
			got, err := partitionFields(testCase.regex, resolve)
			require.NoError(t, err)
			assert.Equal(t, testCase.want, got)
		})
	}
}

func TestDestinationDatabaseOverride(t *testing.T) {
	stream := testStream("db", nil)
	assert.Equal(t, stream.GetDestinationDatabase(nil), destinationDatabaseOverride(stream), "discover's database")
	stream.Stream.DestinationDatabase = ""
	assert.Empty(t, destinationDatabaseOverride(stream))
	stream.Stream.DestinationDatabase = "From Discover"
	assert.Equal(t, "from_discover", destinationDatabaseOverride(stream))
	stream.StreamMetadata.DestinationDatabase = "user:choice"
	assert.Equal(t, "user_choice", destinationDatabaseOverride(stream), "the user's setting wins, reformatted")
}

func TestDiscoveredColumnsCollision(t *testing.T) {
	stream := testStream("dup", map[string]types.DataType{"A B": types.Int64, "a_b": types.String, "a-b": types.Bool})
	cols := discoveredColumns(stream.Schema(), stream.ResolveColumnName)
	var got []column
	for _, discovered := range cols {
		if discovered.columnName == "a_b" {
			got = append(got, discovered)
		}
	}
	require.Len(t, got, 1)
	assert.Equal(t, "A B", got[0].source, "the source column that sorts first keeps the name")
	assert.Nil(t, discoveredColumns(nil, stream.ResolveColumnName))
}

func TestArrowTypeMatchesToday(t *testing.T) {
	all := []types.DataType{
		types.Null, types.Int32, types.Int64, types.Float32, types.Float64, types.String, types.Bool,
		types.Object, types.Array, types.Unknown, types.Timestamp, types.TimestampMilli,
		types.TimestampMicro, types.TimestampNano, types.Date, types.DateTime, types.Binary,
		types.DecimalOf(10, 2), types.DecimalOf(38, 9), types.DecimalOf(1, 0), types.FixedBinaryOf(16), types.FixedBinaryOf(1),
	}
	for _, dataType := range all {
		t.Run(string(dataType), func(t *testing.T) {
			want := todayArrowType(dataType.ToIceberg())
			assert.Truef(t, arrow.TypeEqual(want, destination.ArrowType(dataType)), "today %s, v2 %s", want, destination.ArrowType(dataType))
		})
	}
}

func TestOlakeTypeRoundTrip(t *testing.T) {
	for _, dataType := range []types.DataType{
		types.Bool, types.Int32, types.Int64, types.Float32, types.Float64, types.String, types.Binary,
		types.TimestampMicro, types.Date, types.DateTime, types.DecimalOf(10, 2), types.FixedBinaryOf(16),
	} {
		assert.Equal(t, dataType, destination.OlakeType(destination.ArrowType(dataType)), "%s", dataType)
	}
	for _, dataType := range []types.DataType{types.Timestamp, types.TimestampMilli, types.TimestampNano} {
		assert.Equal(t, types.TimestampMicro, destination.OlakeType(destination.ArrowType(dataType)), "%s reads back as µs", dataType)
	}
	for _, dataType := range []types.DataType{types.Object, types.Array, types.Null, types.Unknown} {
		assert.Equal(t, types.String, destination.OlakeType(destination.ArrowType(dataType)), "%s travels as string", dataType)
	}
	assert.Equal(t, types.Unknown, destination.OlakeType(arrow.BinaryTypes.LargeString))
	assert.Equal(t, types.Date, destination.OlakeType(arrow.FixedWidthTypes.Date32))
	assert.Equal(t, types.DateTime, destination.OlakeType(&arrow.TimestampType{Unit: arrow.Nanosecond}),
		"a timestamp without zone is a date-time")
}

func TestColumnsFits(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "i", Type: destination.ArrowType(types.Int32)},
		{Name: "l", Type: destination.ArrowType(types.Int64)},
		{Name: "f", Type: destination.ArrowType(types.Float32)},
		{Name: "d", Type: destination.ArrowType(types.Float64)},
		{Name: "s", Type: destination.ArrowType(types.String)},
		{Name: "b", Type: destination.ArrowType(types.Bool)},
		{Name: "ts", Type: destination.ArrowType(types.TimestampMicro)},
		{Name: "dec", Type: destination.ArrowType(types.DecimalOf(10, 2))},
		{Name: "fix", Type: destination.ArrowType(types.FixedBinaryOf(4))},
		{Name: "bin", Type: destination.ArrowType(types.Binary)},
		{Name: "odd", Type: arrow.BinaryTypes.LargeString}, // a column created outside OLake
		// timestamp columns created outside OLake: timestamp_ns, timestamptz_ns, timestamp
		{Name: "ts_ns", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}},
		{Name: "tstz_ns", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}},
		{Name: "ts_local", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
		{Name: "day", Type: destination.ArrowType(types.Date)},
		{Name: "i", Type: destination.ArrowType(types.String)}, // a duplicate name keeps the first
	}, nil)
	cols := newColumns(schema)
	cases := []struct {
		columnName string
		valueType  types.DataType
		want       bool
	}{
		{"i", types.Int32, true},
		{"i", types.Int64, false},
		{"l", types.Int32, true},
		{"l", types.Float64, false},
		{"f", types.Float32, true},
		{"f", types.Float64, false},
		{"d", types.Float32, true},
		{"d", types.Int64, true},
		{"s", types.Int64, true},
		{"s", types.Bool, true},
		{"s", types.TimestampNano, true},
		{"b", types.Bool, true},
		{"b", types.Int32, false},
		{"ts", types.TimestampNano, true},
		{"ts", types.Timestamp, true},
		{"ts", types.String, false},
		{"dec", types.DecimalOf(10, 2), true},
		{"dec", types.DecimalOf(12, 2), false},
		{"fix", types.Binary, true},
		{"fix", types.FixedBinaryOf(4), true},
		{"bin", types.Binary, true},
		{"bin", types.String, true}, // a string's bytes (typeutils.ReformatBytes)
		{"odd", types.String, false},
		{"ts_ns", types.TimestampNano, true}, // every precision fits every timestamp column
		{"ts_ns", types.Timestamp, true},
		{"tstz_ns", types.TimestampNano, true},
		{"tstz_ns", types.TimestampMilli, true},
		{"ts_local", types.TimestampNano, true},
		{"ts_ns", types.String, false},
		{"ts_ns", types.Int64, false},
		// a date column takes only dates: Iceberg can't widen it to a timestamp
		{"day", types.Date, true},
		{"day", types.DateTime, false},
		{"day", types.TimestampMicro, false},
		{"ts", types.Date, true}, // a timestamptz column of an older sync
		{"ts", types.DateTime, true},
		{"ts_local", types.Date, true},
		{"ts_local", types.DateTime, true},
		{"s", types.Date, true},
	}
	for _, testCase := range cases {
		index, ok := cols.index[testCase.columnName]
		require.True(t, ok)
		assert.Equalf(t, testCase.want, cols.fits(index, testCase.valueType), "%s into %s column", testCase.valueType, testCase.columnName)
	}
	assert.Equal(t, 0, cols.index["i"])
}
