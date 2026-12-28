package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
)

// icebergTypes are the Iceberg types the engine reads and writes, with their Arrow type.
var icebergTypes = []struct {
	name string
	t    arrow.DataType
}{
	{"boolean", arrow.FixedWidthTypes.Boolean},
	{"int", arrow.PrimitiveTypes.Int32},
	{"long", arrow.PrimitiveTypes.Int64},
	{"float", arrow.PrimitiveTypes.Float32},
	{"double", arrow.PrimitiveTypes.Float64},
	{"string", arrow.BinaryTypes.String},
	{"binary", arrow.BinaryTypes.Binary},
	{"timestamptz", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{"timestamp", &arrow.TimestampType{Unit: arrow.Microsecond}},
	{"timestamptz_ns", &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}},
	{"timestamp_ns", &arrow.TimestampType{Unit: arrow.Nanosecond}},
	{"date", arrow.FixedWidthTypes.Date32},
	{"time", arrow.FixedWidthTypes.Time64us},
	{"uuid", extensions.NewUUIDType()},
	{"fixed[1]", &arrow.FixedSizeBinaryType{ByteWidth: 1}},
	{"fixed[16]", &arrow.FixedSizeBinaryType{ByteWidth: 16}},
	{"decimal(1, 0)", &arrow.Decimal128Type{Precision: 1, Scale: 0}},
	{"decimal(9, 2)", &arrow.Decimal128Type{Precision: 9, Scale: 2}},
	{"decimal(18, 18)", &arrow.Decimal128Type{Precision: 18, Scale: 18}},
	{"decimal(38, 10)", &arrow.Decimal128Type{Precision: 38, Scale: 10}},
}

func TestArrowTypeOf(t *testing.T) {
	for _, c := range icebergTypes {
		got, err := arrowTypeOf(c.name)
		require.NoError(t, err, c.name)
		assert.True(t, arrow.TypeEqual(c.t, got), "%s: got %s, want %s", c.name, got, c.t)
		back, err := icebergTypeOf(got)
		require.NoError(t, err, c.name)
		assert.Equal(t, c.name, back, "round trip")
	}
	for _, refused := range []string{
		"", "variant", "unknown", "geometry", "geography", "struct<1: a: int>", "list<int>",
		"map<string, int>", "decimal(39, 0)", "decimal(5, 6)", "fixed[0]", "fixed[x]", "Long", "timestamp_ms",
	} {
		_, err := arrowTypeOf(refused)
		assert.Error(t, err, "%q", refused)
	}
	for _, refused := range []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint32, arrow.BinaryTypes.LargeString,
		arrow.BinaryTypes.LargeBinary, arrow.FixedWidthTypes.Time64ns, arrow.FixedWidthTypes.Time32ms,
		arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Date64,
		&arrow.Decimal256Type{Precision: 40, Scale: 0}, arrow.ListOf(arrow.PrimitiveTypes.Int32),
		arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32}), arrow.Null,
	} {
		_, err := icebergTypeOf(refused)
		assert.Error(t, err, "%s", refused)
	}
}

// allTypesSchema is a table with one column of every Iceberg type the engine handles, field IDs
// that are not column positions, and some columns required.
func allTypesSchema() *proto.IcebergSchema {
	s := &proto.IcebergSchema{SchemaId: 4, IdentifierFieldIds: []int32{100}}
	for i, c := range icebergTypes {
		s.Fields = append(s.Fields, &proto.IcebergField{
			Id:       int32(100 + 3*i), // #nosec G115 -- a few dozen columns
			Name:     "c_" + strconv.Itoa(i),
			Type:     c.name,
			Required: i%3 == 0,
		})
	}
	return s
}

func TestArrowSchemaWithIDs(t *testing.T) {
	ice := allTypesSchema()
	s, err := publishedSchema(ice)
	require.NoError(t, err)
	require.Equal(t, len(ice.Fields), s.NumFields())
	for i, f := range s.Fields() {
		want := ice.Fields[i]
		assert.Equal(t, want.Name, f.Name, "table column order")
		assert.True(t, arrow.TypeEqual(icebergTypes[i].t, f.Type), f.Name)
		assert.Equal(t, !want.Required, f.Nullable, f.Name)
		id, ok := fieldID(f)
		require.True(t, ok, f.Name)
		assert.Equal(t, int(want.Id), id, f.Name)
		raw, _ := f.Metadata.GetValue("PARQUET:field_id")
		assert.Equal(t, strconv.Itoa(int(want.Id)), raw)
	}

	empty, err := publishedSchema(&proto.IcebergSchema{})
	require.NoError(t, err)
	assert.Zero(t, empty.NumFields())

	for _, c := range []struct {
		name   string
		schema *proto.IcebergSchema
		err    string
	}{
		{"nil", nil, "no iceberg schema"},
		{"no field ID", &proto.IcebergSchema{Fields: []*proto.IcebergField{{Name: "a", Type: "int"}}}, `"a" has no field ID`},
		{"negative field ID", &proto.IcebergSchema{Fields: []*proto.IcebergField{{Id: -1, Name: "a", Type: "int"}}}, `"a" has no field ID`},
		{"nested", &proto.IcebergSchema{Fields: []*proto.IcebergField{{Id: 1, Name: "s", Type: "struct<2: x: int>",
			Fields: []*proto.IcebergField{{Id: 2, Name: "x", Type: "int"}}}}}, "nested type"},
		{"unsupported", &proto.IcebergSchema{Fields: []*proto.IcebergField{{Id: 1, Name: "v", Type: "variant"}}}, `column "v": iceberg type "variant"`},
	} {
		_, err := publishedSchema(c.schema)
		assert.ErrorContains(t, err, c.err, c.name)
	}
}

// TestIcebergSchemaJSON checks the JSON form against Iceberg's (spec appendix C) and that it reads
// back to the same Arrow schema.
func TestIcebergSchemaJSON(t *testing.T) {
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "_olake_id", Type: "string", Required: true},
		{Id: 2, Name: "amount", Type: "decimal(10, 2)"},
		{Id: 5, Name: "at", Type: "timestamptz"},
		{Id: 3, Name: "raw", Type: "fixed[16]"},
	}})
	require.NoError(t, err)
	js, err := icebergSchemaJSON(s, 7, []int32{1, 99})
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"type": "struct",
		"schema-id": 7,
		"identifier-field-ids": [1],
		"fields": [
			{"id": 1, "name": "_olake_id", "required": true, "type": "string"},
			{"id": 2, "name": "amount", "required": false, "type": "decimal(10, 2)"},
			{"id": 5, "name": "at", "required": false, "type": "timestamptz"},
			{"id": 3, "name": "raw", "required": false, "type": "fixed[16]"}
		]
	}`, js)

	noIDs, err := icebergSchemaJSON(s, 0, nil)
	require.NoError(t, err)
	assert.NotContains(t, noIDs, "identifier-field-ids")

	t.Run("round trip of every type", func(t *testing.T) {
		ice := allTypesSchema()
		s, err := publishedSchema(ice)
		require.NoError(t, err)
		js, err := icebergSchemaJSON(s, ice.SchemaId, ice.IdentifierFieldIds)
		require.NoError(t, err)
		var parsed schemaJSON
		require.NoError(t, json.Unmarshal([]byte(js), &parsed))
		back := &proto.IcebergSchema{SchemaId: parsed.SchemaID, IdentifierFieldIds: parsed.IdentifierFieldIDs}
		for _, f := range parsed.Fields {
			back.Fields = append(back.Fields, &proto.IcebergField{
				Id: int32(f.ID), Name: f.Name, Type: f.Type, Required: f.Required, // #nosec G115 -- IDs below 200
			})
		}
		again, err := publishedSchema(back)
		require.NoError(t, err)
		assert.True(t, s.Equal(again), "got %s, want %s", again, s)
		assert.Equal(t, ice.IdentifierFieldIds, back.IdentifierFieldIds)
		assert.Equal(t, ice.SchemaId, back.SchemaId)
	})
	t.Run("errors", func(t *testing.T) {
		_, err := icebergSchemaJSON(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, nil), 0, nil)
		assert.ErrorContains(t, err, `"a" has no field ID`)
		_, err = icebergSchemaJSON(arrow.NewSchema([]arrow.Field{fieldWithID("a", arrow.PrimitiveTypes.Int8, true, 1)}, nil), 0, nil)
		assert.ErrorContains(t, err, `column "a"`)
	})
}

func TestFieldID(t *testing.T) {
	withMeta := func(v string) arrow.Field {
		return arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32,
			Metadata: arrow.NewMetadata([]string{filewriter.FieldIDKey}, []string{v})}
	}
	id, ok := fieldID(fieldWithID("a", arrow.PrimitiveTypes.Int32, true, 42))
	assert.True(t, ok)
	assert.Equal(t, 42, id)
	id, ok = fieldID(withMeta(strconv.Itoa(math.MaxInt32)))
	assert.True(t, ok)
	assert.Equal(t, math.MaxInt32, id)

	for _, bad := range []string{"", "x", "0", "-3", "2147483648", "1.5"} {
		_, ok := fieldID(withMeta(bad))
		assert.False(t, ok, "%q", bad)
	}
	_, ok = fieldID(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32})
	assert.False(t, ok)

	f := fieldWithID("a", arrow.BinaryTypes.String, false, 9)
	assert.Equal(t, "a", f.Name)
	assert.False(t, f.Nullable)
	assert.Equal(t, arrow.BinaryTypes.String, f.Type)
}

// changesTable is the table the changes tests propose against.
func changesTable(t *testing.T) *arrow.Schema {
	t.Helper()
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "_olake_id", Type: "string", Required: true},
		{Id: 2, Name: "id", Type: "long", Required: true},
		{Id: 3, Name: "n", Type: "int"},
		{Id: 4, Name: "f", Type: "float"},
		{Id: 5, Name: "d", Type: "decimal(10, 2)"},
		{Id: 6, Name: "s", Type: "string"},
		{Id: 7, Name: "ts", Type: "timestamptz"},
		{Id: 8, Name: "b", Type: "boolean"},
		{Id: 9, Name: "dt", Type: "date"},
		{Id: 10, Name: "u", Type: "uuid"},
		{Id: 11, Name: "bin", Type: "binary"},
		{Id: 12, Name: "fx", Type: "fixed[16]"},
		{Id: 13, Name: "dbl", Type: "double"},
		{Id: 14, Name: "ntz", Type: "timestamp"},
	}})
	require.NoError(t, err)
	return s
}

func proposed(name, iceType string) arrow.Field {
	dt, err := arrowTypeOf(iceType)
	if err != nil {
		panic(err)
	}
	return arrow.Field{Name: name, Type: dt, Nullable: true}
}

// TestChangesTypeRules checks one proposed column against each table column type: nothing to do,
// a widening, or an error the table can't take.
func TestChangesTypeRules(t *testing.T) {
	table := changesTable(t)
	const (
		none     = "nothing"
		conflict = "conflict"
	)
	cases := []struct {
		column, proposed string
		want             string // none, conflict or the type the column widens to
	}{
		// Same type.
		{"id", "long", none}, {"n", "int", none}, {"s", "string", none}, {"dt", "date", none},
		{"u", "uuid", none}, {"fx", "fixed[16]", none}, {"ntz", "timestamp", none}, {"d", "decimal(10, 2)", none},
		// Iceberg promotions.
		{"n", "long", "long"}, {"f", "double", "double"}, {"d", "decimal(12, 2)", "decimal(12, 2)"},
		{"d", "decimal(38, 2)", "decimal(38, 2)"},
		// Neither type holds the other: the column widens to one that holds both.
		{"f", "boolean", "double"}, {"f", "int", "double"}, {"f", "long", "double"}, {"f", "decimal(10, 2)", "double"},
		{"d", "decimal(10, 0)", "decimal(12, 2)"},
		// The table already holds the proposed type.
		{"id", "int", none}, {"id", "boolean", none}, {"dbl", "float", none}, {"dbl", "long", none},
		{"dbl", "int", none}, {"s", "long", none}, {"s", "double", none}, {"s", "boolean", none},
		{"s", "timestamptz", none}, {"bin", "string", none}, {"bin", "fixed[16]", none}, {"bin", "long", none},
		{"fx", "binary", none}, {"d", "decimal(8, 2)", none}, {"d", "decimal(9, 1)", none},
		{"dbl", "decimal(10, 2)", none}, {"bin", "timestamptz", none},
		// A timestamp of another unit fits (convert writes it in the column's unit).
		{"ts", "timestamp", none}, {"ts", "timestamptz_ns", none}, {"ntz", "timestamp_ns", none},
		{"ts", "date", none}, {"ntz", "date", none},
		// A column without zone holds wall clocks, not instants.
		{"ntz", "timestamptz", conflict}, {"ntz", "timestamptz_ns", conflict},
		// Anything else.
		{"id", "string", conflict}, {"id", "double", conflict}, {"n", "double", conflict}, {"n", "string", conflict},
		{"b", "int", conflict}, {"b", "string", conflict}, {"ts", "long", conflict}, {"ts", "string", conflict},
		{"s", "binary", conflict}, {"s", "fixed[16]", conflict}, {"d", "decimal(12, 3)", conflict},
		{"d", "long", conflict}, {"d", "double", conflict},
		{"dt", "timestamptz", conflict}, {"u", "string", conflict}, {"fx", "fixed[8]", conflict},
		{"fx", "string", conflict}, {"_olake_id", "binary", conflict},
	}
	for _, c := range cases {
		t.Run(c.column+"<-"+c.proposed, func(t *testing.T) {
			p := proposed(c.column, c.proposed)
			need, err := changes(table, []arrow.Field{p})
			switch c.want {
			case none:
				require.NoError(t, err)
				assert.Empty(t, need)
			case conflict:
				require.Error(t, err)
				assert.Contains(t, err.Error(), `column "`+c.column+`"`)
				assert.Nil(t, need)
			default:
				require.NoError(t, err)
				require.Len(t, need, 1)
				cur, _ := table.FieldsByName(c.column)
				want := cur[0]
				want.Type = iceType(t, c.want)
				assert.True(t, want.Equal(need[0]), "got %s, want %s", need[0], want)
				id, ok := fieldID(need[0])
				assert.True(t, ok, "a widened column keeps its field ID")
				curID, _ := fieldID(cur[0])
				assert.Equal(t, curID, id)
			}
		})
	}
	t.Run("a proposed type OLake doesn't write", func(t *testing.T) {
		_, err := changes(table, []arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int8}})
		assert.Error(t, err)
	})
}

// TestChangesNanosecondColumns: a nanosecond column made outside OLake keeps its unit, and takes a
// timestamp with zone only when it has one.
func TestChangesNanosecondColumns(t *testing.T) {
	for _, c := range []struct {
		column, proposed string
		taken            bool
	}{
		{"timestamptz_ns", "timestamptz", true}, {"timestamptz_ns", "timestamp", true},
		{"timestamp_ns", "timestamp", true}, {"timestamp_ns", "timestamptz", false},
	} {
		t.Run(c.column+"<-"+c.proposed, func(t *testing.T) {
			table := arrow.NewSchema([]arrow.Field{fieldWithID("at", iceType(t, c.column), true, 1)}, nil)
			need, err := changes(table, []arrow.Field{{Name: "at", Type: iceType(t, c.proposed), Nullable: true}})
			assert.Empty(t, need)
			if c.taken {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, `column "at"`)
			}
		})
	}
}

func TestChangesNewColumns(t *testing.T) {
	table := changesTable(t)
	creatable := []string{"boolean", "int", "long", "float", "double", "string", "binary", "timestamptz", "fixed[4]", "decimal(20, 5)"}
	for _, typ := range creatable {
		need, err := changes(table, []arrow.Field{{Name: "new", Type: iceType(t, typ), Nullable: false,
			Metadata: arrow.NewMetadata([]string{filewriter.FieldIDKey}, []string{"77"})}})
		require.NoError(t, err, typ)
		require.Len(t, need, 1)
		// Added optional, without a field ID: Iceberg assigns it.
		assert.True(t, arrow.Field{Name: "new", Type: iceType(t, typ), Nullable: true}.Equal(need[0]), typ)
		_, hasID := fieldID(need[0])
		assert.False(t, hasID)
	}
}

// TestChangesMany checks a proposal of many columns: what it needs, in proposed order, and that
// one conflict fails it whole.
func TestChangesMany(t *testing.T) {
	table := changesTable(t)
	all := []arrow.Field{
		proposed("z_new", "string"),
		proposed("id", "int"),
		proposed("f", "double"),
		proposed("s", "long"),
		proposed("a_new", "decimal(12, 2)"),
		proposed("n", "long"),
	}
	need, err := changes(table, all)
	require.NoError(t, err)
	var names []string
	for _, f := range need {
		names = append(names, f.Name)
	}
	assert.Equal(t, []string{"z_new", "f", "a_new", "n"}, names)
	assert.True(t, arrow.TypeEqual(arrow.PrimitiveTypes.Float64, need[1].Type))
	assert.True(t, arrow.TypeEqual(arrow.PrimitiveTypes.Int64, need[3].Type))

	// Proposing exactly the table needs nothing.
	need, err = changes(table, table.Fields())
	require.NoError(t, err)
	assert.Empty(t, need)
	need, err = changes(table, nil)
	require.NoError(t, err)
	assert.Empty(t, need)

	need, err = changes(table, append(all, proposed("ts", "long")))
	assert.Nil(t, need)
	assert.ErrorContains(t, err, `column "ts"`)

	_, err = changes(table, []arrow.Field{{Type: arrow.PrimitiveTypes.Int32}})
	assert.ErrorContains(t, err, "no name")
}

func TestDeleteSchemas(t *testing.T) {
	require.Equal(t, 2, positionDeleteSchema.NumFields())
	for i, want := range []struct {
		name string
		t    arrow.DataType
		id   int
	}{
		{"file_path", arrow.BinaryTypes.String, 2147483546},
		{"pos", arrow.PrimitiveTypes.Int64, 2147483545},
	} {
		f := positionDeleteSchema.Field(i)
		assert.Equal(t, want.name, f.Name)
		assert.True(t, arrow.TypeEqual(want.t, f.Type))
		assert.False(t, f.Nullable)
		id, ok := fieldID(f)
		assert.True(t, ok)
		assert.Equal(t, want.id, id)
	}

	table := changesTable(t)
	eq, err := equalityDeleteSchema(table)
	require.NoError(t, err)
	require.Equal(t, 1, eq.NumFields())
	f := eq.Field(0)
	assert.Equal(t, "_olake_id", f.Name)
	assert.False(t, f.Nullable)
	id, _ := fieldID(f)
	assert.Equal(t, 1, id)

	_, err = equalityDeleteSchema(arrow.NewSchema([]arrow.Field{fieldWithID("id", arrow.PrimitiveTypes.Int64, false, 1)}, nil))
	assert.ErrorContains(t, err, "_olake_id not found")
	_, err = equalityDeleteSchema(arrow.NewSchema([]arrow.Field{{Name: "_olake_id", Type: arrow.BinaryTypes.String}}, nil))
	assert.ErrorContains(t, err, "_olake_id has no field ID")
}

func TestParquetSchema(t *testing.T) {
	s, err := publishedSchema(allTypesSchema())
	require.NoError(t, err)
	pq, err := filewriter.ParquetSchema(s, false)
	require.NoError(t, err)
	assert.Equal(t, "table", pq.Root().Name())
	assert.Equal(t, parquet.Repetitions.Required, pq.Root().RepetitionType())
	require.Equal(t, s.NumFields(), pq.NumColumns())

	type want struct {
		physical parquet.Type
		logical  schema.LogicalType
		length   int
	}
	none := schema.NoLogicalType{}
	wants := map[string]want{
		"boolean":         {parquet.Types.Boolean, none, -1},
		"int":             {parquet.Types.Int32, none, -1}, // no INT annotation, as Iceberg's writer
		"long":            {parquet.Types.Int64, none, -1},
		"float":           {parquet.Types.Float, none, -1},
		"double":          {parquet.Types.Double, none, -1},
		"string":          {parquet.Types.ByteArray, schema.StringLogicalType{}, -1},
		"binary":          {parquet.Types.ByteArray, none, -1},
		"timestamptz":     {parquet.Types.Int64, schema.NewTimestampLogicalType(true, schema.TimeUnitMicros), -1},
		"timestamp":       {parquet.Types.Int64, schema.NewTimestampLogicalType(false, schema.TimeUnitMicros), -1},
		"timestamptz_ns":  {parquet.Types.Int64, schema.NewTimestampLogicalType(true, schema.TimeUnitNanos), -1},
		"timestamp_ns":    {parquet.Types.Int64, schema.NewTimestampLogicalType(false, schema.TimeUnitNanos), -1},
		"date":            {parquet.Types.Int32, schema.DateLogicalType{}, -1},
		"time":            {parquet.Types.Int64, schema.NewTimeLogicalType(false, schema.TimeUnitMicros), -1},
		"uuid":            {parquet.Types.FixedLenByteArray, schema.UUIDLogicalType{}, 16},
		"fixed[1]":        {parquet.Types.FixedLenByteArray, none, 1},
		"fixed[16]":       {parquet.Types.FixedLenByteArray, none, 16},
		"decimal(1, 0)":   {parquet.Types.Int32, schema.NewDecimalLogicalType(1, 0), -1},
		"decimal(9, 2)":   {parquet.Types.Int32, schema.NewDecimalLogicalType(9, 2), -1},
		"decimal(18, 18)": {parquet.Types.Int64, schema.NewDecimalLogicalType(18, 18), -1},
		"decimal(38, 10)": {parquet.Types.FixedLenByteArray, schema.NewDecimalLogicalType(38, 10), 16},
	}
	for i, f := range s.Fields() {
		col := pq.Column(i)
		w, ok := wants[icebergTypes[i].name]
		require.True(t, ok, icebergTypes[i].name)
		assert.Equal(t, f.Name, col.Name())
		assert.Equal(t, w.physical, col.PhysicalType(), f.Name)
		assert.True(t, w.logical.Equals(col.LogicalType()), "%s: got %s, want %s", f.Name, col.LogicalType(), w.logical)
		if w.length > 0 {
			assert.Equal(t, w.length, col.TypeLength(), f.Name)
		}
		id, _ := fieldID(f)
		assert.Equal(t, int32(id), col.SchemaNode().FieldID(), f.Name) // #nosec G115 -- IDs below 200
		rep := parquet.Repetitions.Optional
		if !f.Nullable {
			rep = parquet.Repetitions.Required
		}
		assert.Equal(t, rep, col.SchemaNode().RepetitionType(), f.Name)
	}

	t.Run("delete file schemas", func(t *testing.T) {
		pos, err := filewriter.ParquetSchema(positionDeleteSchema, false)
		require.NoError(t, err)
		assert.Equal(t, int32(2147483546), pos.Column(0).SchemaNode().FieldID())
		assert.Equal(t, int32(2147483545), pos.Column(1).SchemaNode().FieldID())
	})
	t.Run("errors", func(t *testing.T) {
		for _, f := range []arrow.Field{
			fieldWithID("int8", arrow.PrimitiveTypes.Int8, true, 1),
			fieldWithID("time_ns", arrow.FixedWidthTypes.Time64ns, true, 1),
			fieldWithID("ts_ms", arrow.FixedWidthTypes.Timestamp_ms, true, 1),
			fieldWithID("fixed_0", &arrow.FixedSizeBinaryType{ByteWidth: 0}, true, 1),
			fieldWithID("list", arrow.ListOf(arrow.PrimitiveTypes.Int32), true, 1),
		} {
			_, err := filewriter.ParquetSchema(arrow.NewSchema([]arrow.Field{f}, nil), false)
			assert.ErrorContains(t, err, f.Name)
		}
	})
}

// TestParquetRoundTrip writes a record of every type through filewriter.ParquetSchema the way the
// writer does (file.NewParquetWriter, pqarrow.WriteArrowToColumn) and reads it back with pqarrow:
// the Arrow schema read back, field IDs included, and every value must match.
func TestParquetRoundTrip(t *testing.T) {
	mem := checkedMem(t)
	ice := allTypesSchema()
	s, err := publishedSchema(ice)
	require.NoError(t, err)
	at := time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC)
	samples := map[string][]any{
		"boolean":         {true, false, true},
		"int":             {int32(math.MinInt32), int32(0), int32(7)},
		"long":            {int64(math.MaxInt64), int64(-1), int64(0)},
		"float":           {float32(1.5), float32(-0.25), float32(0)},
		"double":          {2.5, -1e300, 0.0},
		"string":          {"日本語", "", "x"},
		"binary":          {[]byte{0, 1}, []byte{}, []byte{0xff}},
		"timestamptz":     {at, time.Time{}, time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)},
		"timestamp":       {at, time.Time{}, at},
		"timestamptz_ns":  {at.Add(999), at, at},
		"timestamp_ns":    {at.Add(1), at, at},
		"date":            {at, time.Time{}, at},
		"time":            {time.Duration(0), 23*time.Hour + 59*time.Minute, time.Microsecond},
		"uuid":            {"f79c3e09-677c-4bbd-a479-3f349cb785e7", "00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		"fixed[1]":        {[]byte{1}, []byte{0}, []byte{0xff}},
		"fixed[16]":       {bytes.Repeat([]byte{1}, 16), make([]byte, 16), bytes.Repeat([]byte{0xff}, 16)},
		"decimal(1, 0)":   {"-9", "0", "9"},
		"decimal(9, 2)":   {"-9999999.99", "0.01", "1234567.89"},
		"decimal(18, 18)": {"-0.999999999999999999", "0", "0.000000000000000001"},
		"decimal(38, 10)": {"-9999999999999999999999999999.9999999999", "0", "1.5"},
	}
	cols := make([][]any, s.NumFields())
	for i, f := range s.Fields() {
		vals := samples[icebergTypes[i].name]
		require.Len(t, vals, 3, icebergTypes[i].name)
		cols[i] = vals
		if f.Nullable {
			cols[i] = []any{vals[0], nil, vals[1], vals[2]}
		} else {
			cols[i] = []any{vals[0], vals[0], vals[1], vals[2]}
		}
	}
	rec := buildRecord(t, mem, s, cols...)
	defer rec.Release()

	var buf bytes.Buffer
	pq, err := filewriter.ParquetSchema(s, false)
	require.NoError(t, err)
	w := file.NewParquetWriter(&buf, pq.Root(), file.WithWriterProps(parquet.NewWriterProperties()))
	rgw, err := w.AppendBufferedRowGroupChecked()
	require.NoError(t, err)
	ctx := pqarrow.NewArrowWriteContext(context.Background(), nil)
	for c, f := range s.Fields() {
		cw, err := rgw.Column(c)
		require.NoError(t, err)
		var defLevels []int16
		if f.Nullable {
			defLevels = make([]int16, rec.NumRows())
			for i := range defLevels {
				if rec.Column(c).IsValid(i) {
					defLevels[i] = 1
				}
			}
		}
		require.NoError(t, pqarrow.WriteArrowToColumn(ctx, cw, rec.Column(c), defLevels, nil, f.Nullable), f.Name)
	}
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()

	require.Equal(t, s.NumFields(), tbl.Schema().NumFields())
	for c, want := range s.Fields() {
		got := tbl.Schema().Field(c)
		assert.Equal(t, want.Name, got.Name)
		assert.True(t, arrow.TypeEqual(want.Type, got.Type), "%s (%s): read back as %s", want.Name, icebergTypes[c].name, got.Type)
		assert.Equal(t, want.Nullable, got.Nullable, want.Name)
		gotID, _ := got.Metadata.GetValue(filewriter.FieldIDKey)
		wantID, _ := want.Metadata.GetValue(filewriter.FieldIDKey)
		assert.Equal(t, wantID, gotID, want.Name)

		chunks := tbl.Column(c).Data().Chunks()
		require.Len(t, chunks, 1)
		if arrow.TypeEqual(want.Type, got.Type) {
			assert.True(t, array.Equal(rec.Column(c), chunks[0]), "%s: got %s, want %s", want.Name, chunks[0], rec.Column(c))
		}
	}
}
