package filewriter

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/datazip-inc/olake/types"
)

type wantColumn struct {
	physical parquet.Type
	logical  string // LogicalType().String(); "" = no annotation
	length   int    // fixed length; 0 = not fixed
	required bool
}

func checkColumns(t *testing.T, sc *schema.Schema, want map[string]wantColumn) {
	t.Helper()
	if sc.NumColumns() != len(want) {
		t.Fatalf("%d columns, want %d", sc.NumColumns(), len(want))
	}
	for name, w := range want {
		j := sc.ColumnIndexByName(name)
		if j < 0 {
			t.Errorf("column %s missing", name)
			continue
		}
		col := sc.Column(j)
		if col.PhysicalType() != w.physical {
			t.Errorf("%s: physical %s, want %s", name, col.PhysicalType(), w.physical)
		}
		logical := ""
		if lt := col.LogicalType(); lt != nil && lt.IsValid() && !lt.IsNone() {
			logical = lt.String()
		}
		if logical != w.logical {
			t.Errorf("%s: logical %q, want %q", name, logical, w.logical)
		}
		if w.length > 0 && col.TypeLength() != w.length {
			t.Errorf("%s: length %d, want %d", name, col.TypeLength(), w.length)
		}
		if got := col.SchemaNode().RepetitionType() == parquet.Repetitions.Required; got != w.required {
			t.Errorf("%s: required %v, want %v", name, got, w.required)
		}
	}
}

func TestSchema(t *testing.T) {
	s := allTypes(true)
	sc, err := ParquetSchema(s, true)
	if err != nil {
		t.Fatal(err)
	}
	if sc.Root().Name() != "table" {
		t.Errorf("root %q", sc.Root().Name())
	}
	tsUTC := schema.NewTimestampLogicalType(true, schema.TimeUnitMicros).String()
	checkColumns(t, sc, map[string]wantColumn{
		"_olake_id": {physical: parquet.Types.ByteArray, logical: schema.StringLogicalType{}.String(), required: true},
		"b":         {physical: parquet.Types.Boolean},
		"i32":       {physical: parquet.Types.Int32, logical: schema.NewIntLogicalType(32, true).String()},
		"i64":       {physical: parquet.Types.Int64, logical: schema.NewIntLogicalType(64, true).String()},
		"f32":       {physical: parquet.Types.Float},
		"f64":       {physical: parquet.Types.Double},
		"s":         {physical: parquet.Types.ByteArray, logical: schema.StringLogicalType{}.String()},
		"bin":       {physical: parquet.Types.ByteArray},
		"fixed":     {physical: parquet.Types.FixedLenByteArray, length: 16},
		"ts":        {physical: parquet.Types.Int64, logical: tsUTC},
		"d":         {physical: parquet.Types.Int32, logical: schema.DateLogicalType{}.String()},
		"dec9":      {physical: parquet.Types.Int32, logical: schema.NewDecimalLogicalType(9, 2).String()},
		"dec18":     {physical: parquet.Types.Int64, logical: schema.NewDecimalLogicalType(18, 4).String()},
		"dec25":     {physical: parquet.Types.FixedLenByteArray, logical: schema.NewDecimalLogicalType(25, 0).String(), length: 11},
		"dec38":     {physical: parquet.Types.FixedLenByteArray, logical: schema.NewDecimalLogicalType(38, 10).String(), length: 16},
	})
	// Arrow order and the fields' IDs are kept.
	for i, f := range s.Fields() {
		if col := sc.Column(i); col.Name() != f.Name || int(col.SchemaNode().FieldID()) != i+1 {
			t.Errorf("column %d: %s with ID %d, want %s with ID %d", i, col.Name(), col.SchemaNode().FieldID(), f.Name, i+1)
		}
	}

	// Without a time zone a timestamp is not UTC-adjusted; without an ID a column has -1; with
	// JSONKey a string column is annotated JSON.
	other, err := ParquetSchema(arrow.NewSchema([]arrow.Field{
		{Name: "zeta", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "data", Type: arrow.BinaryTypes.String, Metadata: arrow.NewMetadata([]string{JSONKey}, []string{"true"})},
	}, nil), true)
	if err != nil {
		t.Fatal(err)
	}
	checkColumns(t, other, map[string]wantColumn{
		"zeta": {physical: parquet.Types.Int64, logical: schema.NewTimestampLogicalType(false, schema.TimeUnitMicros).String()},
		"data": {physical: parquet.Types.ByteArray, logical: schema.JSONLogicalType{}.String(), required: true},
	})
	for j := range other.NumColumns() {
		if id := other.Column(j).SchemaNode().FieldID(); id != -1 {
			t.Errorf("%s: field ID %d for a field without one", other.Column(j).Name(), id)
		}
	}
	if got := other.Column(0).Name(); got != "zeta" {
		t.Errorf("first column %s: the Arrow order is kept, not sorted", got)
	}
}

// Iceberg's files carry INT32 and INT64 without the INT annotation, as Iceberg's own writer does.
func TestSchemaIntsWithoutAnnotation(t *testing.T) {
	sc, err := ParquetSchema(allTypes(true), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"i32", "i64"} {
		lt := sc.Column(sc.ColumnIndexByName(name)).LogicalType()
		if lt != nil && lt.IsValid() && !lt.IsNone() {
			t.Errorf("%s: annotation %s, want none", name, lt)
		}
	}
}

func TestDecimalWidths(t *testing.T) {
	// pqarrow writes a wide decimal's bytes at its own width; the column must have that width.
	for p := int32(1); p <= 38; p++ {
		if got, want := types.DecimalBytes(p), pqarrow.DecimalSize(p); got != want {
			t.Errorf("precision %d: %d bytes, pqarrow writes %d", p, got, want)
		}
	}
	for p, want := range map[int32]parquet.Type{
		1: parquet.Types.Int32, 9: parquet.Types.Int32, 10: parquet.Types.Int64, 18: parquet.Types.Int64,
		19: parquet.Types.FixedLenByteArray, 38: parquet.Types.FixedLenByteArray,
	} {
		sc, err := ParquetSchema(arrow.NewSchema([]arrow.Field{{Name: "d", Type: &arrow.Decimal128Type{Precision: p, Scale: 0}}}, nil), false)
		if err != nil {
			t.Fatal(err)
		}
		if got := sc.Column(0).PhysicalType(); got != want {
			t.Errorf("precision %d: %s, want %s", p, got, want)
		}
	}
}

func TestSchemaErrors(t *testing.T) {
	for _, f := range []arrow.Field{
		{Name: "list", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{Name: "struct", Type: arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32})},
		{Name: "ms", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}},
		{Name: "time_ns", Type: arrow.FixedWidthTypes.Time64ns},
		{Name: "u8", Type: arrow.PrimitiveTypes.Uint8},
		withID(arrow.Field{Name: "bad id", Type: arrow.PrimitiveTypes.Int32}, 0),
	} {
		if f.Name == "bad id" {
			f.Metadata = arrow.NewMetadata([]string{FieldIDKey}, []string{"x1"})
		}
		s := arrow.NewSchema([]arrow.Field{f}, nil)
		if _, err := ParquetSchema(s, true); err == nil {
			t.Errorf("%s: no error", f.Name)
		}
	}
}
