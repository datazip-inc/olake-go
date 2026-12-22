package iceberg

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

// Reserved field IDs of a position-delete file's columns (Iceberg MetadataColumns
// DELETE_FILE_PATH and DELETE_FILE_POS).
const (
	posDeleteFilePathFieldID = math.MaxInt32 - 101
	posDeletePosFieldID      = math.MaxInt32 - 102
)

// Schema-level metadata of a published schema: the Iceberg schema ID it came with and the table's
// identifier field IDs, which a data file's iceberg.schema key records. A record built with a
// published schema keeps the pointer, so each file knows the version it is written with.
const (
	schemaIDKey      = "iceberg.schema-id"
	identifierIDsKey = "iceberg.identifier-field-ids"
)

// publishedSchema turns a table's Iceberg schema, as Java sends it (GET_OR_CREATE_TABLE with
// describe_table, EVOLVE_SCHEMA with schema_only), into the Arrow schema convert builds with: the
// table's column order (evolve appends, so a column keeps its position), a required column
// non-nullable, each field's ID in its metadata under filewriter.FieldIDKey, and the schema's
// version in the schema metadata (schemaVersion reads it back).
//
// The Iceberg → Arrow types cover every type OLake creates plus the other primitives Iceberg has,
// so a column added to the table outside OLake is written as nulls of its own type, which Iceberg
// can read. Nested types and the v3 types variant, unknown, geometry and geography are refused:
// the Parquet files OLake writes are flat.
func publishedSchema(s *proto.IcebergSchema) (*arrow.Schema, error) {
	if s == nil {
		return nil, errors.New("no iceberg schema")
	}
	fields := make([]arrow.Field, 0, len(s.GetFields()))
	for _, f := range s.GetFields() {
		if f.GetId() <= 0 {
			return nil, fmt.Errorf("column %q has no field ID in the table schema", f.GetName())
		}
		if len(f.GetFields()) > 0 {
			return nil, fmt.Errorf("column %q: nested type %q is not supported", f.GetName(), f.GetType())
		}
		t, err := arrowTypeOf(f.GetType())
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", f.GetName(), err)
		}
		fields = append(fields, fieldWithID(f.GetName(), t, !f.GetRequired(), int(f.GetId())))
	}
	ids := make([]string, 0, len(s.GetIdentifierFieldIds()))
	for _, id := range s.GetIdentifierFieldIds() {
		ids = append(ids, strconv.Itoa(int(id)))
	}
	md := arrow.NewMetadata([]string{schemaIDKey, identifierIDsKey},
		[]string{strconv.Itoa(int(s.GetSchemaId())), strings.Join(ids, ",")})
	return arrow.NewSchema(fields, &md), nil
}

// arrowTypeOf maps an Iceberg primitive type to the Arrow type it is built and written with.
func arrowTypeOf(iceType string) (arrow.DataType, error) {
	switch iceType {
	case "boolean":
		return arrow.FixedWidthTypes.Boolean, nil
	case "int":
		return arrow.PrimitiveTypes.Int32, nil
	case "long":
		return arrow.PrimitiveTypes.Int64, nil
	case "float":
		return arrow.PrimitiveTypes.Float32, nil
	case "double":
		return arrow.PrimitiveTypes.Float64, nil
	case "string":
		return arrow.BinaryTypes.String, nil
	case "binary":
		return arrow.BinaryTypes.Binary, nil
	case "timestamptz":
		return arrow.FixedWidthTypes.Timestamp_us, nil // µs, UTC: as convert builds every timestamp
	case "timestamp":
		return &arrow.TimestampType{Unit: arrow.Microsecond}, nil
	case "timestamptz_ns":
		return &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}, nil
	case "timestamp_ns":
		return &arrow.TimestampType{Unit: arrow.Nanosecond}, nil
	case "date":
		return arrow.FixedWidthTypes.Date32, nil
	case "time":
		return arrow.FixedWidthTypes.Time64us, nil
	case "uuid":
		return extensions.NewUUIDType(), nil
	}
	if width, ok := types.IcebergFixedWidth(iceType); ok {
		return &arrow.FixedSizeBinaryType{ByteWidth: width}, nil
	}
	if precision, scale, ok := types.IcebergDecimalParams(iceType); ok {
		return &arrow.Decimal128Type{Precision: precision, Scale: scale}, nil
	}
	return nil, fmt.Errorf("iceberg type %q is not supported", iceType)
}

// icebergTypeOf is the reverse of arrowTypeOf: the Iceberg type name of an Arrow type, as Java's
// SchemaConvertor.icebergPrimitiveField reads it in EVOLVE_SCHEMA and as the schema JSON writes it.
func icebergTypeOf(t arrow.DataType) (string, error) {
	switch t := t.(type) {
	case *arrow.BooleanType:
		return "boolean", nil
	case *arrow.Int32Type:
		return "int", nil
	case *arrow.Int64Type:
		return "long", nil
	case *arrow.Float32Type:
		return "float", nil
	case *arrow.Float64Type:
		return "double", nil
	case *arrow.StringType:
		return "string", nil
	case *arrow.BinaryType:
		return "binary", nil
	case *arrow.FixedSizeBinaryType:
		return fmt.Sprintf("fixed[%d]", t.ByteWidth), nil
	case *arrow.Decimal128Type:
		// The space is Iceberg's own spelling, as types.DataType.ToIceberg writes it.
		return fmt.Sprintf("decimal(%d, %d)", t.Precision, t.Scale), nil
	case *arrow.Date32Type:
		return "date", nil
	case *arrow.Time64Type:
		if t.Unit == arrow.Microsecond {
			return "time", nil
		}
	case *arrow.TimestampType:
		switch {
		case t.Unit == arrow.Microsecond && t.TimeZone != "":
			return "timestamptz", nil
		case t.Unit == arrow.Microsecond:
			return "timestamp", nil
		case t.Unit == arrow.Nanosecond && t.TimeZone != "":
			return "timestamptz_ns", nil
		case t.Unit == arrow.Nanosecond:
			return "timestamp_ns", nil
		}
	case *extensions.UUIDType:
		return "uuid", nil
	}
	return "", fmt.Errorf("arrow type %s has no iceberg type", t)
}

// schemaJSON and fieldJSON are an Iceberg schema in the JSON form Java's SchemaParser.toJson
// writes (Iceberg spec, appendix C), for the iceberg.schema key of a file's metadata.
type schemaJSON struct {
	Type               string      `json:"type"`
	SchemaID           int32       `json:"schema-id"`
	IdentifierFieldIDs []int32     `json:"identifier-field-ids,omitempty"`
	Fields             []fieldJSON `json:"fields"`
}

type fieldJSON struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Type     string `json:"type"`
}

// icebergSchemaJSON is the reverse of publishedSchema: the Iceberg schema JSON of an Arrow
// schema whose fields all carry IDs, with the table's identifier field IDs that s holds.
func icebergSchemaJSON(s *arrow.Schema, schemaID int32, identifierIDs []int32) (string, error) {
	out := schemaJSON{Type: "struct", SchemaID: schemaID, Fields: make([]fieldJSON, 0, s.NumFields())}
	ids := make(map[int32]bool, s.NumFields())
	for _, f := range s.Fields() {
		id, ok := fieldID(f)
		if !ok {
			return "", fmt.Errorf("column %q has no field ID", f.Name)
		}
		t, err := icebergTypeOf(f.Type)
		if err != nil {
			return "", fmt.Errorf("column %q: %w", f.Name, err)
		}
		ids[int32(id)] = true // #nosec G115 -- fieldID parses the ID as a 32-bit number
		out.Fields = append(out.Fields, fieldJSON{ID: id, Name: f.Name, Required: !f.Nullable, Type: t})
	}
	for _, id := range identifierIDs {
		if ids[id] {
			out.IdentifierFieldIDs = append(out.IdentifierFieldIDs, id)
		}
	}
	js, err := json.Marshal(out)
	if err != nil {
		return "", fmt.Errorf("failed to write iceberg schema JSON: %w", err)
	}
	return string(js), nil
}

// schemaVersion reads publishedSchema's metadata back; a schema without it is version 0 with no
// identifier fields.
func schemaVersion(s *arrow.Schema) (schemaID int32, identifierIDs []int32) {
	md := s.Metadata()
	if v, ok := md.GetValue(schemaIDKey); ok {
		if id, err := strconv.ParseInt(v, 10, 32); err == nil {
			schemaID = int32(id)
		}
	}
	if v, ok := md.GetValue(identifierIDsKey); ok && v != "" {
		for _, part := range strings.Split(v, ",") {
			if id, err := strconv.ParseInt(part, 10, 32); err == nil {
				identifierIDs = append(identifierIDs, int32(id))
			}
		}
	}
	return schemaID, identifierIDs
}

// dataKeyValue is a data file's key-value metadata: iceberg.schema, the schema the file is written
// with.
func dataKeyValue(s *arrow.Schema) (map[string]string, error) {
	schemaID, identifierIDs := schemaVersion(s)
	js, err := icebergSchemaJSON(s, schemaID, identifierIDs)
	if err != nil {
		return nil, err
	}
	return map[string]string{"iceberg.schema": js}, nil
}

// fieldID reads a field's Iceberg field ID from its metadata.
func fieldID(f arrow.Field) (int, bool) {
	s, ok := f.Metadata.GetValue(filewriter.FieldIDKey)
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(s, 10, 32)
	if err != nil || id <= 0 {
		return 0, false
	}
	return int(id), true
}

// fieldWithID builds a field that carries its Iceberg field ID.
func fieldWithID(name string, t arrow.DataType, nullable bool, id int) arrow.Field {
	return arrow.Field{
		Name:     name,
		Type:     t,
		Nullable: nullable,
		Metadata: arrow.NewMetadata([]string{filewriter.FieldIDKey}, []string{strconv.Itoa(id)}),
	}
}

// changes is what proposed needs from the table, by Iceberg's own type rule (the union iceberg-go
// applies), rechecked by evolveSchema under the Table's lock. In proposed order:
//
//	column cur lacks                                     → add (optional), no field ID yet
//	same type, or cur holds the proposed type            → nothing (cur long, proposed int: a
//	                                                       proposal from an older schema; cur
//	                                                       string, proposed long: another writer
//	                                                       added the column first)
//	int → long, float → double, decimal(P,S) → (P',S)    → widen, same field ID
//	anything else (cur long, proposed string)            → error: the table can't take it
func changes(cur *arrow.Schema, proposed []arrow.Field) (need []arrow.Field, err error) {
	// The proposal is convert's widen: the table's columns, then new names from a map, so no name
	// comes twice. A source key "" becomes an empty name (utils.Reformat), which no column may have.
	for _, p := range proposed {
		if p.Name == "" {
			return nil, errors.New("a source column has no name, which Iceberg can't store: name it in the source")
		}
		idx := cur.FieldIndices(p.Name)
		if len(idx) == 0 {
			need = append(need, arrow.Field{Name: p.Name, Type: p.Type, Nullable: true})
			continue
		}
		c := cur.Field(idx[0])
		switch {
		case arrow.TypeEqual(c.Type, p.Type), holds(c.Type, p.Type):
		case promotes(c.Type, p.Type):
			c.Type = p.Type // same name, nullability and field ID metadata
			need = append(need, c)
		default:
			return nil, fmt.Errorf("column %q: table type %s can't take %s", p.Name, c.Type, p.Type)
		}
	}
	return need, nil
}

// promotes reports whether Iceberg widens a column of type from to type to: int → long,
// float → double, decimal(P,S) → decimal(P',S) with P' > P (the spec's promotions).
func promotes(from, to arrow.DataType) bool {
	switch f := from.(type) {
	case *arrow.Int32Type:
		return to.ID() == arrow.INT64
	case *arrow.Float32Type:
		return to.ID() == arrow.FLOAT64
	case *arrow.Decimal128Type:
		t, ok := to.(*arrow.Decimal128Type)
		return ok && t.Scale == f.Scale && t.Precision > f.Precision
	}
	return false
}

// holds reports whether a column of type col takes a value of type v as it is, as convert's fits
// decides by the OLake type tree (types.GetCommonAncestorType): bool < int < long < double <
// string < binary; float and decimal < double; timestamps < string; fixed < binary. A fixed column
// takes binary, a timestamp column any timestamp (without zone: only one without zone), a decimal
// column a decimal whose digits fit.
func holds(col, v arrow.DataType) bool {
	switch col.ID() {
	case arrow.BINARY:
		return true
	case arrow.STRING:
		return v.ID() != arrow.BINARY && v.ID() != arrow.FIXED_SIZE_BINARY
	case arrow.FIXED_SIZE_BINARY:
		return v.ID() == arrow.BINARY
	case arrow.TIMESTAMP:
		t, ok := v.(*arrow.TimestampType)
		return ok && (t.TimeZone == "" || col.(*arrow.TimestampType).TimeZone != "")
	case arrow.FLOAT64:
		return v.ID() == arrow.FLOAT32 || v.ID() == arrow.DECIMAL128 || numRank(v) > 0
	case arrow.INT64, arrow.INT32:
		return numRank(v) > 0 && numRank(v) < numRank(col)
	case arrow.DECIMAL128:
		c := col.(*arrow.Decimal128Type)
		d, ok := v.(*arrow.Decimal128Type)
		return ok && d.Scale <= c.Scale && d.Precision-d.Scale <= c.Precision-c.Scale
	}
	return false
}

// numRank is the tree's number chain, bool < int < long; 0 for any other type.
func numRank(t arrow.DataType) int {
	switch t.ID() {
	case arrow.BOOL:
		return 1
	case arrow.INT32:
		return 2
	case arrow.INT64:
		return 3
	}
	return 0
}

// positionDeleteSchema is the schema of a position-delete file: Iceberg's file_path and pos with
// their reserved field IDs.
var positionDeleteSchema = arrow.NewSchema([]arrow.Field{
	fieldWithID("file_path", arrow.BinaryTypes.String, false, posDeleteFilePathFieldID),
	fieldWithID("pos", arrow.PrimitiveTypes.Int64, false, posDeletePosFieldID),
}, nil)

// equalityDeleteSchema is the schema of an equality-delete file: _olake_id alone, with the table's
// field ID for it.
func equalityDeleteSchema(table *arrow.Schema) (*arrow.Schema, error) {
	idx := table.FieldIndices(constants.OlakeID)
	if len(idx) == 0 {
		return nil, fmt.Errorf("%s not found in the table schema", constants.OlakeID)
	}
	id, ok := fieldID(table.Field(idx[0]))
	if !ok {
		return nil, fmt.Errorf("%s has no field ID in the table schema", constants.OlakeID)
	}
	return arrow.NewSchema([]arrow.Field{fieldWithID(constants.OlakeID, arrow.BinaryTypes.String, false, id)}, nil), nil
}
