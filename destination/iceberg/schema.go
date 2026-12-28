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
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

// Reserved field IDs of a position-delete file's columns (Iceberg MetadataColumns
// DELETE_FILE_PATH and DELETE_FILE_POS).
const (
	positionDeleteFilePathFieldID = math.MaxInt32 - 101
	positionDeletePosFieldID      = math.MaxInt32 - 102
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
func publishedSchema(tableSchema *proto.IcebergSchema) (*arrow.Schema, error) {
	if tableSchema == nil {
		return nil, errors.New("no iceberg schema")
	}
	fields := make([]arrow.Field, 0, len(tableSchema.GetFields()))
	for _, field := range tableSchema.GetFields() {
		if field.GetId() <= 0 {
			return nil, fmt.Errorf("column %q has no field ID in the table schema", field.GetName())
		}
		if len(field.GetFields()) > 0 {
			return nil, fmt.Errorf("column %q: nested type %q is not supported", field.GetName(), field.GetType())
		}
		columnType, err := arrowTypeOf(field.GetType())
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", field.GetName(), err)
		}
		fields = append(fields, fieldWithID(field.GetName(), columnType, !field.GetRequired(), int(field.GetId())))
	}
	ids := make([]string, 0, len(tableSchema.GetIdentifierFieldIds()))
	for _, id := range tableSchema.GetIdentifierFieldIds() {
		ids = append(ids, strconv.Itoa(int(id)))
	}
	schemaMetadata := arrow.NewMetadata([]string{schemaIDKey, identifierIDsKey},
		[]string{strconv.Itoa(int(tableSchema.GetSchemaId())), strings.Join(ids, ",")})
	return arrow.NewSchema(fields, &schemaMetadata), nil
}

// primitiveTypes pairs each Iceberg type without parameters with the Arrow type it is built and
// written with. fixed and decimal carry theirs, so arrowTypeOf and icebergTypeOf add them.
var primitiveTypes = []struct {
	iceberg string
	arrow   arrow.DataType
}{
	{"boolean", arrow.FixedWidthTypes.Boolean},
	{"int", arrow.PrimitiveTypes.Int32},
	{"long", arrow.PrimitiveTypes.Int64},
	{"float", arrow.PrimitiveTypes.Float32},
	{"double", arrow.PrimitiveTypes.Float64},
	{"string", arrow.BinaryTypes.String},
	{"binary", arrow.BinaryTypes.Binary},
	{"timestamptz", arrow.FixedWidthTypes.Timestamp_us}, // µs, UTC: as convert builds every timestamp
	{"timestamp", &arrow.TimestampType{Unit: arrow.Microsecond}},
	{"timestamptz_ns", arrow.FixedWidthTypes.Timestamp_ns},
	{"timestamp_ns", &arrow.TimestampType{Unit: arrow.Nanosecond}},
	{"date", arrow.FixedWidthTypes.Date32},
	{"time", arrow.FixedWidthTypes.Time64us},
	{"uuid", extensions.NewUUIDType()},
}

// arrowTypeOf maps an Iceberg primitive type to the Arrow type it is built and written with.
func arrowTypeOf(icebergType string) (arrow.DataType, error) {
	for _, primitive := range primitiveTypes {
		if primitive.iceberg == icebergType {
			return primitive.arrow, nil
		}
	}
	if width, ok := types.IcebergFixedWidth(icebergType); ok {
		return &arrow.FixedSizeBinaryType{ByteWidth: width}, nil
	}
	if precision, scale, ok := types.IcebergDecimalParams(icebergType); ok {
		return &arrow.Decimal128Type{Precision: precision, Scale: scale}, nil
	}
	return nil, fmt.Errorf("iceberg type %q is not supported", icebergType)
}

// icebergTypeOf is the reverse of arrowTypeOf: the Iceberg type name of an Arrow type, as Java's
// SchemaConvertor.icebergPrimitiveField reads it in EVOLVE_SCHEMA and as the schema JSON writes it.
func icebergTypeOf(dataType arrow.DataType) (string, error) {
	for _, primitive := range primitiveTypes {
		if arrow.TypeEqual(primitive.arrow, dataType) {
			return primitive.iceberg, nil
		}
	}
	switch dataType := dataType.(type) {
	case *arrow.FixedSizeBinaryType:
		return fmt.Sprintf("fixed[%d]", dataType.ByteWidth), nil
	case *arrow.Decimal128Type:
		// The space is Iceberg's own spelling, as types.DataType.ToIceberg writes it.
		return fmt.Sprintf("decimal(%d, %d)", dataType.Precision, dataType.Scale), nil
	}
	return "", fmt.Errorf("arrow type %s has no iceberg type", dataType)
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
// schema whose fields all carry IDs, with the table's identifier field IDs that schema holds.
func icebergSchemaJSON(schema *arrow.Schema, schemaID int32, identifierIDs []int32) (string, error) {
	result := schemaJSON{Type: "struct", SchemaID: schemaID, Fields: make([]fieldJSON, 0, schema.NumFields())}
	ids := make(map[int32]bool, schema.NumFields())
	for _, field := range schema.Fields() {
		id, ok := fieldID(field)
		if !ok {
			return "", fmt.Errorf("column %q has no field ID", field.Name)
		}
		columnType, err := icebergTypeOf(field.Type)
		if err != nil {
			return "", fmt.Errorf("column %q: %w", field.Name, err)
		}
		ids[int32(id)] = true // #nosec G115 -- fieldID parses the ID as a 32-bit number
		result.Fields = append(result.Fields, fieldJSON{ID: id, Name: field.Name, Required: !field.Nullable, Type: columnType})
	}
	for _, id := range identifierIDs {
		if ids[id] {
			result.IdentifierFieldIDs = append(result.IdentifierFieldIDs, id)
		}
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return "", fmt.Errorf("failed to write iceberg schema JSON: %w", err)
	}
	return string(encoded), nil
}

// schemaVersion reads publishedSchema's metadata back; a schema without it is version 0 with no
// identifier fields.
func schemaVersion(schema *arrow.Schema) (schemaID int32, identifierIDs []int32) {
	schemaMetadata := schema.Metadata()
	if text, ok := schemaMetadata.GetValue(schemaIDKey); ok {
		if id, err := strconv.ParseInt(text, 10, 32); err == nil {
			schemaID = int32(id)
		}
	}
	if text, ok := schemaMetadata.GetValue(identifierIDsKey); ok && text != "" {
		for _, part := range strings.Split(text, ",") {
			if id, err := strconv.ParseInt(part, 10, 32); err == nil {
				identifierIDs = append(identifierIDs, int32(id))
			}
		}
	}
	return schemaID, identifierIDs
}

// dataKeyValue is a data file's key-value metadata: iceberg.schema, the schema the file is written
// with.
func dataKeyValue(schema *arrow.Schema) (map[string]string, error) {
	schemaID, identifierIDs := schemaVersion(schema)
	encoded, err := icebergSchemaJSON(schema, schemaID, identifierIDs)
	if err != nil {
		return nil, err
	}
	return map[string]string{"iceberg.schema": encoded}, nil
}

// fieldID reads a field's Iceberg field ID from its metadata.
func fieldID(field arrow.Field) (int, bool) {
	text, ok := field.Metadata.GetValue(filewriter.FieldIDKey)
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(text, 10, 32)
	if err != nil || id <= 0 {
		return 0, false
	}
	return int(id), true
}

// fieldWithID builds a field that carries its Iceberg field ID.
func fieldWithID(name string, dataType arrow.DataType, nullable bool, id int) arrow.Field {
	return arrow.Field{
		Name:     name,
		Type:     dataType,
		Nullable: nullable,
		Metadata: arrow.NewMetadata([]string{filewriter.FieldIDKey}, []string{strconv.Itoa(id)}),
	}
}

// changes is what proposed needs from the table, in proposed order. evolveSchema calls it under the
// Table's lock, so a column another Writer added or widened meanwhile is taken as it is:
//
//	a column the table lacks                 → add (optional), no field ID yet
//	a column that takes the type as it is    → nothing (widerType)
//	int → long, float → double, decimal(P,S) → (P',S)
//	                                         → widen, same field ID (promotes)
//	anything else (a long proposed as string) → error: the table can't take it
func changes(current *arrow.Schema, proposed []arrow.Field) (needed []arrow.Field, err error) {
	// The proposal is convert's widen: the table's columns, then new names from a map, so no name
	// comes twice. A source key "" becomes an empty name (utils.Reformat), which no column may have.
	for _, proposedField := range proposed {
		if proposedField.Name == "" {
			return nil, errors.New("a source column has no name, which Iceberg can't store: name it in the source")
		}
		found := current.FieldIndices(proposedField.Name)
		if len(found) == 0 {
			needed = append(needed, arrow.Field{Name: proposedField.Name, Type: proposedField.Type, Nullable: true})
			continue
		}
		column := current.Field(found[0])
		wider := widerType(column.Type, proposedField.Type)
		switch {
		case arrow.TypeEqual(wider, column.Type):
		case promotes(column.Type, wider):
			column.Type = wider // same name, nullability and field ID metadata
			needed = append(needed, column)
		default:
			return nil, fmt.Errorf("column %q: table type %s can't take %s", proposedField.Name, column.Type, proposedField.Type)
		}
	}
	return needed, nil
}

// promotes reports whether Iceberg widens a column of type from to type to: int → long,
// float → double, decimal(P,S) → decimal(P',S) with P' > P (the spec's promotions).
func promotes(from, to arrow.DataType) bool {
	switch fromType := from.(type) {
	case *arrow.Int32Type:
		return to.ID() == arrow.INT64
	case *arrow.Float32Type:
		return to.ID() == arrow.FLOAT64
	case *arrow.Decimal128Type:
		toDecimal, ok := to.(*arrow.Decimal128Type)
		return ok && toDecimal.Scale == fromType.Scale && toDecimal.Precision > fromType.Precision
	}
	return false
}

// widerType is the type a column needs to hold values of type value too: the common ancestor of
// their OLake types (types.GetCommonAncestorType), the rule convert's fits uses. The column's own
// type when it takes them as it is, which a timestamp column does with a timestamp of another unit
// (written in the column's unit) and a fixed column with binary (a value can't show its width). A
// timestamp column without zone holds wall clocks, so it doesn't take a timestamp with zone.
func widerType(column, value arrow.DataType) arrow.DataType {
	switch {
	case arrow.TypeEqual(column, value),
		column.ID() == arrow.TIMESTAMP && value.ID() == arrow.TIMESTAMP && (hasZone(column) || !hasZone(value)),
		column.ID() == arrow.FIXED_SIZE_BINARY && value.ID() == arrow.BINARY:
		return column
	}
	return destination.ArrowType(types.GetCommonAncestorType(destination.OlakeType(column), destination.OlakeType(value)))
}

// hasZone reports whether dataType is a timestamp with zone.
func hasZone(dataType arrow.DataType) bool {
	timestamp, ok := dataType.(*arrow.TimestampType)
	return ok && timestamp.TimeZone != ""
}

// positionDeleteSchema is the schema of a position-delete file: Iceberg's file_path and pos with
// their reserved field IDs.
var positionDeleteSchema = arrow.NewSchema([]arrow.Field{
	fieldWithID("file_path", arrow.BinaryTypes.String, false, positionDeleteFilePathFieldID),
	fieldWithID("pos", arrow.PrimitiveTypes.Int64, false, positionDeletePosFieldID),
}, nil)

// equalityDeleteSchema is the schema of an equality-delete file: _olake_id alone, with the table's
// field ID for it.
func equalityDeleteSchema(table *arrow.Schema) (*arrow.Schema, error) {
	found := table.FieldIndices(constants.OlakeID)
	if len(found) == 0 {
		return nil, fmt.Errorf("%s not found in the table schema", constants.OlakeID)
	}
	id, ok := fieldID(table.Field(found[0]))
	if !ok {
		return nil, fmt.Errorf("%s has no field ID in the table schema", constants.OlakeID)
	}
	return arrow.NewSchema([]arrow.Field{fieldWithID(constants.OlakeID, arrow.BinaryTypes.String, false, id)}, nil), nil
}
