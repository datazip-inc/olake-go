package driver

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/drivers/postgres/internal/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/typeutils"
)

var pgTypeToDataTypes = map[string]types.DataType{
	// TODO: add proper types (not only int64)
	"bigint":      types.Int64,
	"int8":        types.Int64,
	"tinyint":     types.Int32,
	"integer":     types.Int32,
	"smallint":    types.Int32,
	"smallserial": types.Int32,
	"int":         types.Int32,
	"int2":        types.Int32,
	"int4":        types.Int32,
	"serial":      types.Int32,
	"serial2":     types.Int32,
	"serial4":     types.Int32,
	"serial8":     types.Int64,
	"bigserial":   types.Int64,

	// numbers
	"decimal":          types.Float64,
	"numeric":          types.Float64,
	"double precision": types.Float64,
	"float":            types.Float32,
	"float4":           types.Float32,
	"float8":           types.Float64,
	"real":             types.Float32,

	// boolean
	"bool":    types.Bool,
	"boolean": types.Bool,

	// strings
	"bit varying":       types.String,
	"box":               types.String,
	"bytea":             types.Binary,
	"character":         types.String,
	"char":              types.String,
	"varbit":            types.String,
	"bit":               types.String,
	"bit(n)":            types.String,
	"varying(n)":        types.String,
	"cidr":              types.String,
	"inet":              types.String,
	"macaddr":           types.String,
	"macaddr8":          types.String,
	"character varying": types.String,
	"text":              types.String,
	"varchar":           types.String,
	"longvarchar":       types.String,
	"circle":            types.String,
	"hstore":            types.String,
	"name":              types.String,
	"uuid":              types.String,
	"json":              types.String,
	"jsonb":             types.String,
	"line":              types.String,
	"lseg":              types.String,
	"money":             types.String,
	"path":              types.String,
	"pg_lsn":            types.String,
	"point":             types.String,
	"polygon":           types.String,
	"tsquery":           types.String,
	"tsvector":          types.String,
	"xml":               types.String,
	"enum":              types.String,
	"tsrange":           types.String,
	"bpchar":            types.String, // blank-padded character

	// date/time
	"time":                        types.String,
	"timez":                       types.String,
	"interval":                    types.String,
	"date":                        types.Timestamp,
	"timestamp":                   types.Timestamp,
	"timestampz":                  types.Timestamp,
	"timestamp with time zone":    types.Timestamp,
	"timestamp without time zone": types.Timestamp,
	"timestamptz":                 types.Timestamp,

	// arrays
	"ARRAY":         types.Array,
	"array":         types.Array,
	"bool[]":        types.Array,
	"int2[]":        types.Array,
	"int4[]":        types.Array,
	"text[]":        types.Array,
	"bytea[]":       types.Array,
	"int8[]":        types.Array,
	"float4[]":      types.Array,
	"float8[]":      types.Array,
	"timestamp[]":   types.Array,
	"date[]":        types.Array,
	"timestamptz[]": types.Array,
	"numeric[]":     types.Array,
	"uuid[]":        types.Array,
	"jsonb[]":       types.Array,
}

// pgColumnTypeName names a NUMERIC column by the precision and scale pgx reports, so its values read as a decimal.
func pgColumnTypeName(colType *sql.ColumnType) string {
	name := colType.DatabaseTypeName()
	if precision, scale, ok := colType.DecimalSize(); ok && name == "NUMERIC" {
		return typeutils.DecimalColumnType(name, precision, waljs.NumericScale(scale))
	}
	return name
}

// gateBinaryType keeps binary columns as text for state from before Postgres mapped bytea to binary.
func gateBinaryType(datatype types.DataType) types.DataType {
	if datatype == types.Binary && !utils.IsPostgresBinarySupported() {
		return types.String
	}
	return datatype
}

// decodeByteaText returns the bytes behind bytea's text output, in the form the server's bytea_output picks:
// hex (\x followed by two digits per byte) or escape (a backslash as \\, other unprintable bytes as \ooo octal).
// Escape output doubles every backslash, so only hex output starts with \x.
func decodeByteaText(text string) ([]byte, error) {
	if digits, isHex := strings.CutPrefix(text, `\x`); isHex {
		decoded, err := hex.DecodeString(digits)
		if err != nil {
			return nil, fmt.Errorf("failed to decode bytea hex text: %w", err)
		}
		return decoded, nil
	}

	decoded := make([]byte, 0, len(text))
	for i := 0; i < len(text); i++ {
		if text[i] != '\\' {
			decoded = append(decoded, text[i])
			continue
		}
		rest := text[i+1:]
		switch {
		case strings.HasPrefix(rest, `\`):
			decoded = append(decoded, '\\')
			i++
		case len(rest) >= 3 && rest[0] >= '0' && rest[0] <= '3' && isOctalDigit(rest[1]) && isOctalDigit(rest[2]):
			decoded = append(decoded, (rest[0]-'0')<<6|(rest[1]-'0')<<3|(rest[2]-'0'))
			i += 3
		default:
			return nil, fmt.Errorf("invalid bytea escape sequence at byte %d", i)
		}
	}
	return decoded, nil
}

func isOctalDigit(char byte) bool {
	return char >= '0' && char <= '7'
}
