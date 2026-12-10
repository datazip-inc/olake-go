package driver

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

var clickhouseTypeToDataTypes = map[string]types.DataType{
	// Boolean
	"bool": types.Bool,

	// Signed integers
	"int8":  types.Int32,
	"int16": types.Int32,
	"int32": types.Int32,
	"int64": types.Int64,

	// Unsigned integers
	"uint8":  types.Int32,
	"uint16": types.Int32,
	"uint32": types.Int64,
	"uint64": types.DecimalOf(20, 0),

	// Floating point
	"float32": types.Float32,
	"float64": types.Float64,

	// String types
	"string":      types.String,
	"fixedstring": types.String,
	"uuid":        types.String,
	"ipv4":        types.String,
	"ipv6":        types.String,

	// Date and time
	"date":       types.TimestampMicro,
	"date32":     types.TimestampMicro,
	"datetime":   types.TimestampMicro,
	"datetime64": types.TimestampMicro,
}

func reformatClickHouseDatatype(
	dataType string,
) (types.DataType, bool) {

	dataType = strings.ToLower(
		strings.TrimSpace(dataType),
	)

	// Unwrap nullable and low-cardinality types.
	for {
		switch {
		case strings.HasPrefix(dataType, "nullable(") &&
			strings.HasSuffix(dataType, ")"):
			dataType = dataType[len("nullable(") : len(dataType)-1]

		case strings.HasPrefix(dataType, "lowcardinality(") &&
			strings.HasSuffix(dataType, ")"):
			dataType = dataType[len("lowcardinality(") : len(dataType)-1]

		default:
			goto mapping
		}
	}

mapping:
	switch {

	case strings.HasPrefix(dataType, "array("):
		return types.String, true

	case strings.HasPrefix(dataType, "map("):
		return types.String, true

	case strings.HasPrefix(dataType, "tuple("):
		return types.String, true
	case strings.HasPrefix(dataType, "decimal"):
		return parseClickHouseDecimal(dataType)

	case strings.HasPrefix(dataType, "datetime64("):
		return types.TimestampMicro, true

	case strings.HasPrefix(dataType, "datetime("):
		return types.TimestampMicro, true

	case strings.HasPrefix(dataType, "fixedstring("):
		return types.String, true

	case strings.HasPrefix(dataType, "enum8("):
		return types.String, true

	case strings.HasPrefix(dataType, "enum16("):
		return types.String, true
	}

	if value, found := clickhouseTypeToDataTypes[dataType]; found {
		return value, true
	}

	return types.Unknown, false
}

func parseClickHouseDecimal(
	dataType string,
) (types.DataType, bool) {

	name, parameters, found := strings.Cut(dataType, "(")

	if !found || !strings.HasSuffix(parameters, ")") {
		return types.Unknown, false
	}

	parameters = strings.TrimSuffix(parameters, ")")
	parts := strings.Split(parameters, ",")

	var precision, scale int
	var err error

	switch name {
	case "decimal":
		if len(parts) != 2 {
			return types.Unknown, false
		}

		precision, err = strconv.Atoi(
			strings.TrimSpace(parts[0]),
		)
		if err != nil {
			return types.Unknown, false
		}

		scale, err = strconv.Atoi(
			strings.TrimSpace(parts[1]),
		)

	case "decimal32", "decimal64", "decimal128", "decimal256":
		if len(parts) != 1 {
			return types.Unknown, false
		}

		switch name {
		case "decimal32":
			precision = 9
		case "decimal64":
			precision = 18
		case "decimal128":
			precision = 38
		case "decimal256":
			precision = 76
		}

		scale, err = strconv.Atoi(
			strings.TrimSpace(parts[0]),
		)

	default:
		return types.Unknown, false
	}

	if err != nil ||
		precision < 1 ||
		precision > 76 ||
		scale < 0 ||
		scale > precision {

		return types.Unknown, false
	}

	return types.DecimalOf(precision, scale), true
}
func (c *ClickHouse) dataTypeConverter(
	value any,
	columnType string,
) (any, error) {

	if value == nil {
		return nil, nil
	}

	dataType, supported :=
		reformatClickHouseDatatype(columnType)

	if !supported {
		return nil, fmt.Errorf(
			"unsupported ClickHouse datatype: %s",
			columnType,
		)
	}

	// Serialize complex datatypes as JSON strings.
	normalizedType := strings.ToLower(
		strings.TrimSpace(columnType),
	)

	if strings.HasPrefix(normalizedType, "array(") ||
		strings.HasPrefix(normalizedType, "map(") ||
		strings.HasPrefix(normalizedType, "tuple(") {

		jsonValue, err := json.Marshal(value)

		if err != nil {
			return nil, fmt.Errorf(
				"failed to serialize ClickHouse type %s: %w",
				columnType,
				err,
			)
		}

		return string(jsonValue), nil
	}

	// Handle Boolean values returned as UInt8.
	if dataType == types.Bool {
		if v, ok := value.(uint8); ok {
			value = int64(v)
		}
	}

	result, err := typeutils.ReformatValue(
		dataType,
		value,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"failed to convert ClickHouse type %s: %w",
			columnType,
			err,
		)
	}

	return result, nil
}
