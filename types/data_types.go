package types

import (
	"fmt"
)

type DataType string

const (
	Null           DataType = "null"
	Int32          DataType = "integer_small"
	Int64          DataType = "integer"
	Float32        DataType = "number_small"
	Float64        DataType = "number"
	String         DataType = "string"
	Bool           DataType = "boolean"
	Object         DataType = "object"
	Array          DataType = "array"
	Unknown        DataType = "unknown"
	Timestamp      DataType = "timestamp"
	TimestampMilli DataType = "timestamp_milli" // storing datetime up to 3 precisions
	TimestampMicro DataType = "timestamp_micro" // storing datetime up to 6 precisions
	TimestampNano  DataType = "timestamp_nano"  // storing datetime up to 9 precisions
	Date           DataType = "date"            // calendar day, no time of day or zone
	DateTime       DataType = "timestamp_ntz"   // wall-clock date and time, no zone
	Binary         DataType = "binary"
	FixedBinary    DataType = "fixed_binary(%d)"
	BigDecimal     DataType = "big_decimal"
	Decimal        DataType = "decimal(%d,%d)"
)

var (
	// fallbackType is what an undeclared or unregistered type falls back to
	fallbackType        = String
	fallbackIcebergType = destinationTypes[fallbackType].icebergType
)

// Tree Representation of TypeWeights
//
//                                        12 (Binary)
//                                       /           \
//                              5 (String)            \ 13 (FixedBinary)
//                            /            \
//             3 (Float64)   /              \ 11 (TimestampNano)
//                         /  \             /
//             2 (Int64)  /    \4(Float32) / 10 (TimestampMicro)
//                       /                /
//            1 (Int32) /                / 9 (TimestampMilli)
//                     /                /
//           0 (Bool) /                / 8 (Timestamp)
//                                    /
//                                   / 7 (DateTime)
//                                  /
//                                 / 6 (Date)
//

var TypeWeights = map[DataType]int{
	Bool:           0,
	Int32:          1,
	Int64:          2,
	Float64:        3,
	Float32:        4,
	String:         5,
	Date:           6,
	DateTime:       7,
	Timestamp:      8,
	TimestampMilli: 9,
	TimestampMicro: 10,
	TimestampNano:  11,
	Binary:         12,
	FixedBinary:    13,
}

// ValueType is the type d's inherent value type ignoring the parameters
func (d DataType) ValueType() DataType {
	switch baseType := baseOf(d); baseType {
	case FixedBinary:
		return Binary
	case Decimal:
		return BigDecimal
	default:
		return baseType
	}
}

type destinationTypesMap map[DataType]destinationType

// get returns the destination type a DataType maps to, along with any parameters it carries.
func (m destinationTypesMap) get(d DataType) (destinationType, []any, bool) {
	if mapping, ok := m[d]; ok {
		return mapping, nil, true
	}

	family, params := instanceOf(d)
	if family == nil {
		return destinationType{}, nil, false
	}
	mapping, ok := m[family.pattern]
	if !ok {
		return destinationType{}, nil, false
	}
	return mapping, asAny(params), true
}

// destinationTypes is the canonical DataType -> destination type mapping. Every declared DataType
// must have an entry here (enforced by unit tests)
var destinationTypes = destinationTypesMap{
	Bool:           {"boolean"},
	Int32:          {"int"},
	Int64:          {"long"},
	Float32:        {"float"},
	Float64:        {"double"},
	String:         {"string"},
	Timestamp:      {"timestamptz"}, // timestamptz as we use default utc
	TimestampMilli: {"timestamptz"},
	TimestampMicro: {"timestamptz"},
	TimestampNano:  {"timestamptz"},
	Date:           {"date"},
	DateTime:       {"timestamp"}, // no zone: OLake's Timestamp is Iceberg's timestamptz
	Object:         {"string"},    // nested structures are serialized as strings
	Array:          {"string"},
	Binary:         {"binary"},
	FixedBinary:    {"fixed[%d]"}, // the pattern is a registry key; only an instance renders
	// the space is intentional: iceberg prints decimal(P, S), unlike the DataType's decimal(%d,%d)
	Decimal: {"decimal(%d, %d)"},
}

type Record map[string]any

type RawRecord struct {
	Data         map[string]any `json:"data"`
	OlakeColumns map[string]any `json:"olake_columns"`
	// UnavailableColumns lists columns the source could not send; Data holds
	// constants.UnavailableValue for them.
	UnavailableColumns []string `json:"-"`
}

func CreateRawRecord(data map[string]any, olakeColumns map[string]any, unavailableColumns []string) RawRecord {
	return RawRecord{
		Data:               data,
		OlakeColumns:       olakeColumns,
		UnavailableColumns: unavailableColumns,
	}
}

func (d DataType) ToIceberg() string {
	mapping, params, registered := destinationTypes.get(d)
	switch {
	case !registered:
		return fallbackIcebergType
	case len(params) == 0:
		return mapping.icebergType
	default:
		return fmt.Sprintf(mapping.icebergType, params...)
	}
}
