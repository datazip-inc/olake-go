package destination

import (
	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/types"
)

// ArrowType is the OLake → Arrow type map convert builds records with. Every engine must store each
// of these Arrow types as is; a type an engine would change sends every batch down convert's slow
// path. Decimal(p,s) becomes decimal128(p, s) and fixed_binary(n) fixed_size_binary(n). A date is
// date32 and a date-time without zone a µs timestamp without zone. Anything else (string, object,
// array, null, unknown, a type OLake doesn't declare) travels as a string: nested values are JSON
// text.
func ArrowType(dataType types.DataType) arrow.DataType {
	switch dataType {
	case types.Bool:
		return arrow.FixedWidthTypes.Boolean
	case types.Int32:
		return arrow.PrimitiveTypes.Int32
	case types.Int64:
		return arrow.PrimitiveTypes.Int64
	case types.Float32:
		return arrow.PrimitiveTypes.Float32
	case types.Float64:
		return arrow.PrimitiveTypes.Float64
	case types.Timestamp, types.TimestampMilli, types.TimestampMicro, types.TimestampNano:
		return arrow.FixedWidthTypes.Timestamp_us // µs, UTC: Iceberg timestamptz
	case types.Date:
		return arrow.FixedWidthTypes.Date32
	case types.DateTime:
		return &arrow.TimestampType{Unit: arrow.Microsecond} // no zone: Iceberg timestamp
	case types.Binary:
		return arrow.BinaryTypes.Binary
	}
	if isDecimal, precision, scale := types.IsDecimal(dataType); isDecimal {
		return &arrow.Decimal128Type{Precision: precision, Scale: scale}
	}
	if width, isFixed := types.FixedBinaryWidth(dataType); isFixed {
		return &arrow.FixedSizeBinaryType{ByteWidth: width}
	}
	return arrow.BinaryTypes.String
}

// OlakeType is the reverse of ArrowType. A timestamp with a zone reads back as timestamp_micro, the
// type earlier OLake versions gave an Iceberg timestamptz, and one without a zone as a date-time. An
// Arrow type ArrowType never makes (a column created outside OLake) is Unknown: no value fits it.
func OlakeType(arrowType arrow.DataType) types.DataType {
	switch arrowType.ID() {
	case arrow.BOOL:
		return types.Bool
	case arrow.INT32:
		return types.Int32
	case arrow.INT64:
		return types.Int64
	case arrow.FLOAT32:
		return types.Float32
	case arrow.FLOAT64:
		return types.Float64
	case arrow.TIMESTAMP:
		if arrowType.(*arrow.TimestampType).TimeZone == "" {
			return types.DateTime
		}
		return types.TimestampMicro
	case arrow.DATE32:
		return types.Date
	case arrow.BINARY:
		return types.Binary
	case arrow.FIXED_SIZE_BINARY:
		return types.FixedBinaryOf(arrowType.(*arrow.FixedSizeBinaryType).ByteWidth)
	case arrow.DECIMAL128:
		decimal := arrowType.(*arrow.Decimal128Type)
		return types.DecimalOf(int(decimal.Precision), int(decimal.Scale))
	case arrow.STRING:
		return types.String
	}
	return types.Unknown
}
