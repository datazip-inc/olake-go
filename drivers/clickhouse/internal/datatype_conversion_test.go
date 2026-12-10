package driver

import (
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseDatatypeMapping(t *testing.T) {
	tests := []struct {
		input     string
		expected  types.DataType
		supported bool
	}{
		{"Bool", types.Bool, true},
		{"Int8", types.Int32, true},
		{"Int16", types.Int32, true},
		{"Int32", types.Int32, true},
		{"Int64", types.Int64, true},
		{"UInt8", types.Int32, true},
		{"UInt16", types.Int32, true},
		{"UInt32", types.Int64, true},
		{"UInt64", types.DecimalOf(20, 0), true},
		{"Float32", types.Float32, true},
		{"Float64", types.Float64, true},
		{"String", types.String, true},
		{"FixedString(10)", types.String, true},
		{"UUID", types.String, true},
		{"IPv4", types.String, true},
		{"IPv6", types.String, true},
		{"Date", types.TimestampMicro, true},
		{"Date32", types.TimestampMicro, true},
		{"DateTime", types.TimestampMicro, true},
		{"DateTime64(6)", types.TimestampMicro, true},
		{"Decimal(10,2)", types.DecimalOf(10, 2), true},
		{"Decimal32(2)", types.DecimalOf(9, 2), true},
		{"Decimal64(4)", types.DecimalOf(18, 4), true},
		{"Decimal128(6)", types.DecimalOf(38, 6), true},
		{"Decimal256(10)", types.String, true},
		{"Nullable(Int32)", types.Int32, true},
		{"Nullable(Bool)", types.Bool, true},
		{"Nullable(Decimal(10,2))", types.DecimalOf(10, 2), true},
		{"LowCardinality(String)", types.String, true},
		{"LowCardinality(Nullable(String))", types.String, true},

		// Invalid and unsupported types.
		{"Decimal(0,2)", types.Unknown, false},
		{"Decimal(10,11)", types.Unknown, false},
		{"Decimal(77,2)", types.Unknown, false},
		{"Decimal(10,-1)", types.Unknown, false},
		{"Decimal(abc,2)", types.Unknown, false},
		{"Array(Int32)", types.String, true},
		{"Array(String)", types.String, true},
		{"Map(String, String)", types.String, true},
		{"Tuple(name String, age UInt32)", types.String, true},
		{"Array(Array(Int32))", types.String, true},
		{"Array(Nullable(Int32))", types.String, true},
		{"UnknownType", types.Unknown, false},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			actual, supported :=
				reformatClickHouseDatatype(tt.input)

			if actual != tt.expected ||
				supported != tt.supported {

				t.Fatalf(
					"Input %s: expected (%v, %v), got (%v, %v)",
					tt.input,
					tt.expected,
					tt.supported,
					actual,
					supported,
				)
			}

			t.Logf("%s -> %v", tt.input, actual)
		})
	}
}
