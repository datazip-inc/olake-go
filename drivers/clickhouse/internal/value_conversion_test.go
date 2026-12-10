package driver

import (
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/utils/typeutils"
)

func TestClickHouseValueConversion(t *testing.T) {
	c := &ClickHouse{}

	tests := []struct {
		name       string
		columnType string
		value      any
		expected   string
	}{
		{"Boolean true", "Bool", true, "true"},
		{"Boolean false", "Bool", false, "false"},
		{"Boolean UInt8", "Bool", uint8(1), "true"},
		{"Signed integer", "Int32", int32(-100), "-100"},
		{"Unsigned integer", "UInt32", uint32(100), "100"},
		{"Maximum UInt64", "UInt64",
			uint64(18446744073709551615),
			"18446744073709551615"},
		{"Decimal", "Decimal(10,2)", "12345.67", "12345.67"},
		{"Negative decimal", "Decimal(10,2)", "-123.45", "-123.45"},
		{"Large decimal", "Decimal256(10)",
			"1234567890123456789012345678901234567890.1234567890",
			"1234567890123456789012345678901234567890.1234567890"},
		{"String", "String", "Alice", "Alice"},
		{"Nullable string", "Nullable(String)", nil, "<nil>"},
		{"Low cardinality", "LowCardinality(String)", "Active", "Active"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := c.dataTypeConverter(
				tt.value,
				tt.columnType,
			)

			if err != nil {
				t.Fatalf("Conversion failed: %v", err)
			}

			if fmt.Sprint(result) != tt.expected {
				t.Fatalf(
					"Expected %s, got %v",
					tt.expected,
					result,
				)
			}

			t.Logf("Converted: %v (%T)", result, result)
		})
	}

	t.Run("Exact decimal type", func(t *testing.T) {
		result, err := c.dataTypeConverter(
			"123.45",
			"Decimal(10,2)",
		)

		if err != nil {
			t.Fatal(err)
		}

		if _, ok := result.(typeutils.Decimal); !ok {
			t.Fatalf("Expected exact decimal, got %T", result)
		}
	})
}
