package abstract

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/stretchr/testify/require"
)

func TestAbstractDriverFormatCursorValue(t *testing.T) {
	decimalCursor := func(dataType types.DataType, text string) typeutils.Decimal {
		value, err := typeutils.ReformatDecimal(dataType, text)
		require.NoError(t, err)
		return value
	}

	testCases := []struct {
		name   string
		cursor any
		want   any
	}{
		{
			name:   "a decimal cursor keeps every digit a float64 would round",
			cursor: decimalCursor(types.DecimalOf(20, 4), "12345678901234.5679"),
			want:   "12345678901234.5679",
		},
		{
			name:   "a decimal cursor keeps its full scale",
			cursor: decimalCursor(types.DecimalOf(18, 4), "123.45"),
			want:   "123.4500",
		},
		{
			name:   "a float cursor stays a number",
			cursor: float64(123.45),
			want:   float64(123.45),
		},
	}

	driver := NewAbstractDriver(context.Background(), stubDriver{typ: "postgres"})
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, driver.FormatCursorValue(tc.cursor))
		})
	}
}

func TestClickHouseIntegerCursorFormatting(t *testing.T) {
	cursor := int64(9007199254740993)

	clickhouseDriver := NewAbstractDriver(
		context.Background(),
		stubDriver{typ: "clickhouse"},
	)

	require.Equal(
		t,
		"9007199254740993",
		clickhouseDriver.FormatCursorValue(cursor),
	)

	postgresDriver := NewAbstractDriver(
		context.Background(),
		stubDriver{typ: "postgres"},
	)

	require.Equal(
		t,
		cursor,
		postgresDriver.FormatCursorValue(cursor),
	)
}

func TestClickHouseCursorAdvancement(t *testing.T) {
	driver := NewAbstractDriver(
		context.Background(),
		stubDriver{typ: "clickhouse"},
	)

	var cursor any

	ids := []int64{1, 3, 2, 5, 4}

	for _, id := range ids {
		cursor, _ = driver.getMaxIncrementCursorFromData(
			"id",
			"",
			cursor,
			nil,
			map[string]any{"id": id},
		)
	}

	require.Equal(t, int64(5), cursor)
	require.Equal(t, "5", driver.FormatCursorValue(cursor))

	t.Log("Cursor advancement successful")

	// Verify large integer precision.
	cursor = int64(9007199254740992)

	cursor, _ = driver.getMaxIncrementCursorFromData(
		"id",
		"",
		cursor,
		nil,
		map[string]any{
			"id": int64(9007199254740993),
		},
	)

	require.Equal(t, int64(9007199254740993), cursor)

	require.Equal(
		t,
		"9007199254740993",
		driver.FormatCursorValue(cursor),
	)

	t.Log("Large integer cursor advancement successful")
}
