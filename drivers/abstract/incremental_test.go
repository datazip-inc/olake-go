package abstract

import (
	"context"
	"testing"
	"time"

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
			name:   "a date cursor is its day",
			cursor: typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)),
			want:   "2024-03-10",
		},
		{
			name:   "a wall-clock cursor keeps its micros and no zone",
			cursor: typeutils.NewTimestampNTZ(time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC)),
			want:   "2024-03-10T02:30:00.123456",
		},
		{
			name:   "a timestamp cursor is its UTC instant",
			cursor: time.Date(2024, 3, 10, 8, 0, 0, 0, time.FixedZone("IST", 19800)),
			want:   "2024-03-10T02:30:00.000000000Z",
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

// TestDateCursorRoundTrip checks a date, wall-clock or timestamp cursor written to state reads back through
// ReformatCursorValue as the same value.
func TestDateCursorRoundTrip(t *testing.T) {
	driver := NewAbstractDriver(context.Background(), stubDriver{typ: "mysql"})
	cursors := []struct {
		dataType types.DataType
		value    any
	}{
		{types.Date, typeutils.NewDate(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC))},
		{types.Date, typeutils.NewDate(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC))},
		{types.TimestampNTZ, typeutils.NewTimestampNTZ(time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC))},
		{types.TimestampNTZ, typeutils.NewTimestampNTZ(time.Date(2024, 3, 10, 2, 30, 0, 0, time.UTC))},
		{types.Timestamp, time.Date(2024, 3, 10, 2, 30, 0, 0, time.UTC)},
	}
	for _, c := range cursors {
		stream := types.NewStream("t", "db", nil)
		stream.UpsertField("c", c.dataType, true, false)
		stored := driver.FormatCursorValue(c.value)
		got, err := ReformatCursorValue("c", stored, stream.Wrap(0))
		require.NoError(t, err)
		require.Equal(t, c.value, got, "cursor %v stored as %v", c.value, stored)
	}
}
