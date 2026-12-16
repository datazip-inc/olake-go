package legacywriter

import (
	"fmt"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func decimalValue(t *testing.T, dataType types.DataType, text string) typeutils.Decimal {
	t.Helper()
	value, err := typeutils.ReformatDecimal(dataType, text)
	require.NoError(t, err)
	return value
}

func TestToProtoFieldValue(t *testing.T) {
	sample := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	raw := []byte{0xff, 0x00, 0x80, 0x41}

	testCases := []struct {
		name    string
		iceType string
		value   any
		want    any
		wantErr bool
	}{
		{
			name:    "boolean",
			iceType: "boolean",
			value:   true,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BoolValue{BoolValue: true},
		},
		{
			name:    "int",
			iceType: "int",
			value:   int32(7),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 7},
		},
		{
			name:    "long",
			iceType: "long",
			value:   int64(42),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: 42},
		},
		{
			name:    "float",
			iceType: "float",
			value:   float32(1.5),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_FloatValue{FloatValue: 1.5},
		},
		{
			name:    "double",
			iceType: "double",
			value:   2.5,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_DoubleValue{DoubleValue: 2.5},
		},
		{
			name:    "timestamptz travels as epoch micros",
			iceType: "timestamptz",
			value:   sample,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "decimal travels as its exact text",
			iceType: "decimal(38, 10)",
			value:   decimalValue(t, types.DecimalOf(38, 10), "-1234567890123456789012345678.0123456789"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "-1234567890123456789012345678.0123456789"},
		},
		{
			name:    "decimal into a double column",
			iceType: "double",
			value:   decimalValue(t, types.DecimalOf(10, 2), "2.50"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_DoubleValue{DoubleValue: 2.5},
		},
		{
			name:    "bytes into a binary column",
			iceType: "binary",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: raw},
		},
		{
			name:    "text into a binary column travels as its bytes",
			iceType: "binary",
			value:   "abc",
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: []byte("abc")},
		},
		{
			name:    "bytes of the exact width",
			iceType: "fixed[4]",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: raw},
		},
		{
			name:    "a value narrower than the column is rejected",
			iceType: "fixed[6]",
			value:   raw,
			wantErr: true,
		},
		{
			name:    "a value wider than the column is rejected",
			iceType: "fixed[2]",
			value:   raw,
			wantErr: true,
		},
		{
			name:    "a number into a binary column travels as its text",
			iceType: "binary",
			value:   42,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: []byte("42")},
		},
		{
			name:    "utf-8 bytes into a string column become text",
			iceType: "string",
			value:   []byte("abc"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: fmt.Sprintf("%v", []byte("abc"))},
		},
		{
			name:    "a number into a string column becomes text",
			iceType: "string",
			value:   42,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "42"},
		},
		{
			name:    "a date written as text is its days from 1970",
			iceType: "date",
			value:   "2024-01-02",
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 19724},
		},
		{
			name:    "a date is its days from 1970",
			iceType: "date",
			value:   typeutils.NewDate(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 19724},
		},
		{
			name:    "a date before 1970 counts back",
			iceType: "date",
			value:   typeutils.NewDate(time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: -1},
		},
		{
			name:    "a timestamp without zone is its wall clock as micros",
			iceType: "timestamp",
			value:   typeutils.NewTimestampNTZ(time.Date(2024, 1, 2, 3, 4, 5, 0, time.FixedZone("IST", 19800))),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "a wall clock into a timestamptz column is read as UTC",
			iceType: "timestamptz",
			value:   typeutils.NewTimestampNTZ(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "a date into a timestamptz column is its midnight UTC",
			iceType: "timestamptz",
			value:   typeutils.NewDate(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC).UnixMicro()},
		},
		{
			name:    "a value that is not a date is rejected",
			iceType: "date",
			value:   true,
			wantErr: true,
		},
		{
			name:    "bytes that are not utf-8",
			iceType: "string",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: fmt.Sprintf("%v", raw)},
		},
		{
			name:    "a value that is not a boolean is rejected",
			iceType: "boolean",
			value:   map[string]any{"a": 1},
			wantErr: true,
		},
		{
			name:    "a value that is not an int is rejected",
			iceType: "int",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a long is rejected",
			iceType: "long",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a float is rejected",
			iceType: "float",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a double is rejected",
			iceType: "double",
			value:   "abc",
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fv, err := toProtoFieldValue(tc.iceType, tc.value)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, fv.GetValue())
		})
	}
}

func TestRawDataColumnBuffer(t *testing.T) {
	record := types.RawRecord{
		Data:         map[string]any{"blob": []byte{0xff, 0x00}},
		OlakeColumns: map[string]any{constants.OlakeID: "abc"},
	}
	protoSchema := []*proto.IcebergPayload_SchemaField{
		{Key: constants.OlakeID, IceType: "string"},
		{Key: constants.StringifiedData, IceType: "string"},
		{Key: "absent", IceType: "string"},
	}

	values, err := RawDataColumnBuffer(record, protoSchema)
	require.NoError(t, err)
	require.Len(t, values, 3)

	assert.Equal(t, &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "abc"}, values[0].GetValue())
	assert.Equal(t,
		&proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: `{"blob":"/wA="}`},
		values[1].GetValue(),
		"the denormalized column is json, so raw bytes travel base64 encoded and stay valid utf-8")
	assert.Nil(t, values[2], "a schema field the record does not carry is sent unset")
}
