package typeutils

import (
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func streamColumn(t *testing.T, stream *types.Stream, column string) *types.Property {
	t.Helper()
	found, prop := stream.Schema.GetProperty(column)
	require.True(t, found, "column %s missing from schema", column)
	return prop
}

func TestResolveMarksAbsentFieldNullable(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	err := Resolve(stream,
		map[string]interface{}{"a": int32(1), "b": "x"},
		map[string]interface{}{"a": int32(2)},
	)
	require.NoError(t, err)
	assert.False(t, streamColumn(t, stream, "a").Nullable())
	assert.True(t, streamColumn(t, stream, "b").Nullable())
}

func TestResolveMarksLateFieldNullable(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	err := Resolve(stream,
		map[string]interface{}{"a": int32(1)},
		map[string]interface{}{"a": int32(2), "b": "x"},
	)
	require.NoError(t, err)
	assert.False(t, streamColumn(t, stream, "a").Nullable())
	assert.True(t, streamColumn(t, stream, "b").Nullable())
}

func TestResolveFieldChangingTypeAcrossRecords(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	err := Resolve(stream,
		map[string]interface{}{"a": int32(1)},
		map[string]interface{}{"a": "text"},
	)
	require.NoError(t, err)
	prop := streamColumn(t, stream, "a")
	assert.Equal(t, types.GetCommonAncestorType(types.Int32, types.String), prop.DataType())
	assert.False(t, prop.Nullable())
}

func TestSampleNullabilityPerRecordResolve(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	nullability := NewSampleNullability()

	records := []map[string]interface{}{
		{"a": int32(1), "b": "x"},
		{"a": int32(2)},
		{"a": int32(3), "b": "y", "c": true},
	}
	for _, record := range records {
		require.NoError(t, Resolve(stream, record))
		nullability.Observe(record)
	}
	nullability.Apply(stream)

	assert.False(t, streamColumn(t, stream, "a").Nullable(), "a is in every record")
	assert.True(t, streamColumn(t, stream, "b").Nullable(), "b is missing from one record")
	assert.True(t, streamColumn(t, stream, "c").Nullable(), "c only appears in the last record")
}

func TestSampleNullabilityLeavesUnobservedColumnsAlone(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	// a column declared outside the sampled records, for example by the driver
	stream.UpsertField("declared", types.String, false, false)

	nullability := NewSampleNullability()
	record := map[string]interface{}{"a": int32(1)}
	require.NoError(t, Resolve(stream, record))
	nullability.Observe(record)
	nullability.Apply(stream)

	assert.False(t, streamColumn(t, stream, "declared").Nullable())
	assert.False(t, streamColumn(t, stream, "a").Nullable())
}

func TestSampleNullabilityIgnoresNilRecords(t *testing.T) {
	stream := types.NewStream("t", "ns", nil)
	nullability := NewSampleNullability()

	record := map[string]interface{}{"a": int32(1)}
	require.NoError(t, Resolve(stream, record))
	nullability.Observe(record)
	nullability.Observe(nil)
	nullability.Apply(stream)

	assert.False(t, streamColumn(t, stream, "a").Nullable())
}
