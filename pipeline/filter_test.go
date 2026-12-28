package pipeline

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// filterColumns is the discovered schema of the filter parity stream.
var filterColumns = map[string]types.DataType{
	"i":  types.Int64,
	"n":  types.Int32,
	"f":  types.Float64,
	"g":  types.Float32,
	"s":  types.String,
	"b":  types.Bool,
	"ts": types.TimestampMicro,
	"d":  types.DecimalOf(10, 2),
}

// filterRows covers every kind of value the filter meets: nulls in every column, NaN and
// infinities, -0, empty strings, unicode, booleans both ways, deletes and a column ("m") whose
// values mix ints and strings, which a batch converts to string.
func filterRows(t *testing.T) []types.RawRecord {
	t.Helper()
	ts := func(d int) time.Time { return time.Date(2024, 1, d, 10, 0, 0, 0, time.UTC) }
	dec := func(s string) typeutils.Decimal { return decimal(t, types.DecimalOf(10, 2), s) }
	return []types.RawRecord{
		row(0, "c", map[string]any{"i": int64(5), "n": int32(1), "f": 1.5, "g": float32(1.5), "s": "apple", "b": true, "ts": ts(1), "d": dec("1.50"), "m": int64(10)}),
		row(1, "c", map[string]any{"i": int64(-3), "n": int32(-7), "f": math.NaN(), "g": float32(math.NaN()), "s": "Banana", "b": false, "ts": ts(2), "d": dec("-2.25"), "m": "x"}),
		row(2, "u", map[string]any{"i": nil, "n": nil, "f": nil, "g": nil, "s": nil, "b": nil, "ts": nil, "d": nil, "m": nil}),
		row(3, "d", map[string]any{"i": int64(10), "n": int32(0), "f": math.Copysign(0, -1), "g": float32(0), "s": "", "b": true, "ts": ts(3), "d": dec("1.5"), "m": int64(9)}),
		row(4, "r", map[string]any{"i": int64(5), "n": int32(100), "f": math.Inf(1), "g": float32(math.Inf(-1)), "s": "apple pie", "b": false, "ts": ts(1), "d": dec("99999999.99")}),
		row(5, "c", map[string]any{"i": int64(0), "n": int32(1), "f": -2.5, "g": float32(3.25), "s": "ünïcödé 世界", "b": true, "ts": ts(31), "d": dec("0")}),
		row(6, "d", map[string]any{"i": nil, "f": 7.0, "s": "zebra", "ts": ts(2), "m": "10"}),
		row(7, "u", map[string]any{"i": int64(math.MaxInt64), "n": int32(math.MinInt32), "f": 1e300, "s": "apple", "b": false, "d": dec("-0.01")}),
	}
}

// todayFilter runs the v1 reference on rows: todayConvert, then todayFilterRecords with the batch's
// fields. It returns the kept rows' IDs.
func todayFilter(t *testing.T, stream *types.ConfiguredStream, rows []types.RawRecord, keepDeletes bool,
) ([]string, error) {
	t.Helper()
	fields, converted := todayConvert(t, stream, rows)
	records := make([]types.RawRecord, len(rows))
	for i := range rows {
		records[i] = types.RawRecord{Data: converted[i], OlakeColumns: rows[i].OlakeColumns}
	}
	filter, legacy, err := stream.GetFilter()
	require.NoError(t, err)
	kept, err := todayFilterRecords(records, filter, legacy, fields, stream.ResolveColumnName, keepDeletes)
	if err != nil {
		return nil, err
	}
	result := make([]string, len(kept))
	for i, record := range kept {
		result[i], _ = record.OlakeColumns[constants.OlakeID].(string)
	}
	return result, nil
}

// v2Filter pushes rows through one filtering Thread, as one batch, and returns the committed
// rows' IDs and the RecordsFiltered count.
func v2Filter(t *testing.T, stream *types.ConfiguredStream, rows []types.RawRecord, keepDeletes bool,
) ([]string, int64, error) {
	t.Helper()
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, int64(len(rows)+1), stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{ThreadID: "f", ApplyFilter: true, KeepDeletesThroughFilter: keepDeletes})
	for _, record := range rows {
		require.NoError(t, thread.Push(context.Background(), record, 1))
	}
	if err := thread.Close(context.Background(), &types.MetadataState{}); err != nil {
		return nil, 0, err
	}
	return ids(committedRows(engine.table(stream.ID()))), pool.GetStats().RecordsFiltered.Load(), nil
}

// assertFilterParity checks that the pipeline keeps exactly the rows the v1 reference keeps, in order,
// and counts the rest as filtered.
func assertFilterParity(t *testing.T, logical string, keepDeletes bool, conds ...types.FilterCondition) {
	t.Helper()
	stream := testStream("filtered", filterColumns, withFilter(logical, conds...))
	rows := filterRows(t)
	want, wantErr := todayFilter(t, stream, rows, keepDeletes)
	got, filtered, err := v2Filter(t, stream, rows, keepDeletes)
	if wantErr != nil {
		require.Errorf(t, err, "today failed with %v", wantErr)
		return
	}
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, int64(len(rows)-len(want)), filtered)
}

func TestFilterParityEveryOperatorAndType(t *testing.T) {
	ops := []string{"=", "!=", "<", "<=", ">", ">="}
	values := map[string][]any{
		"i":  {5.0, "5", -3.0, 0.0, 4.5, "10", float64(math.MaxInt64), nil},
		"n":  {1.0, "0", -7.0, 100.5, nil},
		"f":  {1.5, "1.5", 0.0, -2.5, 7.0, "NaN", "Inf", "-Inf", 1e300, nil},
		"g":  {1.5, 3.25, 0.0, "NaN", "-Inf", nil},
		"s":  {"apple", "Banana", "", "apple pie", "ünïcödé 世界", 10.0, "zebra", nil},
		"b":  {true, false, "true", "false", nil},
		"ts": {"2024-01-02T10:00:00Z", "2024-01-01", "2024-01-31T10:00:00+00:00", "2024-01-02 10:00:00", nil},
		"d":  {"1.5", "1.50", 1.5, "-2.25", "0", "-0.01", "99999999.99", "1.505", "123456789012.345", nil},
		"m":  {"10", 10.0, "9", "x", nil},
	}
	for columnName, vals := range values {
		for _, operator := range ops {
			for _, value := range vals {
				t.Run(columnName+operator+typeName(value), func(t *testing.T) {
					assertFilterParity(t, "", false, types.FilterCondition{Column: columnName, Operator: operator, Value: value})
				})
			}
		}
	}
}

// typeName names a subtest by its filter value.
func typeName(value any) string {
	switch typedValue := value.(type) {
	case nil:
		return "null"
	case string:
		return "'" + typedValue + "'"
	}
	return fmt.Sprint(value)
}

func TestFilterParityAndOr(t *testing.T) {
	cases := []struct {
		testName string
		logical  string
		conds    []types.FilterCondition
	}{
		{"and", "and", []types.FilterCondition{{Column: "i", Operator: ">", Value: 0.0}, {Column: "s", Operator: "=", Value: "apple"}}},
		{"AND upper", "AND", []types.FilterCondition{{Column: "i", Operator: ">=", Value: -3.0}, {Column: "b", Operator: "=", Value: false}}},
		{"default is and", "", []types.FilterCondition{{Column: "f", Operator: "<", Value: 2.0}, {Column: "g", Operator: ">", Value: 0.0}}},
		{"or", "or", []types.FilterCondition{{Column: "i", Operator: ">", Value: 5.0}, {Column: "s", Operator: "=", Value: "apple"}}},
		{"OR upper", "OR", []types.FilterCondition{{Column: "b", Operator: "=", Value: true}, {Column: "f", Operator: "=", Value: "NaN"}}},
		// GetFilter reformats " OR " to "_or_", which is not OR, so the conditions are ANDed.
		{"padded or is and", " OR ", []types.FilterCondition{{Column: "i", Operator: ">", Value: 5.0}, {Column: "s", Operator: "=", Value: "apple"}}},
		{"or with nulls", "or", []types.FilterCondition{{Column: "i", Operator: "=", Value: nil}, {Column: "s", Operator: "!=", Value: nil}}},
		{"and with nulls", "and", []types.FilterCondition{{Column: "i", Operator: "!=", Value: 5.0}, {Column: "d", Operator: "!=", Value: nil}}},
		{"or of null orderings", "or", []types.FilterCondition{{Column: "i", Operator: "<", Value: nil}, {Column: "s", Operator: ">", Value: nil}}},
		{"or same column", "or", []types.FilterCondition{{Column: "i", Operator: "<", Value: 0.0}, {Column: "i", Operator: ">", Value: 5.0}}},
		{"and over NaN", "and", []types.FilterCondition{{Column: "f", Operator: ">=", Value: 1.5}, {Column: "f", Operator: "<=", Value: 1.5}}},
		{"or bools ordered", "or", []types.FilterCondition{{Column: "b", Operator: "<", Value: true}, {Column: "b", Operator: ">", Value: true}}},
		{"unknown operator and", "and", []types.FilterCondition{{Column: "i", Operator: "~", Value: 5.0}, {Column: "s", Operator: "=", Value: "apple"}}},
		{"unknown operator or", "or", []types.FilterCondition{{Column: "i", Operator: "LIKE", Value: 5.0}, {Column: "s", Operator: "=", Value: "apple"}}},
		{"unknown operator against null", "or", []types.FilterCondition{{Column: "i", Operator: "==", Value: nil}}},
		{"three conditions", "or", []types.FilterCondition{
			{Column: "ts", Operator: "<", Value: "2024-01-02"}, {Column: "d", Operator: ">", Value: "100"}, {Column: "m", Operator: "=", Value: "x"},
		}},
	}
	for _, keepDeletes := range []bool{false, true} {
		for _, testCase := range cases {
			t.Run(fmt.Sprintf("%s/keepDeletes=%t", testCase.testName, keepDeletes), func(t *testing.T) {
				assertFilterParity(t, testCase.logical, keepDeletes, testCase.conds...)
			})
		}
	}
}

func TestFilterParityKeepDeletesEveryOperator(t *testing.T) {
	for _, operator := range []string{"=", "!=", "<", "<=", ">", ">=", "?"} {
		for _, value := range []any{5.0, nil} {
			t.Run(operator+typeName(value), func(t *testing.T) {
				assertFilterParity(t, "", true, types.FilterCondition{Column: "i", Operator: operator, Value: value})
			})
		}
	}
}

func TestFilterParityErrors(t *testing.T) {
	cases := []struct {
		testName string
		cond     types.FilterCondition
		want     string
	}{
		{"missing column", types.FilterCondition{Column: "nope", Operator: "=", Value: 1.0}, "filter column [nope] missing from schema"},
		{"value that doesn't parse", types.FilterCondition{Column: "i", Operator: "=", Value: "abc"}, "failed to parse filter value for column [i]"},
		{"bool that doesn't parse", types.FilterCondition{Column: "b", Operator: "=", Value: "maybe"}, "failed to parse filter value for column [b]"},
		{"time that doesn't parse", types.FilterCondition{Column: "ts", Operator: ">", Value: "yesterday"}, "failed to parse filter value for column [ts]"},
	}
	for _, testCase := range cases {
		t.Run(testCase.testName, func(t *testing.T) {
			stream := testStream("filtered", filterColumns, withFilter("", testCase.cond))
			rows := filterRows(t)
			_, todayErr := todayFilter(t, stream, rows, false)
			require.Error(t, todayErr)
			_, _, err := v2Filter(t, stream, rows, false)
			require.ErrorContains(t, err, testCase.want)
		})
	}
}

// A batch of deletes alone, kept through the filter, never reads the filter's columns, so a
// filter column the batch lacks is no error.
func TestFilterOnlyDeletesSkipFilterColumns(t *testing.T) {
	stream := testStream("deletes", nil, withFilter("", types.FilterCondition{Column: "nope", Operator: "=", Value: 1.0}))
	rows := []types.RawRecord{row(0, "d", map[string]any{"a": 1}), row(1, "d", map[string]any{"a": 2})}
	want, err := todayFilter(t, stream, rows, true)
	require.NoError(t, err)
	got, filtered, err := v2Filter(t, stream, rows, true)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, []string{"0", "1"}, got)
	assert.Zero(t, filtered)

	// Without keepDeletes the column is read and missing.
	_, _, err = v2Filter(t, stream, rows, false)
	require.ErrorContains(t, err, "filter column [nope] missing from schema")
}

func TestFilterKeepsSourceOrderAcrossChunks(t *testing.T) {
	withGOMAXPROCS(t, 4)
	stream := testStream("chunks", map[string]types.DataType{"v": types.Int64},
		withFilter("or", types.FilterCondition{Column: "v", Operator: "<", Value: 100.0},
			types.FilterCondition{Column: "v", Operator: ">=", Value: 1900.0}))
	rows := make([]types.RawRecord, 2000)
	for i := range rows {
		rows[i] = row(i, "c", map[string]any{"v": int64(i)})
	}
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, int64(len(rows)), stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{ApplyFilter: true})
	for _, record := range rows {
		require.NoError(t, thread.Push(context.Background(), record, 1))
	}
	require.NoError(t, thread.Close(context.Background(), &types.MetadataState{}))
	table := engine.table(stream.ID())
	assert.Equal(t, append(seqIDs(0, 100), seqIDs(1900, 100)...), ids(committedRows(table)))
	assert.Equal(t, int64(1800), pool.GetStats().RecordsFiltered.Load())
	writer := table.writerList()[0]
	// Four chunks of 500 rows, each filtered on its own: the two middle ones keep no row and are
	// never written.
	assert.Equal(t, 2, writer.writes)
	for _, record := range writer.records { // the filter keeps the table's schema and field IDs
		assert.True(t, record.Schema().Equal(table.Schema()))
	}
}

func TestFilterAllRowsFilteredWritesNothingAndCommits(t *testing.T) {
	stream := testStream("none", map[string]types.DataType{"v": types.Int64},
		withFilter("", types.FilterCondition{Column: "v", Operator: ">", Value: 1000.0}))
	engine := &fakeEngine{}
	pool := newTestPool(t, engine, 2, stream)
	thread := newTestThread(t, pool, stream, ThreadOptions{ApplyFilter: true})
	for i := range 5 {
		require.NoError(t, thread.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), 1))
	}
	state := &types.MetadataState{}
	require.NoError(t, thread.Close(context.Background(), state))
	table := engine.table(stream.ID())
	writer := table.writerList()[0]
	assert.Zero(t, writer.writes)
	require.Len(t, table.commits(), 1)
	assert.Same(t, state, table.commits()[0].state)
	assert.Equal(t, int64(5), pool.GetStats().RecordsFiltered.Load())
	assert.Equal(t, int64(5), pool.GetStats().ReadCount.Load())
}

func TestFilterNotAppliedWithoutOption(t *testing.T) {
	stream := testStream("off", map[string]types.DataType{"v": types.Int64},
		withFilter("", types.FilterCondition{Column: "v", Operator: ">", Value: 1000.0}))
	table := runV2(t, &fakeEngine{}, stream, 10, []types.RawRecord{row(0, "c", map[string]any{"v": int64(1)})})
	assert.Equal(t, []string{"0"}, ids(committedRows(table)))
}

func TestCompileFilter(t *testing.T) {
	cond := types.FilterCondition{Column: "Mixed Case", Operator: "=", Value: 1.0}

	filter, err := compileFilter(testStream("x", nil, withFilter("Or", cond)), false)
	require.NoError(t, err)
	require.NotNil(t, filter)
	assert.True(t, filter.or)
	require.Len(t, filter.conditions, 1)
	assert.Equal(t, "mixed_case", filter.conditions[0].Column, "column resolved to its destination name")

	filter, err = compileFilter(testStream("x", nil, withFilter("and", cond)), false)
	require.NoError(t, err)
	assert.False(t, filter.or)

	// A raw table is never filtered.
	filter, err = compileFilter(testStream("x", nil, withFilter("and", cond)), true)
	require.NoError(t, err)
	assert.Nil(t, filter)

	// No filter, and a legacy filter (pushed down to the source), do nothing here.
	filter, err = compileFilter(testStream("x", nil), false)
	require.NoError(t, err)
	assert.Nil(t, filter)
	legacy := testStream("x", nil)
	legacy.StreamMetadata.Filter = `a > 3 and b = "x"`
	filter, err = compileFilter(legacy, false)
	require.NoError(t, err)
	assert.Nil(t, filter)

	// A structured filter on a raw stream: GetFilter ignores it without normalization.
	filter, err = compileFilter(testStream("x", nil, withRaw(), withFilter("and", cond)), false)
	require.NoError(t, err)
	assert.Nil(t, filter)

	// A legacy filter that doesn't parse fails, as a configuration error.
	bad := testStream("x", nil)
	bad.StreamMetadata.Filter = "a >>> 3"
	_, err = compileFilter(bad, false)
	require.ErrorContains(t, err, "stream[db.x]: failed to parse filter")
	assert.Equal(t, errs.ConfigInvalid, errs.From(err).Category)
}

// keepMask on a hand-built record: Kleene logic never turns a null into a keep.
func TestKeepMaskNullsDrop(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(compute.SetExecCtx(context.Background(), serialExec), mem)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	recordBuilder := array.NewRecordBuilder(mem, schema)
	defer recordBuilder.Release()
	recordBuilder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 0, 3, 0}, []bool{true, false, true, false})
	recordBuilder.Field(1).(*array.StringBuilder).AppendValues([]string{"c", "d", "d", ""}, []bool{true, true, true, false})
	record := recordBuilder.NewRecordBatch()
	defer record.Release()

	mask := func(filter *rowFilter, keepDeletes bool) []any {
		t.Helper()
		mask, err := filter.keepMask(ctx, record, keepDeletes)
		require.NoError(t, err)
		defer mask.Release()
		result := make([]any, mask.Len())
		for i := range result {
			result[i] = goValue(mask, i)
		}
		return result
	}
	gt := types.FilterCondition{Column: "a", Operator: ">", Value: 2.0}
	notNull := types.FilterCondition{Column: "a", Operator: "!=", Value: nil}
	assert.Equal(t, []any{false, nil, true, nil}, mask(&rowFilter{conditions: []types.FilterCondition{gt}}, false))
	assert.Equal(t, []any{false, true, true, nil}, mask(&rowFilter{conditions: []types.FilterCondition{gt}}, true),
		"a delete passes; a null _op_type is no delete")
	assert.Equal(t, []any{false, false, true, false},
		mask(&rowFilter{conditions: []types.FilterCondition{gt, notNull}}, false), "null AND false is false")
	assert.Equal(t, []any{true, nil, true, nil},
		mask(&rowFilter{conditions: []types.FilterCondition{gt, notNull}, or: true}, false), "null OR false stays null")
}

func TestFilterScalarTypes(t *testing.T) {
	cases := []struct {
		testName  string
		arrowType arrow.DataType
		value     any
		want      arrow.DataType
		null      bool
	}{
		{"int into long", arrow.PrimitiveTypes.Int64, 5.0, arrow.PrimitiveTypes.Int64, false},
		{"text into int", arrow.PrimitiveTypes.Int32, "7", arrow.PrimitiveTypes.Int32, false},
		{"null value", arrow.PrimitiveTypes.Int64, nil, arrow.PrimitiveTypes.Int64, true},
		{"time in a zoned column", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, "2024-01-01", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, false},
		{"day in a date column", arrow.FixedWidthTypes.Date32, "2024-03-10", arrow.FixedWidthTypes.Date32, false},
		{"wall clock in a column without zone", &arrow.TimestampType{Unit: arrow.Microsecond}, "2024-03-10 10:00:00", &arrow.TimestampType{Unit: arrow.Microsecond}, false},
		{"decimal that fits", &arrow.Decimal128Type{Precision: 10, Scale: 2}, "1.5", &arrow.Decimal128Type{Precision: 10, Scale: 2}, false},
		{"decimal with more digits", &arrow.Decimal128Type{Precision: 10, Scale: 2}, "1.505", &arrow.Decimal256Type{Precision: 4, Scale: 3}, false},
		{"bytes of the fixed width", &arrow.FixedSizeBinaryType{ByteWidth: 2}, "abcd", &arrow.FixedSizeBinaryType{ByteWidth: 2}, false},
		{"bytes of another width", &arrow.FixedSizeBinaryType{ByteWidth: 2}, "abcdef", arrow.BinaryTypes.Binary, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.testName, func(t *testing.T) {
			scalarValue, err := filterScalar(testCase.arrowType, testCase.value)
			require.NoError(t, err)
			assert.Truef(t, arrow.TypeEqual(testCase.want, scalarValue.DataType()), "type %s", scalarValue.DataType())
			assert.Equal(t, !testCase.null, scalarValue.IsValid())
		})
	}
	_, err := filterScalar(arrow.PrimitiveTypes.Int64, "x")
	require.Error(t, err)
}

// TestFilterDateColumns filters a date and a date-time column without zone on the values a source
// sends for them.
func TestFilterDateColumns(t *testing.T) {
	day := func(d int) typeutils.Date { return typeutils.NewDate(time.Date(2024, 3, d, 0, 0, 0, 0, time.UTC)) }
	cases := []struct {
		testName   string
		columnType types.DataType
		cond       types.FilterCondition
		rows       []types.RawRecord
		want       []string
	}{
		{
			testName: "date", columnType: types.Date,
			cond: types.FilterCondition{Column: "v", Operator: ">=", Value: "2024-03-10"},
			rows: []types.RawRecord{row(0, "c", map[string]any{"v": day(9)}), row(1, "c", map[string]any{"v": day(10)}),
				row(2, "c", map[string]any{"v": day(11)})},
			want: []string{"1", "2"},
		},
		{
			testName: "timestamp without zone", columnType: types.DateTime,
			cond: types.FilterCondition{Column: "v", Operator: "=", Value: "2024-03-10 10:00:00"},
			rows: []types.RawRecord{
				row(0, "c", map[string]any{"v": typeutils.NewDateTime(time.Date(2024, 3, 10, 9, 59, 59, 0, time.UTC))}),
				row(1, "c", map[string]any{"v": typeutils.NewDateTime(time.Date(2024, 3, 10, 10, 0, 0, 0, time.UTC))}),
			},
			want: []string{"1"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.testName, func(t *testing.T) {
			stream := testStream("dates", map[string]types.DataType{"v": testCase.columnType}, withFilter("AND", testCase.cond))
			got, filtered, err := v2Filter(t, stream, testCase.rows, false)
			require.NoError(t, err)
			assert.Equal(t, testCase.want, got)
			assert.Equal(t, int64(len(testCase.rows)-len(testCase.want)), filtered)
		})
	}
}
