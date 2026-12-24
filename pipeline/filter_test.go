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
func todayFilter(t *testing.T, s *types.ConfiguredStream, rows []types.RawRecord, keepDeletes bool,
) ([]string, error) {
	t.Helper()
	fields, converted := todayConvert(t, s, rows)
	records := make([]types.RawRecord, len(rows))
	for i := range rows {
		records[i] = types.RawRecord{Data: converted[i], OlakeColumns: rows[i].OlakeColumns}
	}
	filter, legacy, err := s.GetFilter()
	require.NoError(t, err)
	kept, err := todayFilterRecords(records, filter, legacy, fields, s.ResolveColumnName, keepDeletes)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(kept))
	for i, r := range kept {
		out[i], _ = r.OlakeColumns[constants.OlakeID].(string)
	}
	return out, nil
}

// v2Filter pushes rows through one filtering Thread, as one batch, and returns the committed
// rows' IDs and the RecordsFiltered count.
func v2Filter(t *testing.T, s *types.ConfiguredStream, rows []types.RawRecord, keepDeletes bool,
) ([]string, int64, error) {
	t.Helper()
	e := &fakeEngine{}
	p := newTestPool(t, e, int64(len(rows)+1), s)
	th := newTestThread(t, p, s, WithThreadID("f"), WithApplyFilter(true),
		WithKeepDeletesThroughFilter(keepDeletes))
	for _, r := range rows {
		require.NoError(t, th.Push(context.Background(), r, 1))
	}
	if err := th.Close(context.Background(), &types.MetadataState{}); err != nil {
		return nil, 0, err
	}
	return ids(committedRows(e.table(s.ID()))), p.GetStats().RecordsFiltered.Load(), nil
}

// assertFilterParity checks that the pipeline keeps exactly the rows the v1 reference keeps, in order,
// and counts the rest as filtered.
func assertFilterParity(t *testing.T, logical string, keepDeletes bool, conds ...types.FilterCondition) {
	t.Helper()
	s := testStream("filtered", filterColumns, withFilter(logical, conds...))
	rows := filterRows(t)
	want, wantErr := todayFilter(t, s, rows, keepDeletes)
	got, filtered, err := v2Filter(t, s, rows, keepDeletes)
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
	for col, vals := range values {
		for _, op := range ops {
			for _, v := range vals {
				t.Run(col+op+typeName(v), func(t *testing.T) {
					assertFilterParity(t, "", false, types.FilterCondition{Column: col, Operator: op, Value: v})
				})
			}
		}
	}
}

// typeName names a subtest by its filter value.
func typeName(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case string:
		return "'" + v + "'"
	}
	return fmt.Sprint(v)
}

func TestFilterParityAndOr(t *testing.T) {
	cases := []struct {
		name    string
		logical string
		conds   []types.FilterCondition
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
		for _, c := range cases {
			t.Run(fmt.Sprintf("%s/keepDeletes=%t", c.name, keepDeletes), func(t *testing.T) {
				assertFilterParity(t, c.logical, keepDeletes, c.conds...)
			})
		}
	}
}

func TestFilterParityKeepDeletesEveryOperator(t *testing.T) {
	for _, op := range []string{"=", "!=", "<", "<=", ">", ">=", "?"} {
		for _, v := range []any{5.0, nil} {
			t.Run(op+typeName(v), func(t *testing.T) {
				assertFilterParity(t, "", true, types.FilterCondition{Column: "i", Operator: op, Value: v})
			})
		}
	}
}

func TestFilterParityErrors(t *testing.T) {
	cases := []struct {
		name string
		cond types.FilterCondition
		want string
	}{
		{"missing column", types.FilterCondition{Column: "nope", Operator: "=", Value: 1.0}, "filter column [nope] missing from schema"},
		{"value that doesn't parse", types.FilterCondition{Column: "i", Operator: "=", Value: "abc"}, "failed to parse filter value for column [i]"},
		{"bool that doesn't parse", types.FilterCondition{Column: "b", Operator: "=", Value: "maybe"}, "failed to parse filter value for column [b]"},
		{"time that doesn't parse", types.FilterCondition{Column: "ts", Operator: ">", Value: "yesterday"}, "failed to parse filter value for column [ts]"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := testStream("filtered", filterColumns, withFilter("", c.cond))
			rows := filterRows(t)
			_, todayErr := todayFilter(t, s, rows, false)
			require.Error(t, todayErr)
			_, _, err := v2Filter(t, s, rows, false)
			require.ErrorContains(t, err, c.want)
		})
	}
}

// A batch of deletes alone, kept through the filter, never reads the filter's columns, so a
// filter column the batch lacks is no error.
func TestFilterOnlyDeletesSkipFilterColumns(t *testing.T) {
	s := testStream("deletes", nil, withFilter("", types.FilterCondition{Column: "nope", Operator: "=", Value: 1.0}))
	rows := []types.RawRecord{row(0, "d", map[string]any{"a": 1}), row(1, "d", map[string]any{"a": 2})}
	want, err := todayFilter(t, s, rows, true)
	require.NoError(t, err)
	got, filtered, err := v2Filter(t, s, rows, true)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, []string{"0", "1"}, got)
	assert.Zero(t, filtered)

	// Without keepDeletes the column is read and missing.
	_, _, err = v2Filter(t, s, rows, false)
	require.ErrorContains(t, err, "filter column [nope] missing from schema")
}

func TestFilterKeepsSourceOrderAcrossChunks(t *testing.T) {
	withGOMAXPROCS(t, 4)
	s := testStream("chunks", map[string]types.DataType{"v": types.Int64},
		withFilter("or", types.FilterCondition{Column: "v", Operator: "<", Value: 100.0},
			types.FilterCondition{Column: "v", Operator: ">=", Value: 1900.0}))
	rows := make([]types.RawRecord, 2000)
	for i := range rows {
		rows[i] = row(i, "c", map[string]any{"v": int64(i)})
	}
	e := &fakeEngine{}
	p := newTestPool(t, e, int64(len(rows)), s)
	th := newTestThread(t, p, s, WithApplyFilter(true))
	for _, r := range rows {
		require.NoError(t, th.Push(context.Background(), r, 1))
	}
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	table := e.table(s.ID())
	assert.Equal(t, append(seqIDs(0, 100), seqIDs(1900, 100)...), ids(committedRows(table)))
	assert.Equal(t, int64(1800), p.GetStats().RecordsFiltered.Load())
	w := table.writerList()[0]
	// Four chunks of 500 rows, each filtered on its own: the two middle ones keep no row and are
	// never written.
	assert.Equal(t, 2, w.writes)
	for _, rec := range w.records { // the filter keeps the table's schema and field IDs
		assert.True(t, rec.Schema().Equal(table.Schema()))
	}
}

func TestFilterAllRowsFilteredWritesNothingAndCommits(t *testing.T) {
	s := testStream("none", map[string]types.DataType{"v": types.Int64},
		withFilter("", types.FilterCondition{Column: "v", Operator: ">", Value: 1000.0}))
	e := &fakeEngine{}
	p := newTestPool(t, e, 2, s)
	th := newTestThread(t, p, s, WithApplyFilter(true))
	for i := range 5 {
		require.NoError(t, th.Push(context.Background(), row(i, "c", map[string]any{"v": int64(i)}), 1))
	}
	state := &types.MetadataState{}
	require.NoError(t, th.Close(context.Background(), state))
	table := e.table(s.ID())
	w := table.writerList()[0]
	assert.Zero(t, w.writes)
	require.Len(t, table.commits(), 1)
	assert.Same(t, state, table.commits()[0].state)
	assert.Equal(t, int64(5), p.GetStats().RecordsFiltered.Load())
	assert.Equal(t, int64(5), p.GetStats().ReadCount.Load())
}

func TestFilterNotAppliedWithoutOption(t *testing.T) {
	s := testStream("off", map[string]types.DataType{"v": types.Int64},
		withFilter("", types.FilterCondition{Column: "v", Operator: ">", Value: 1000.0}))
	table := runV2(t, &fakeEngine{}, s, 10, []types.RawRecord{row(0, "c", map[string]any{"v": int64(1)})})
	assert.Equal(t, []string{"0"}, ids(committedRows(table)))
}

func TestCompileFilter(t *testing.T) {
	cond := types.FilterCondition{Column: "Mixed Case", Operator: "=", Value: 1.0}

	f, err := compileFilter(testStream("x", nil, withFilter("Or", cond)), false)
	require.NoError(t, err)
	require.NotNil(t, f)
	assert.True(t, f.or)
	require.Len(t, f.conds, 1)
	assert.Equal(t, "mixed_case", f.conds[0].Column, "column resolved to its destination name")

	f, err = compileFilter(testStream("x", nil, withFilter("and", cond)), false)
	require.NoError(t, err)
	assert.False(t, f.or)

	// A raw table is never filtered.
	f, err = compileFilter(testStream("x", nil, withFilter("and", cond)), true)
	require.NoError(t, err)
	assert.Nil(t, f)

	// No filter, and a legacy filter (pushed down to the source), do nothing here.
	f, err = compileFilter(testStream("x", nil), false)
	require.NoError(t, err)
	assert.Nil(t, f)
	legacy := testStream("x", nil)
	legacy.StreamMetadata.Filter = `a > 3 and b = "x"`
	f, err = compileFilter(legacy, false)
	require.NoError(t, err)
	assert.Nil(t, f)

	// A structured filter on a raw stream: GetFilter ignores it without normalization.
	f, err = compileFilter(testStream("x", nil, withRaw(), withFilter("and", cond)), false)
	require.NoError(t, err)
	assert.Nil(t, f)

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
	rb := array.NewRecordBuilder(mem, schema)
	defer rb.Release()
	rb.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 0, 3, 0}, []bool{true, false, true, false})
	rb.Field(1).(*array.StringBuilder).AppendValues([]string{"c", "d", "d", ""}, []bool{true, true, true, false})
	rec := rb.NewRecordBatch()
	defer rec.Release()

	mask := func(f *rowFilter, keepDeletes bool) []any {
		t.Helper()
		m, err := f.keepMask(ctx, rec, keepDeletes)
		require.NoError(t, err)
		defer m.Release()
		out := make([]any, m.Len())
		for i := range out {
			out[i] = goValue(m, i)
		}
		return out
	}
	gt := types.FilterCondition{Column: "a", Operator: ">", Value: 2.0}
	notNull := types.FilterCondition{Column: "a", Operator: "!=", Value: nil}
	assert.Equal(t, []any{false, nil, true, nil}, mask(&rowFilter{conds: []types.FilterCondition{gt}}, false))
	assert.Equal(t, []any{false, true, true, nil}, mask(&rowFilter{conds: []types.FilterCondition{gt}}, true),
		"a delete passes; a null _op_type is no delete")
	assert.Equal(t, []any{false, false, true, false},
		mask(&rowFilter{conds: []types.FilterCondition{gt, notNull}}, false), "null AND false is false")
	assert.Equal(t, []any{true, nil, true, nil},
		mask(&rowFilter{conds: []types.FilterCondition{gt, notNull}, or: true}, false), "null OR false stays null")
}

func TestFilterScalarTypes(t *testing.T) {
	cases := []struct {
		name string
		typ  arrow.DataType
		val  any
		want arrow.DataType
		null bool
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
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sc, err := filterScalar(c.typ, c.val)
			require.NoError(t, err)
			assert.Truef(t, arrow.TypeEqual(c.want, sc.DataType()), "type %s", sc.DataType())
			assert.Equal(t, !c.null, sc.IsValid())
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
		name string
		col  types.DataType
		cond types.FilterCondition
		rows []types.RawRecord
		want []string
	}{
		{
			name: "date", col: types.Date,
			cond: types.FilterCondition{Column: "v", Operator: ">=", Value: "2024-03-10"},
			rows: []types.RawRecord{row(0, "c", map[string]any{"v": day(9)}), row(1, "c", map[string]any{"v": day(10)}),
				row(2, "c", map[string]any{"v": day(11)})},
			want: []string{"1", "2"},
		},
		{
			name: "timestamp without zone", col: types.DateTime,
			cond: types.FilterCondition{Column: "v", Operator: "=", Value: "2024-03-10 10:00:00"},
			rows: []types.RawRecord{
				row(0, "c", map[string]any{"v": typeutils.NewDateTime(time.Date(2024, 3, 10, 9, 59, 59, 0, time.UTC))}),
				row(1, "c", map[string]any{"v": typeutils.NewDateTime(time.Date(2024, 3, 10, 10, 0, 0, 0, time.UTC))}),
			},
			want: []string{"1"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := testStream("dates", map[string]types.DataType{"v": c.col}, withFilter("AND", c.cond))
			got, filtered, err := v2Filter(t, s, c.rows, false)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
			assert.Equal(t, int64(len(c.rows)-len(c.want)), filtered)
		})
	}
}
