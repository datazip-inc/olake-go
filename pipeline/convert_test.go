package pipeline

import (
	"context"
	encjson "encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// todayArrowType is the Iceberg type → Arrow map of earlier OLake versions, kept as the reference
// the pipeline's own map must agree with.
func todayArrowType(icebergType string) arrow.DataType {
	switch icebergType {
	case "boolean":
		return arrow.FixedWidthTypes.Boolean
	case "int":
		return arrow.PrimitiveTypes.Int32
	case "long":
		return arrow.PrimitiveTypes.Int64
	case "float":
		return arrow.PrimitiveTypes.Float32
	case "double":
		return arrow.PrimitiveTypes.Float64
	case "timestamptz":
		return arrow.FixedWidthTypes.Timestamp_us
	case "timestamp":
		return &arrow.TimestampType{Unit: arrow.Microsecond}
	case "date":
		return arrow.FixedWidthTypes.Date32
	case "binary":
		return arrow.BinaryTypes.Binary
	default:
		if width, isFixed := types.IcebergFixedWidth(icebergType); isFixed {
			return &arrow.FixedSizeBinaryType{ByteWidth: width}
		}
		if precision, scale, isDecimal := types.IcebergDecimalParams(icebergType); isDecimal {
			return &arrow.Decimal128Type{Precision: precision, Scale: scale}
		}
		return arrow.BinaryTypes.String
	}
}

// todayConvert is the oracle's normalized path (oracle_test.go): flatten with the OLake columns
// merged, seed the stream's discovered fields, process every record, then reformat.
func todayConvert(t *testing.T, s types.StreamInterface, rows []types.RawRecord) (todayFields, []types.Record) {
	t.Helper()
	fields := todayFields{}
	fields.fromSchema(s.Schema(), s.ResolveColumnName)
	fl := typeutils.NewFlattener(s.ResolveColumnName)
	out := make([]types.Record, len(rows))
	for i := range rows {
		flat := types.Record{}
		require.NoError(t, fl.Flatten(&rows[i], flat)) // OLake columns merged
		fields.process(flat)
		out[i] = flat
	}
	for _, rec := range out {
		require.NoError(t, fields.reformat(rec))
	}
	return fields, out
}

// todayValue is a value of an oracle-converted row in goValue's form.
func todayValue(v any) any {
	switch v := v.(type) {
	case time.Time:
		return v.UnixMicro()
	case typeutils.Decimal:
		return v.String()
	}
	return v
}

// sameValue compares two values in goValue's form; NaN equals NaN.
func sameValue(a, b any) bool {
	switch a := a.(type) {
	case float64:
		if b, ok := b.(float64); ok && math.IsNaN(a) && math.IsNaN(b) {
			return true
		}
	case float32:
		if b, ok := b.(float32); ok && math.IsNaN(float64(a)) && math.IsNaN(float64(b)) {
			return true
		}
	}
	return fmt.Sprint(a) == fmt.Sprint(b) && fmt.Sprintf("%T", a) == fmt.Sprintf("%T", b)
}

// runV2 pushes rows through one Thread of a fresh Pool and returns the table.
func runV2(t *testing.T, e *fakeEngine, s types.StreamInterface, batch int64, rows []types.RawRecord) *fakeTable {
	t.Helper()
	p := newTestPool(t, e, batch, s)
	th := newTestThread(t, p, s, WithThreadID("t1"))
	for _, r := range rows {
		require.NoError(t, th.Push(context.Background(), r, 10))
	}
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	return e.table(s.ID())
}

// assertParity checks that the pipeline builds the oracle's column types and values for rows.
func assertParity(t *testing.T, s types.StreamInterface, rows []types.RawRecord) {
	t.Helper()
	e := &fakeEngine{}
	table := runV2(t, e, s, int64(len(rows)+1), rows)
	got := committedRows(table)
	require.Len(t, got, len(rows))

	fields, want := todayConvert(t, s, rows)
	schema := table.Schema()
	for name, field := range fields {
		idx := schema.FieldIndices(name)
		require.Lenf(t, idx, 1, "column %s", name)
		wantType := todayArrowType(field.Type().ToIceberg())
		assert.Truef(t, arrow.TypeEqual(wantType, schema.Field(idx[0]).Type),
			"column %s: today %s (%s), v2 %s", name, wantType, field.Type(), schema.Field(idx[0]).Type)
	}
	for i := range rows {
		wantRow := map[string]any{}
		for k, v := range want[i] {
			if v != nil {
				wantRow[k] = todayValue(v)
			}
		}
		require.Equalf(t, slices.Sorted(maps.Keys(wantRow)), slices.Sorted(maps.Keys(got[i])), "row %d columns", i)
		for k, v := range wantRow {
			assert.Truef(t, sameValue(v, got[i][k]), "row %d column %s: today %#v, v2 %#v", i, k, v, got[i][k])
		}
	}
}

func decimal(t testing.TB, typ types.DataType, text string) typeutils.Decimal {
	t.Helper()
	d, err := typeutils.ReformatDecimal(typ, text)
	require.NoError(t, err)
	return d
}

func TestConvertParityWithToday(t *testing.T) {
	ns := time.Date(2023, 1, 2, 3, 4, 5, 123456789, time.UTC)
	cases := []struct {
		name   string
		schema map[string]types.DataType
		rows   func(t *testing.T) []types.RawRecord
	}{
		{
			name:   "scalars, nulls and unicode",
			schema: map[string]types.DataType{"id": types.Int64, "name": types.String},
			rows: func(*testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "r", map[string]any{"id": int64(1), "name": "héllo 世界 🚀", "score": 1.5, "ok": true, "small": int32(7), "big": uint64(math.MaxUint64)}),
					row(1, "r", map[string]any{"id": int64(2), "name": nil, "score": float64(-0.25), "ok": false, "small": int8(-3)}),
					row(2, "r", map[string]any{"id": nil, "name": "", "extra": "only here"}),
				}
			},
		},
		{
			name: "MongoDB-style mixed types per key",
			rows: func(*testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "c", map[string]any{"v": int32(1), "flag": true, "doc": map[string]any{"a": 1, "b": []any{1, "x"}}, "arr": []any{1, 2.5, "s"}, "when": ns}),
					row(1, "c", map[string]any{"v": int64(1 << 40), "flag": int32(1), "doc": "plain", "arr": []any{}, "when": "2024-01-02T03:04:05Z"}),
					row(2, "u", map[string]any{"v": 2.75, "flag": false, "doc": nil, "when": "not a date"}),
					row(3, "d", map[string]any{"v": "text", "doc": map[string]any{"nested": map[string]any{"deep": nil}}}),
				}
			},
		},
		{
			name: "Kafka json.Number with sparse keys",
			rows: func(*testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "c", map[string]any{"n": encjson.Number("12"), "f": encjson.Number("1.5")}),
					row(1, "c", map[string]any{"n": encjson.Number("9223372036854775807"), "g": encjson.Number("3")}),
					row(2, "c", map[string]any{"f": encjson.Number("2"), "h": "x"}),
				}
			},
		},
		{
			name:   "timestamps of every precision and date text",
			schema: map[string]types.DataType{"created": types.TimestampMicro},
			rows: func(*testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "r", map[string]any{"created": ns, "day": "2024-02-29", "ms": time.UnixMilli(1700000000123).UTC(), "sec": time.Unix(1700000000, 0).UTC()}),
					row(1, "r", map[string]any{"created": "2024-01-02 03:04:05", "day": "2024-03-01", "ms": ns}),
					row(2, "r", map[string]any{"created": time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC)}),
				}
			},
		},
		{
			name:   "decimals and bytes",
			schema: map[string]types.DataType{"price": types.DecimalOf(10, 2), "blob": types.Binary, "uuid": types.FixedBinaryOf(4)},
			rows: func(t *testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "r", map[string]any{"price": decimal(t, types.DecimalOf(10, 2), "12.34"), "blob": []byte{0, 1, 2, 255}, "uuid": []byte{1, 2, 3, 4}}),
					row(1, "r", map[string]any{"price": decimal(t, types.DecimalOf(10, 2), "-0.01"), "blob": []byte{}, "uuid": []byte{9, 9, 9, 9}}),
					row(2, "r", map[string]any{"price": decimal(t, types.DecimalOf(12, 2), "1234567890.12"), "wide": decimal(t, types.DecimalOf(38, 10), "-1234567890123456789012345678.0123456789")}),
				}
			},
		},
		{
			name: "a value widens a column the batch adds",
			rows: func(*testing.T) []types.RawRecord {
				return []types.RawRecord{
					row(0, "c", map[string]any{"a": int32(1), "b": float32(1.5), "c": true}),
					row(1, "c", map[string]any{"a": int64(1 << 33), "b": 2.5, "c": "yes"}),
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertParity(t, testStream("parity", tc.schema), tc.rows(t))
		})
	}
}

func TestConvertParityVeryWideRows(t *testing.T) {
	const width = 400
	schema := map[string]types.DataType{}
	for c := range width / 2 { // half discovered, half new to the table
		schema[fmt.Sprintf("Col_%03d", c)] = types.Int64
	}
	rows := make([]types.RawRecord, 50)
	for i := range rows {
		data := map[string]any{}
		for c := range width {
			switch c % 4 {
			case 0:
				data[fmt.Sprintf("Col_%03d", c)] = int64(i * c)
			case 1:
				data[fmt.Sprintf("Col_%03d", c)] = fmt.Sprintf("v%d-%d", i, c)
			case 2:
				data[fmt.Sprintf("Col_%03d", c)] = float64(i) / 3
			default:
				if i%3 != 0 {
					data[fmt.Sprintf("Col_%03d", c)] = testTime.Add(time.Duration(i) * time.Hour)
				}
			}
		}
		rows[i] = row(i, "r", data)
	}
	assertParity(t, testStream("wide", schema), rows)
}

func TestConvertParityAcrossChunks(t *testing.T) {
	withGOMAXPROCS(t, 8)
	rows := make([]types.RawRecord, 8*chunkRows+17)
	for i := range rows {
		data := map[string]any{"id": int64(i), "label": "row " + strconv.Itoa(i)}
		if i%997 == 0 {
			data["late"] = float64(i) // a column only some chunks see
		}
		if i == len(rows)-1 {
			data["id"] = "last" // the last chunk widens id to string
		}
		rows[i] = row(i, "r", data)
	}
	assertParity(t, testStream("chunks", map[string]types.DataType{"id": types.Int64}), rows)
}

func TestConvertEmptyBatch(t *testing.T) {
	e := &fakeEngine{}
	s := testStream("empty", nil)
	p := newTestPool(t, e, 10, s)
	th := newTestThread(t, p, s)
	recs, err := th.toArrow(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, recs)
	require.NoError(t, th.Close(context.Background(), &types.MetadataState{}))
	w := e.table(s.ID()).writerList()[0]
	assert.Equal(t, 0, w.writes)
	assert.Equal(t, 1, w.commits)
}

func TestConvertOlakeColumnWins(t *testing.T) {
	withGOMAXPROCS(t, 4)
	e := &fakeEngine{}
	s := testStream("repeat", nil)
	rows := make([]types.RawRecord, 4*chunkRows)
	for i := range rows {
		// A source column named like an OLake column loses to it, in every pass and every chunk.
		rows[i] = row(i, "c", map[string]any{"name": int64(i), constants.OpType: "x"})
	}
	rows[len(rows)-1].Data["new_col"] = true // forces detect and a second build
	table := runV2(t, e, s, int64(len(rows)), rows)
	got := committedRows(table)
	require.Len(t, got, len(rows))
	for i, r := range got {
		assert.Equal(t, int64(i), r["name"], "row %d", i)
		assert.Equal(t, "c", r[constants.OpType], "row %d", i)
	}
	idx := table.Schema().FieldIndices("name")
	require.Len(t, idx, 1)
	assert.Equal(t, arrow.PrimitiveTypes.Int64, table.Schema().Field(idx[0]).Type)

	// A row with only the losing key keeps its value.
	f := typeutils.NewFlattener(s.ResolveColumnName)
	out := map[string]any{}
	require.NoError(t, f.Flatten(&types.RawRecord{Data: map[string]any{"name": int64(5), "Name": nil}}, out))
	assert.Equal(t, map[string]any{"name": int64(5)}, out)
}

func TestOptimisticBuildFastPath(t *testing.T) {
	withGOMAXPROCS(t, 4)
	e := &fakeEngine{}
	s := testStream("fast", map[string]types.DataType{"id": types.Int64, "name": types.String, "at": types.TimestampMicro})
	p := newTestPool(t, e, 100000, s)
	th := newTestThread(t, p, s)
	table := e.table(s.ID())
	T := table.Schema()
	rows := make([]types.RawRecord, 4*chunkRows)
	for i := range rows {
		// time.Now() is nanoseconds on Linux: it must fit the µs column without an evolve.
		rows[i] = row(i, "r", map[string]any{"id": int32(i % chunkRows), "name": i, "at": time.Now()})
	}
	recs, err := th.toArrow(context.Background(), rows)
	require.NoError(t, err)
	defer releaseRecords(recs)
	require.Len(t, recs, 4)
	for _, rec := range recs {
		assert.Same(t, T, rec.Schema(), "built with the table's published schema")
	}
	assert.Equal(t, 0, table.writerList()[0].evolves)
	assert.Empty(t, table.proposalList())
	assert.Equal(t, seqIDs(0, len(rows)), ids(recordRows(recs)))
	require.NoError(t, th.Close(context.Background(), nil))
}

// TestConvertExternalNanosecondColumns: timestamp_ns, timestamptz_ns and timestamp columns made
// outside OLake take a timestamp value without an evolve, written in the column's own unit. The
// columns without zone get values without zone.
func TestConvertExternalNanosecondColumns(t *testing.T) {
	s := testStream("ns", map[string]types.DataType{"id": types.Int64, "ns": types.TimestampMicro,
		"ns_local": types.TimestampMicro, "us_local": types.TimestampMicro})
	settings, err := tableSettings(s)
	require.NoError(t, err)
	fields := settings.Schema.Fields()
	for i := range fields {
		switch fields[i].Name {
		case "ns":
			fields[i].Type = &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
		case "ns_local":
			fields[i].Type = &arrow.TimestampType{Unit: arrow.Nanosecond}
		case "us_local":
			fields[i].Type = &arrow.TimestampType{Unit: arrow.Microsecond}
		}
	}
	e := &fakeEngine{initial: map[string]*arrow.Schema{s.ID(): arrow.NewSchema(fields, nil)}}
	p := newTestPool(t, e, 100000, s)
	th := newTestThread(t, p, s)
	table := e.table(s.ID())

	nanos := time.Date(2024, 1, 2, 3, 4, 5, 678901234, time.UTC)
	seconds := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	rows := []types.RawRecord{
		row(0, "c", map[string]any{"id": int64(0), "ns": nanos,
			"ns_local": typeutils.NewDateTime(nanos), "us_local": typeutils.NewDateTime(nanos)}),
		row(1, "c", map[string]any{"id": int64(1), "ns": seconds,
			"ns_local": typeutils.NewDateTime(seconds), "us_local": typeutils.NewDateTime(seconds)}),
	}
	recs, err := th.toArrow(context.Background(), rows)
	require.NoError(t, err)
	defer releaseRecords(recs)
	assert.Equal(t, 0, table.writerList()[0].evolves, "no evolve: every timestamp fits")
	require.Len(t, recs, 1)
	rec := recs[0]
	value := func(name string, r int) arrow.Timestamp {
		return rec.Column(rec.Schema().FieldIndices(name)[0]).(*array.Timestamp).Value(r)
	}
	assert.Equal(t, arrow.Timestamp(nanos.UnixNano()), value("ns", 0))
	assert.Equal(t, arrow.Timestamp(nanos.UnixNano()), value("ns_local", 0))
	assert.Equal(t, arrow.Timestamp(nanos.UnixMicro()), value("us_local", 0))
	assert.Equal(t, arrow.Timestamp(seconds.UnixNano()), value("ns", 1))
	require.NoError(t, th.Close(context.Background(), nil))
}

// An instant in a column without zone (MySQL DATETIME changed to TIMESTAMP) asks for a wider
// column. A table that can't widen it fails the write; its UTC time is never stored as wall clock.
func TestConvertInstantInColumnWithoutZone(t *testing.T) {
	noon := time.Date(2024, 1, 15, 12, 0, 0, 0, time.FixedZone("IST", 19800)) // 06:30 UTC
	write := func(rule widenRule) (*fakeTable, error) {
		s := testStream("dt", map[string]types.DataType{"at": types.DateTime})
		e := &fakeEngine{widen: rule}
		th := newTestThread(t, newTestPool(t, e, 10, s), s)
		require.NoError(t, th.Push(context.Background(), row(0, "c", map[string]any{"at": noon}), 1))
		return e.table(s.ID()), th.Close(context.Background(), nil)
	}

	table, err := write(icebergWiden)
	require.ErrorContains(t, err, "column at can't change from timestamp[us] to timestamp[us, tz=UTC]")
	assert.Empty(t, committedRows(table))

	table, err = write(anyWiden)
	require.NoError(t, err)
	at := table.Schema().Field(table.Schema().FieldIndices("at")[0]).Type.(*arrow.TimestampType)
	assert.Equal(t, "UTC", at.TimeZone)
}

func TestOptimisticBuildNewColumn(t *testing.T) {
	e := &fakeEngine{}
	s := testStream("newcol", map[string]types.DataType{"id": types.Int64})
	table := runV2(t, e, s, 10, []types.RawRecord{
		row(0, "c", map[string]any{"id": int64(1)}),
		row(1, "c", map[string]any{"id": int64(2), "email": "a@b.c", "age": int32(3)}),
	})
	proposals := table.proposalList()
	require.Len(t, proposals, 1)
	proposed := proposals[0]
	// T's fields in T's order with their IDs, then the new ones sorted, nullable, without IDs.
	n := proposed.NumFields()
	assert.Equal(t, "age", proposed.Field(n-2).Name)
	assert.Equal(t, "email", proposed.Field(n-1).Name)
	assert.Equal(t, arrow.PrimitiveTypes.Int32, proposed.Field(n-2).Type)
	for _, f := range proposed.Fields()[n-2:] {
		assert.True(t, f.Nullable)
		_, hasID := f.Metadata.GetValue(fieldIDKey)
		assert.False(t, hasID)
	}
	for _, f := range proposed.Fields()[:n-2] {
		_, hasID := f.Metadata.GetValue(fieldIDKey)
		assert.True(t, hasID, f.Name)
	}
	units := table.commits()
	require.Len(t, units, 1)
	for _, rec := range units[0].records {
		assert.Same(t, table.Schema(), rec.Schema(), "the batch is built with the evolved schema")
	}
	got := committedRows(table)
	assert.Equal(t, "a@b.c", got[1]["email"])
	assert.NotContains(t, got[0], "email")
}

func TestOptimisticBuildWiderColumn(t *testing.T) {
	e := &fakeEngine{widen: icebergWiden}
	s := testStream("wider", map[string]types.DataType{"n": types.Int32, "f": types.Float32})
	table := runV2(t, e, s, 10, []types.RawRecord{
		row(0, "c", map[string]any{"n": int32(1), "f": float32(1)}),
		row(1, "c", map[string]any{"n": int64(1 << 40), "f": 2.5}),
	})
	schema := table.Schema()
	assert.Equal(t, arrow.PrimitiveTypes.Int64, schema.Field(schema.FieldIndices("n")[0]).Type)
	assert.Equal(t, arrow.PrimitiveTypes.Float64, schema.Field(schema.FieldIndices("f")[0]).Type)
	id, _ := schema.Field(schema.FieldIndices("n")[0]).Metadata.GetValue(fieldIDKey)
	assert.NotEmpty(t, id, "a widened column keeps its field ID")
	got := committedRows(table)
	assert.Equal(t, int64(1), got[0]["n"])
	assert.Equal(t, int64(1<<40), got[1]["n"])
}

// A source column can be named "" (a CSV exported with its index). It must count as a column T lacks,
// or as one a value doesn't fit, never as "the row fits": that would commit half-filled rows.
func TestOptimisticBuildEmptyColumnName(t *testing.T) {
	cases := []struct {
		name  string
		cols  map[string]types.DataType
		value any
	}{
		{"the table lacks the column",
			map[string]types.DataType{"id": types.Int64, "a": types.String, "b": types.String}, int64(1)},
		{"the value does not fit the column",
			map[string]types.DataType{"id": types.Int64, "a": types.String, "b": types.String, "": types.Int64}, "text"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var rows []types.RawRecord
			for i := range 200 { // map order is random: many rows, so a lost value shows on every run
				rows = append(rows, row(i, "r", map[string]any{"id": int64(i), "a": "a", "b": "b", "": tc.value}))
			}
			got := committedRows(runV2(t, &fakeEngine{}, testStream("emptyname", tc.cols), 1000, rows))
			require.Len(t, got, len(rows))
			for _, r := range got {
				for _, col := range []string{"id", "a", "b", ""} {
					require.NotNil(t, r[col], "column %q lost its value", col)
				}
			}
		})
	}
}

func TestOptimisticBuildMisfitAfterEvolve(t *testing.T) {
	e := &fakeEngine{ignoreAsk: true} // answers with the old schema, without an error
	s := testStream("misfit", map[string]types.DataType{"n": types.Int32})
	p := newTestPool(t, e, 10, s)
	th := newTestThread(t, p, s)
	require.NoError(t, th.Push(context.Background(), row(0, "c", map[string]any{"n": "text"}), 1))
	err := th.Close(context.Background(), nil)
	require.ErrorContains(t, err, "batch doesn't fit the evolved schema: column [n]")
	w := e.table(s.ID()).writerList()[0]
	assert.Equal(t, 0, w.commits)
	assert.Equal(t, 1, w.aborts)
}

func TestOptimisticBuildEvolveRefused(t *testing.T) {
	e := &fakeEngine{widen: icebergWiden}
	s := testStream("refused", map[string]types.DataType{"n": types.Int64})
	p := newTestPool(t, e, 1, s)
	th := newTestThread(t, p, s)
	ctx := context.Background()
	require.NoError(t, th.Push(ctx, row(0, "c", map[string]any{"n": int64(1)}), 1))
	require.NoError(t, th.Push(ctx, row(1, "c", map[string]any{"n": "abc"}), 1)) // long → string: refused
	// The writer goroutine takes the next batch only after it failed on this one, so by the push after
	// that, Push returns the error.
	err := th.Push(ctx, row(2, "c", map[string]any{"n": int64(3)}), 1)
	if err == nil {
		err = th.Push(ctx, row(3, "c", map[string]any{"n": int64(4)}), 1)
	}
	require.ErrorContains(t, err, "can't change")
	require.ErrorContains(t, th.Close(ctx, nil), "can't change")
	table := e.table(s.ID())
	assert.Empty(t, table.commits())
	assert.Equal(t, 1, table.writerList()[0].aborts)
}

func TestOptimisticBuildIsDeterministic(t *testing.T) {
	withGOMAXPROCS(t, 4)
	rows := func() []types.RawRecord {
		out := make([]types.RawRecord, 3*chunkRows)
		for i := range out {
			data := map[string]any{"z": int32(i % chunkRows), "a": "x", "m": float32(i)}
			switch i % 5 {
			case 1:
				data["k1"] = int64(i)
			case 2:
				data["k2"] = "s"
				data["z"] = int64(i)
			case 3:
				data["k3"] = true
				data["m"] = 1.5
			case 4:
				data["k1"] = 2.5
			}
			out[i] = row(i, "c", data)
		}
		return out
	}
	var first []string
	for run := range 10 {
		e := &fakeEngine{}
		table := runV2(t, e, testStream("det", map[string]types.DataType{"z": types.Int32}), 100000, rows())
		proposals := table.proposalList()
		require.Len(t, proposals, 1)
		desc := []string{proposals[0].String(), table.Schema().String()}
		if run == 0 {
			first = desc
			continue
		}
		require.Equal(t, first, desc, "run %d", run)
	}
}

func TestConvertChunkOrderIsSourceOrder(t *testing.T) {
	withGOMAXPROCS(t, 8)
	e := &fakeEngine{}
	s := testStream("order", map[string]types.DataType{"id": types.Int64})
	rows := make([]types.RawRecord, 10_000)
	for i := range rows {
		rows[i] = row(i, "r", map[string]any{"id": int64(i)})
	}
	rows[9_000].Data["late"] = "evolves in the last chunk"
	table := runV2(t, e, s, int64(len(rows)), rows)
	w := table.writerList()[0]
	assert.Equal(t, 8, w.writes, "one record per chunk")
	assert.Equal(t, seqIDs(0, len(rows)), ids(committedRows(table)))
}

func TestConvertSplit(t *testing.T) {
	rows := make([]types.RawRecord, 10)
	for _, n := range []int{1, 3, 4, 10, 20} {
		chunks := split(rows, n)
		total := 0
		for _, c := range chunks {
			total += len(c)
			assert.LessOrEqual(t, len(c), len(rows)/len(chunks)+1)
		}
		assert.Equal(t, len(rows), total)
		assert.Equal(t, min(n, len(rows)), len(chunks))
	}
	assert.Equal(t, 1, chunkCount(0))
	assert.Equal(t, 1, chunkCount(chunkRows-1))
}

// panicJSON panics when flatten marshals it.
type panicJSON struct{}

func (panicJSON) MarshalJSON() ([]byte, error) { panic("marshal exploded") }

func TestConvertPanicInHelperIsRecovered(t *testing.T) {
	withGOMAXPROCS(t, 4)
	e := &fakeEngine{}
	s := testStream("panic", nil)
	p := newTestPool(t, e, 100000, s)
	th := newTestThread(t, p, s, WithThreadID("t-panic"))
	rows := make([]types.RawRecord, 4*chunkRows)
	for i := range rows {
		rows[i] = row(i, "c", map[string]any{"id": int64(i)})
	}
	rows[3*chunkRows+5].Data["boom"] = panicJSON{} // in a helper's chunk, not the writer goroutine's
	for _, r := range rows {
		require.NoError(t, th.Push(context.Background(), r, 1))
	}
	err := th.Close(context.Background(), nil)
	require.ErrorContains(t, err, "panic in thread[t-panic]: marshal exploded")
	assert.Equal(t, 1, e.table(s.ID()).writerList()[0].aborts)
}

func TestConvertValueErrorIsWriteFailure(t *testing.T) {
	e := &fakeEngine{}
	s := testStream("fixed", map[string]types.DataType{"uuid": types.FixedBinaryOf(4)})
	p := newTestPool(t, e, 10, s)
	th := newTestThread(t, p, s)
	recs, err := th.toArrow(context.Background(), []types.RawRecord{row(0, "c", map[string]any{"uuid": []byte{1, 2}})})
	require.Error(t, err)
	assert.Nil(t, recs)
	assert.True(t, destination.IsWriteFailure(err))
	assert.Contains(t, err.Error(), "column uuid: fixed[4] holds exactly 4 bytes, got 2")
	require.NoError(t, th.Close(context.Background(), nil))
}

func TestAppendValueToBuilderDocumentAsEarlierVersions(t *testing.T) {
	type namedMap map[string]any // a named map type, as a driver can decode a document into
	doc := map[string]any{"tenant": 1, "nr": 2}
	b := array.NewStringBuilder(memory.NewGoAllocator())
	defer b.Release()
	require.NoError(t, appendValueToBuilder(b, namedMap(doc))) // full load
	require.NoError(t, appendValueToBuilder(b, doc))           // change stream
	texts := b.NewStringArray()
	defer texts.Release()
	assert.Equal(t, "map[nr:2 tenant:1]", texts.Value(0))
	assert.Equal(t, texts.Value(0), texts.Value(1))
}

func TestConvertNaNDecimalIsNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 10, Scale: 2})
	defer b.Release()
	// NaN is written as null instead of failing the batch.
	require.NoError(t, appendValueToBuilder(b, math.NaN()))
	require.NoError(t, appendValueToBuilder(b, "NaN"))
	require.NoError(t, appendValueToBuilder(b, decimal(t, types.DecimalOf(10, 2), "1.50")))
	// Any other value the column can't hold still fails.
	require.ErrorContains(t, appendValueToBuilder(b, "1.234"), "digits after the point")
	require.ErrorContains(t, appendValueToBuilder(b, "abc"), "to decimal")
	arr := b.NewArray()
	defer arr.Release()
	require.Equal(t, 3, arr.Len())
	assert.True(t, arr.IsNull(0))
	assert.True(t, arr.IsNull(1))
	assert.Equal(t, "1.50", goValue(arr, 2))
}

func TestConvertTimestampUnits(t *testing.T) {
	when := time.Date(2024, 1, 2, 3, 4, 5, 678901234, time.UTC)
	for unit, want := range map[arrow.TimeUnit]int64{
		arrow.Second: when.Unix(), arrow.Millisecond: when.UnixMilli(),
		arrow.Microsecond: when.UnixMicro(), arrow.Nanosecond: when.UnixNano(),
	} {
		assert.Equal(t, arrow.Timestamp(want), timestampIn(unit, when), unit.String())
	}
}

func TestConvertDateAndDateTime(t *testing.T) {
	day := time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)
	wall := time.Date(2024, 3, 10, 10, 0, 0, 123456000, time.UTC)

	dates := array.NewDate32Builder(memory.DefaultAllocator)
	defer dates.Release()
	require.NoError(t, appendValueToBuilder(dates, typeutils.NewDate(day)))
	require.NoError(t, appendValueToBuilder(dates, "2024-03-10"))
	arr := dates.NewDate32Array()
	defer arr.Release()
	assert.Equal(t, []arrow.Date32{-1, arrow.Date32FromTime(wall)}, arr.Date32Values())

	// a date-time without zone stores its wall clock read as UTC; a date in a timestamptz column
	// (a table of an older sync) is midnight UTC
	for _, typ := range []arrow.DataType{destination.ArrowType(types.DateTime), destination.ArrowType(types.TimestampMicro)} {
		b := array.NewTimestampBuilder(memory.DefaultAllocator, typ.(*arrow.TimestampType))
		require.NoError(t, appendValueToBuilder(b, typeutils.NewDateTime(wall)))
		require.NoError(t, appendValueToBuilder(b, typeutils.NewDate(day)))
		ts := b.NewTimestampArray()
		assert.Equal(t, []arrow.Timestamp{arrow.Timestamp(wall.UnixMicro()), arrow.Timestamp(day.UnixMicro())},
			ts.TimestampValues(), "%s", typ)
		ts.Release()
		b.Release()
	}
}

func TestWidenProposal(t *testing.T) {
	id := arrow.MetadataFrom(map[string]string{fieldIDKey: "1"})
	T := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true, Metadata: id},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	got := widen(T, map[string]types.DataType{"z": types.Bool, "a": types.Float32, "c": types.TimestampNano})
	require.Equal(t, 4, got.NumFields())
	assert.Equal(t, []string{"a", "b", "c", "z"}, []string{got.Field(0).Name, got.Field(1).Name, got.Field(2).Name, got.Field(3).Name})
	assert.Equal(t, arrow.PrimitiveTypes.Float64, got.Field(0).Type, "int + float → double")
	assert.Equal(t, id, got.Field(0).Metadata, "keeps its field ID")
	assert.Equal(t, arrow.FixedWidthTypes.Timestamp_us, got.Field(2).Type)
	assert.Equal(t, arrow.FixedWidthTypes.Boolean, got.Field(3).Type)
	assert.Equal(t, arrow.PrimitiveTypes.Int32, T.Field(0).Type, "T is not changed")
}

func TestConvertEvolveErrorWraps(t *testing.T) {
	cause := errors.New("catalog down")
	e := &fakeEngine{writerSetup: func(w *fakeWriter) { w.evolveErr = cause }}
	s := testStream("evolveerr", nil)
	p := newTestPool(t, e, 10, s)
	th := newTestThread(t, p, s)
	_, err := th.toArrow(context.Background(), []types.RawRecord{row(0, "c", map[string]any{"x": 1})})
	require.ErrorContains(t, err, "failed to evolve schema: catalog down")
	require.ErrorIs(t, err, cause)
	require.NoError(t, th.Close(context.Background(), nil))
}

func TestConvertStringSkipsDetection(t *testing.T) {
	// A date-like string into a string column stays its text: the table's type wins.
	e := &fakeEngine{}
	s := testStream("strcol", map[string]types.DataType{"note": types.String})
	table := runV2(t, e, s, 10, []types.RawRecord{row(0, "c", map[string]any{"note": "2024-01-02"})})
	assert.Equal(t, "2024-01-02", committedRows(table)[0]["note"])
	assert.Empty(t, table.proposalList())
}

// A convert scenario: a discovered stream and 10 batches of rows with the Go values its driver
// pushes. Batch numbers drive the schema changes, so every batch must be converted on its own.
type convertScenario struct {
	name   string
	schema map[string]types.DataType
	row    func(tb testing.TB, i, batch int) map[string]any
}

const scenarioBatches = 10

var scenarioBase = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

var convertScenarios = []convertScenario{
	{ // Postgres: 15 typed columns, stable schema
		name: "pg_typed",
		schema: map[string]types.DataType{
			"id": types.Int64, "c_int": types.Int32, "c_bigint": types.Int64, "c_num": types.DecimalOf(18, 4),
			"c_text": types.String, "c_varchar": types.String, "c_tstz": types.Timestamp, "c_ts": types.Timestamp,
			"c_date": types.Timestamp, "c_bool": types.Bool, "c_double": types.Float64, "c_jsonb": types.String,
			"c_uuid": types.String, "c_bytea": types.String, "c_null_text": types.String,
		},
		row: func(tb testing.TB, n, _ int) map[string]any {
			i := int64(n)
			d := map[string]any{
				"id": i, "c_int": int32(i % 100000), "c_bigint": i * 7919,
				"c_num":     decimal(tb, types.DecimalOf(18, 4), fmt.Sprintf("%.4f", float64(i%1000000)*1.2345)),
				"c_text":    "text-" + strconv.FormatInt(i*31, 16) + strings.Repeat("x", 40),
				"c_varchar": "user_" + strconv.FormatInt(i%50000, 10),
				"c_tstz":    scenarioBase.Add(time.Duration(i%86400) * time.Second),
				"c_ts":      scenarioBase.Add(time.Duration(i*3) * time.Second),
				"c_date":    scenarioBase.AddDate(0, 0, int(i%3650)),
				"c_bool":    i%3 == 0, "c_double": float64(i)*0.001 + 0.5,
				"c_jsonb": fmt.Sprintf(`{"f": %v, "k": %d}`, i%2 == 0, i%1000),
				"c_uuid":  fmt.Sprintf("%08x-0000-4000-8000-%012x", i, i*7),
				"c_bytea": "b" + strconv.FormatInt(i%100000, 10),
			}
			if i%2 == 1 {
				d["c_null_text"] = "n" + strconv.FormatInt(i, 10)
			}
			return d
		},
	},
	{ // Postgres: 100 columns, 10% nulls
		name:   "pg_wide100",
		schema: wideScenarioSchema(),
		row: func(_ testing.TB, i, _ int) map[string]any {
			d := make(map[string]any, 100)
			for c := range 100 {
				name := fmt.Sprintf("col_%03d", c)
				switch {
				case (i+c)%10 == 0:
					d[name] = nil
				case c%5 == 0:
					d[name] = int64(i * c)
				case c%5 == 1:
					d[name] = "v" + strconv.Itoa(i) + "-" + strconv.Itoa(c)
				case c%5 == 2:
					d[name] = float64(i) / float64(c+1)
				case c%5 == 3:
					d[name] = scenarioBase.Add(time.Duration(i+c) * time.Second)
				default:
					d[name] = (i+c)%2 == 0
				}
			}
			return d
		},
	},
	{ // MongoDB: missing fields, nested values; batch 3 adds promo and score, batch 6 widens qty
		// (int → long), batch 8 adds the nested meta
		name: "mongo_evolve",
		schema: map[string]types.DataType{
			"_id": types.String, "name": types.String, "qty": types.Int32, "views": types.Int64,
			"price": types.Float64, "active": types.Bool, "created": types.Timestamp,
			"address": types.Object, "tags": types.Array,
		},
		row: func(_ testing.TB, i, batch int) map[string]any {
			d := map[string]any{
				"_id": fmt.Sprintf("%024x", i), "name": "item-" + strconv.Itoa(i%5000), "qty": int32(i % 1000),
				"views": int64(i) * 13, "price": float64(i%10000) / 100, "active": i%4 != 0,
				"created": scenarioBase.Add(time.Duration(i) * time.Minute),
			}
			if i%5 != 0 {
				d["address"] = map[string]any{"city": "c" + strconv.Itoa(i%300), "zip": int32(10000 + i%900)}
			}
			if i%2 == 0 {
				d["tags"] = []any{"t" + strconv.Itoa(i%7), "t" + strconv.Itoa(i%11)}
			}
			if batch >= 3 && i%3 == 0 {
				d["promo"], d["score"] = "P"+strconv.Itoa(i%97), float64(i%100)/7
			}
			if batch >= 6 {
				d["qty"] = int64(3_000_000_000) + int64(i)
			}
			if batch >= 8 && i%4 == 0 {
				d["meta"] = map[string]any{"src": "app", "v": int32(i % 3)}
			}
			return d
		},
	},
	{ // Kafka: JSON decoded with UseNumber, nested payload; batch 5 adds region and retry
		name: "kafka_evolve",
		schema: map[string]types.DataType{
			"id": types.Int64, "user": types.String, "amount": types.Float64, "ok": types.Bool,
			"ts": types.String, "payload": types.Object,
		},
		row: func(_ testing.TB, i, batch int) map[string]any {
			d := map[string]any{
				"id": encjson.Number(strconv.Itoa(i)), "user": "u" + strconv.Itoa(i%20000),
				"amount":  encjson.Number(strconv.FormatFloat(float64(i%100000)/100, 'f', 2, 64)),
				"ok":      i%2 == 0,
				"ts":      scenarioBase.Add(time.Duration(i%86400) * time.Second).Format(time.RFC3339),
				"payload": map[string]any{"a": encjson.Number(strconv.Itoa(i % 50)), "b": "x" + strconv.Itoa(i%9)},
			}
			if batch >= 5 {
				d["region"], d["retry"] = "r"+strconv.Itoa(i%4), encjson.Number(strconv.Itoa(i%3))
			}
			return d
		},
	},
	{ // Big rows: 8 KB and 4 KB text, a 50-key nested document, 8 numbers
		name:   "big_rows",
		schema: bigScenarioSchema(),
		row: func(_ testing.TB, i, _ int) map[string]any {
			d := map[string]any{
				"id": int64(i), "body": strings.Repeat(string(rune('a'+i%26)), 8192),
				"body2": strings.Repeat(string(rune('A'+i%26)), 4096), "doc": bigScenarioDoc(i % 50),
			}
			for c := range 8 {
				if c%2 == 0 {
					d["n"+strconv.Itoa(c)] = int64(i * c)
				} else {
					d["n"+strconv.Itoa(c)] = float64(i) * 1.5
				}
			}
			return d
		},
	},
}

func wideScenarioSchema() map[string]types.DataType {
	kinds := []types.DataType{types.Int64, types.String, types.Float64, types.Timestamp, types.Bool}
	m := map[string]types.DataType{}
	for c := range 100 {
		m[fmt.Sprintf("col_%03d", c)] = kinds[c%5]
	}
	return m
}

func bigScenarioSchema() map[string]types.DataType {
	m := map[string]types.DataType{"id": types.Int64, "body": types.String, "body2": types.String, "doc": types.Object}
	for c := range 8 {
		m["n"+strconv.Itoa(c)] = map[bool]types.DataType{true: types.Int64, false: types.Float64}[c%2 == 0]
	}
	return m
}

func bigScenarioDoc(k int) map[string]any {
	d := make(map[string]any, 50)
	for f := range 50 {
		d["field_"+strconv.Itoa(f)] = "value-" + strconv.Itoa(k*f)
	}
	return d
}

// batches are the scenario's rows, perBatch rows per batch.
func (s convertScenario) batches(tb testing.TB, perBatch int) [][]types.RawRecord {
	out := make([][]types.RawRecord, scenarioBatches)
	for b := range out {
		out[b] = make([]types.RawRecord, perBatch)
		for k := range out[b] {
			i := b*perBatch + k
			out[b][k] = row(i, "r", s.row(tb, i, b))
		}
	}
	return out
}

// TestConvertScenarios runs every scenario through the pipeline, one batch per scenario batch,
// and checks the evolved schema and sample values.
func TestConvertScenarios(t *testing.T) {
	const perBatch = 500
	for _, sc := range convertScenarios {
		t.Run(sc.name, func(t *testing.T) {
			withGOMAXPROCS(t, 4)
			var rows []types.RawRecord
			for _, b := range sc.batches(t, perBatch) {
				rows = append(rows, b...)
			}
			e := &fakeEngine{}
			table := runV2(t, e, testStream(sc.name, sc.schema), perBatch, rows)
			got := committedRows(table)
			require.Len(t, got, len(rows))
			typeOf := func(col string) arrow.DataType {
				idx := table.Schema().FieldIndices(col)
				require.Len(t, idx, 1, col)
				return table.Schema().Field(idx[0]).Type
			}
			switch sc.name {
			case "pg_typed":
				assert.EqualValues(t, 7, got[7]["id"])
				assert.Equal(t, false, got[7]["c_bool"])
				assert.Equal(t, "n7", got[7]["c_null_text"])
				assert.Nil(t, got[8]["c_null_text"])
			case "pg_wide100":
				assert.Nil(t, got[0]["col_000"])
				assert.Equal(t, "v1-1", got[1]["col_001"])
				assert.Equal(t, false, got[1]["col_004"])
			case "mongo_evolve":
				assert.Equal(t, arrow.PrimitiveTypes.Int64, typeOf("qty"))
				assert.Equal(t, arrow.BinaryTypes.String, typeOf("promo"))
				assert.Equal(t, arrow.PrimitiveTypes.Float64, typeOf("score"))
				assert.Equal(t, arrow.BinaryTypes.String, typeOf("meta"))
				assert.Nil(t, got[0]["address"])
				assert.Equal(t, `{"city":"c1","zip":10001}`, got[1]["address"])
				assert.Equal(t, `["t2","t2"]`, got[2]["tags"])
				assert.EqualValues(t, 1, got[1]["qty"])
				last := len(got) - 1
				assert.EqualValues(t, 3_000_000_000+int64(last), got[last]["qty"])
				assert.Nil(t, got[0]["promo"])
				assert.Equal(t, fmt.Sprintf(`{"src":"app","v":%d}`, (last-3)%3), got[last-3]["meta"])
			case "kafka_evolve":
				assert.Equal(t, arrow.BinaryTypes.String, typeOf("region"))
				assert.Equal(t, arrow.PrimitiveTypes.Int64, typeOf("retry"))
				assert.EqualValues(t, 3, got[3]["id"])
				assert.Equal(t, `{"a":1,"b":"x1"}`, got[1]["payload"])
				assert.Nil(t, got[0]["region"])
				assert.Equal(t, "r1", got[5*perBatch+1]["region"])
			case "big_rows":
				assert.Len(t, got[1]["body"], 8192)
				assert.Contains(t, got[1]["doc"], `"field_2":"value-2"`)
			}
		})
	}
}

// BenchmarkConvert converts every scenario's 10 batches of 10,000 rows on a fresh table per op,
// schema changes included.
func BenchmarkConvert(b *testing.B) {
	const perBatch = 10000
	for _, sc := range convertScenarios {
		b.Run(sc.name, func(b *testing.B) {
			batches := sc.batches(b, perBatch)
			b.ReportAllocs()
			b.StopTimer()
			for range b.N {
				s := testStream(sc.name, sc.schema)
				p, err := NewPool(context.Background(), &types.WriterConfig{Type: fakeType, WriterConfig: &fakeEngine{}},
					[]types.StreamInterface{s}, perBatch)
				require.NoError(b, err)
				p.mem = memory.NewGoAllocator()
				th, _, err := p.NewThread(context.Background(), s)
				require.NoError(b, err)
				b.StartTimer()
				for _, rows := range batches {
					recs, err := th.toArrow(context.Background(), rows)
					if err != nil {
						b.Fatal(err)
					}
					releaseRecords(recs)
				}
				b.StopTimer()
				_ = th.Close(context.Background(), nil)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*scenarioBatches*perBatch), "ns/row")
		})
	}
}
