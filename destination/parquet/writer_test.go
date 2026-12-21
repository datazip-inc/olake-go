package parquet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// allTypesSchema is a discovered schema with a column of every type the pipeline builds, as the
// pipeline hands it over: _olake_id not nullable, every other column nullable.
func allTypesSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: constants.CdcTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "b", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "i32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bin", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "fixed", Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}, Nullable: true},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "dec9", Type: &arrow.Decimal128Type{Precision: 9, Scale: 2}, Nullable: true},
		{Name: "dec18", Type: &arrow.Decimal128Type{Precision: 18, Scale: 4}, Nullable: true},
		{Name: "dec20", Type: &arrow.Decimal128Type{Precision: 20, Scale: 2}, Nullable: true},
		{Name: "dec38", Type: &arrow.Decimal128Type{Precision: 38, Scale: 10}, Nullable: true},
	}, nil)
}

// allTypesRows are n rows of allTypesSchema: three regions and a null one, two years of ts, a
// null in every nullable column on every fifth row and each type's edges.
func allTypesRows(n int) []row {
	regions := []any{"us", "eu", "ap", nil}
	rows := make([]row, 0, n)
	for i := range n {
		r := row{
			constants.OlakeID:        fmt.Sprintf("id-%05d", i),
			constants.OlakeTimestamp: testTime.Add(time.Duration(i) * time.Second),
			constants.OpType:         []string{"r", "c", "u", "d"}[i%4],
			"region":                 regions[i%len(regions)],
		}
		if i%5 != 0 {
			fixed := make([]byte, 16)
			for j := range fixed {
				fixed[j] = byte(i + j)
			}
			r["b"] = i%2 == 0
			r["i32"] = int32(i*31 - 1000)
			r["i64"] = int64(i) * -1_000_003
			r["f32"] = float32(i) / 3
			r["f64"] = float64(i) * 1.25
			r["s"] = fmt.Sprintf("value %d — ünïcödé", i)
			r["bin"] = []byte{byte(i), 0, 0xff}
			r["fixed"] = fixed
			r["ts"] = time.Date(2023+i%2, time.Month(1+i%12), 1+i%28, i%24, 0, 0, i*1000, time.UTC)
			r["dec9"] = fmt.Sprintf("%d.%02d", i*101-5000, i%100)
			r["dec18"] = fmt.Sprintf("%d.%04d", i*1_000_007, i%10000)
			r["dec20"] = fmt.Sprintf("-123456789012345678.%02d", i%100)
			r["dec38"] = fmt.Sprintf("-1234567890123456789012345678.%010d", i)
			r[constants.CdcTimestamp] = testTime.Add(-time.Duration(i) * time.Microsecond)
		}
		switch i {
		case 1:
			r["i32"], r["i64"] = int32(-2147483648), int64(-9223372036854775808)
			r["dec9"], r["dec38"] = "-9999999.99", "-9999999999999999999999999999.9999999999"
		case 2:
			r["i32"], r["i64"] = int32(2147483647), int64(9223372036854775807)
			r["dec9"], r["dec38"] = "9999999.99", "9999999999999999999999999999.9999999999"
			r["bin"], r["s"] = []byte{}, ""
		}
		rows = append(rows, r)
	}
	return rows
}

// wantRow is a written row as it reads back: decimals in their scale, missing columns null.
func wantRow(s *arrow.Schema, r row) row {
	out := row{}
	for _, f := range s.Fields() {
		v := r[f.Name]
		if v == nil {
			out[f.Name] = nil
			continue
		}
		switch t := f.Type.(type) {
		case *arrow.Decimal128Type:
			out[f.Name] = canonicalDecimal(v.(string), t.Scale)
		case *arrow.TimestampType:
			out[f.Name] = v.(time.Time).Truncate(time.Microsecond).UTC()
		default:
			out[f.Name] = v
		}
	}
	return out
}

// canonicalDecimal pads a decimal's text to its scale, as typeutils.DecimalText prints it.
func canonicalDecimal(text string, scale int32) string {
	whole, frac, _ := strings.Cut(text, ".")
	for len(frac) < int(scale) {
		frac += "0"
	}
	if scale == 0 {
		return whole
	}
	return whole + "." + frac
}

func TestLocalWriteAllTypes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	settings := testSettings()
	settings.Schema = allTypesSchema()
	settings.PartitionRegex = "/{region, none, }/{ts,,YYYY}"
	settings.Partition = pipelinePartitionFields(settings.PartitionRegex, identity)
	tbl := openTable(t, newLocalDestination(dir), settings)

	// Every column is nullable: earlier versions wrote every column optional.
	for _, f := range tbl.Schema().Fields() {
		require.True(t, f.Nullable, "column %s", f.Name)
	}

	w, state := newWriter(t, tbl, "local", true)
	require.Nil(t, state, "local mode keeps no state")
	rows := allTypesRows(200)
	write(t, w, rows[:120]...)
	write(t, w, rows[120:]...)
	require.Empty(t, w.tempDir, "local mode writes in place")
	require.NoError(t, w.Commit(ctx, nil))

	tableDir := filepath.Join(dir, testBasePath)
	files, got := readAll(t, tableDir)

	// Partition folders, as the template says: <region or none>/<year or the default>.
	dirs := map[string]bool{}
	for _, f := range files {
		rel, err := filepath.Rel(tableDir, filepath.Dir(f.Path))
		require.NoError(t, err)
		dirs[filepath.ToSlash(rel)] = true
		require.Positive(t, f.RowsNum)
		require.True(t, strings.HasSuffix(f.Path, ".parquet"))
	}
	want := map[string]bool{}
	for _, r := range rows {
		region, year := "none", "default_ts"
		if r["region"] != nil {
			region = r["region"].(string)
		}
		if r["ts"] != nil {
			year = fmt.Sprint(r["ts"].(time.Time).Year())
		}
		want[region+"/"+year] = true
	}
	require.Equal(t, want, dirs)

	// Values: every row once, as written.
	require.Len(t, got, len(rows))
	for i, r := range rows {
		require.Equal(t, wantRow(tbl.Schema(), r), got[i], "row %d", i)
	}

	// The file layout earlier versions wrote with parquet-go.
	wantColumns := map[string]parquetColumn{
		constants.CdcTimestamp:   {Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
		constants.OlakeID:        {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
		constants.OlakeTimestamp: {Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
		constants.OpType:         {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
		"region":                 {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
		"b":                      {Physical: "BOOLEAN", Logical: "None", Repetition: "optional"},
		"i32":                    {Physical: "INT32", Logical: "Int(bitWidth=32, isSigned=true)", Repetition: "optional"},
		"i64":                    {Physical: "INT64", Logical: "Int(bitWidth=64, isSigned=true)", Repetition: "optional"},
		"f32":                    {Physical: "FLOAT", Logical: "None", Repetition: "optional"},
		"f64":                    {Physical: "DOUBLE", Logical: "None", Repetition: "optional"},
		"s":                      {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
		"bin":                    {Physical: "BYTE_ARRAY", Logical: "None", Repetition: "optional"},
		"fixed":                  {Physical: "FIXED_LEN_BYTE_ARRAY", Logical: "None", Repetition: "optional", Length: 16},
		"ts":                     {Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
		"dec9":                   {Physical: "INT32", Logical: "Decimal(precision=9, scale=2)", Repetition: "optional"},
		"dec18":                  {Physical: "INT64", Logical: "Decimal(precision=18, scale=4)", Repetition: "optional"},
		"dec20":                  {Physical: "FIXED_LEN_BYTE_ARRAY", Logical: "Decimal(precision=20, scale=2)", Repetition: "optional", Length: 9},
		"dec38":                  {Physical: "FIXED_LEN_BYTE_ARRAY", Logical: "Decimal(precision=38, scale=10)", Repetition: "optional", Length: 16},
	}
	for _, f := range files {
		require.Equal(t, "table", f.Root)
		require.Equal(t, wantColumns, f.Columns)
		require.True(t, sort.StringsAreSorted(f.Order), "columns sorted by name, as parquet-go: %v", f.Order)
		for _, c := range f.Codecs {
			require.Equal(t, compress.Codecs.Snappy, c)
		}
	}
	require.NoFileExists(t, filepath.Join(tableDir, parquet2PCMetadataFile))
	require.NoDirExists(t, filepath.Join(tableDir, parquet2PCDir))
}

// TestDefaultColumnsAdded: every file has the four OLake columns, so a stream without them (Kafka
// has no _cdc_timestamp) still gets them.
func TestDefaultColumnsAdded(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	settings := testSettings()
	settings.Schema = arrow.NewSchema([]arrow.Field{
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	tbl := openTable(t, newLocalDestination(dir), settings)
	cdc, ok := tbl.Schema().FieldsByName(constants.CdcTimestamp)
	require.True(t, ok)
	require.True(t, cdc[0].Nullable)

	w, _ := newWriter(t, tbl, "kafka", false)
	write(t, w, row{constants.OlakeID: "a", constants.OlakeTimestamp: testTime, constants.OpType: "c", "id": int64(1)})
	require.NoError(t, w.Commit(ctx, nil))
	files, rows := readAll(t, dir)
	require.Len(t, files, 1)
	require.Equal(t, parquetColumn{Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
		files[0].Columns[constants.CdcTimestamp])
	require.Nil(t, rows[0][constants.CdcTimestamp])

	// A schema with none of them gets all four: three required, _cdc_timestamp optional.
	bare := tableSchema(arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int64}}, nil), false)
	for name, nullable := range map[string]bool{
		"x": true, constants.OlakeID: false, constants.OlakeTimestamp: false, constants.OpType: false, constants.CdcTimestamp: true,
	} {
		f, ok := bare.FieldsByName(name)
		require.True(t, ok, name)
		require.Equal(t, nullable, f[0].Nullable, name)
	}
	require.Equal(t, 5, bare.NumFields())
}

func TestLocalFileRolling(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		maxMB   float64
		batches int
		minimum int // files at least
	}{
		{name: "rolls into several files", maxMB: 0.0625, batches: 6, minimum: 3},
		{name: "default size keeps one file per partition", batches: 3, minimum: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := map[string]any{"local_path": dir}
			if tc.maxMB > 0 {
				cfg["max_file_size_mb"] = tc.maxMB
			}
			d, err := newDestination(cfg)
			require.NoError(t, err)
			settings := testSettings()
			settings.PartitionRegex = "/{name,,}"
			settings.Partition = pipelinePartitionFields(settings.PartitionRegex, identity)
			tbl := openTable(t, d.(*parquetDestination), settings)
			w, _ := newWriter(t, tbl, "rolling", true)
			total := 0
			for b := range tc.batches {
				rows := testRows(b*2000, 2000)
				for i := range rows {
					rows[i]["name"] = []string{"even", "odd"}[i%2]
					rows[i]["id"] = int64(b*2000 + i)
				}
				write(t, w, rows...)
				total += len(rows)
			}
			require.NoError(t, w.Commit(ctx, nil))

			files, got := readAll(t, filepath.Join(dir, testBasePath))
			require.Len(t, got, total)
			perPartition := map[string]int{}
			for _, f := range files {
				perPartition[filepath.Base(filepath.Dir(f.Path))]++
				require.Positive(t, f.RowsNum, "no empty file")
			}
			require.Len(t, perPartition, 2)
			require.GreaterOrEqual(t, len(files), tc.minimum)
			if tc.maxMB == 0 {
				require.Equal(t, map[string]int{"even": 1, "odd": 1}, perPartition)
			} else {
				for p, n := range perPartition {
					require.Greater(t, n, 1, "partition %s rolls", p)
				}
				for _, f := range files {
					info, err := os.Stat(f.Path)
					require.NoError(t, err)
					// A file rolls after the write that reaches the size: at most one batch over it.
					require.Less(t, info.Size(), int64(2*tc.maxMB*1024*1024)+64*1024, f.Path)
				}
			}
		})
	}
}

// rawSettings is a normalization-off table as the pipeline describes it: the OLake columns, the
// partition columns under their destination names, and data.
func rawSettings(template string) destination.TableSettings {
	settings := testSettings()
	settings.Raw = true
	settings.PartitionRegex = template
	settings.Partition = pipelinePartitionFields(template, func(s string) string { return strings.ToLower(strings.ReplaceAll(s, " ", "_")) })
	settings.Schema = arrow.NewSchema([]arrow.Field{
		{Name: cdcLSN, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: constants.CdcTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: constants.OpType, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "region_name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: constants.StringifiedData, Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	return settings
}

func TestLocalRawMode(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tbl := openTable(t, newLocalDestination(dir), rawSettings("/{Region Name,,}/{_op_type,,}"))
	require.Equal(t, tbl.settings.Schema.NumFields(), tbl.Schema().NumFields(), "raw layout: nothing added")

	w, _ := newWriter(t, tbl, "raw", false)
	write(t, w,
		row{constants.OlakeID: "1", constants.OlakeTimestamp: testTime, constants.OpType: "c", cdcLSN: "0/1",
			"region_name": "us", constants.StringifiedData: `{"Region Name":"us","id":1}`},
		row{constants.OlakeID: "2", constants.OlakeTimestamp: testTime, constants.OpType: "u",
			constants.StringifiedData: `{"id":2,"nested":{"a":[1,2]}}`},
	)
	// Raw records carry the table's schema pointer: convert builds every one with it.
	third := row{constants.OlakeID: "3", constants.OpType: "c", "region_name": "us", constants.StringifiedData: `{}`}
	again := arrow.NewSchema(tbl.Schema().Fields(), nil)
	require.Error(t, w.Write(ctx, newRecord(t, again, third)), "a raw record of another schema")
	require.NoError(t, w.Write(ctx, newRecord(t, tbl.Schema(), third)))
	require.NoError(t, w.Commit(ctx, nil))

	// Raw mode never evolves.
	_, err := w.table.evolveSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int64}})
	require.ErrorContains(t, err, "normalization off")

	tableDir := filepath.Join(dir, testBasePath)
	files, rows := readAll(t, tableDir)
	var dirs []string
	for _, f := range files {
		rel, _ := filepath.Rel(tableDir, filepath.Dir(f.Path))
		dirs = append(dirs, filepath.ToSlash(rel))
		require.Equal(t, map[string]parquetColumn{
			cdcLSN:                    {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
			constants.CdcTimestamp:    {Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
			constants.OlakeID:         {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
			constants.OlakeTimestamp:  {Physical: "INT64", Logical: "Timestamp(utc=true, unit=micros)", Repetition: "optional"},
			constants.OpType:          {Physical: "BYTE_ARRAY", Logical: "String", Repetition: "optional"},
			constants.StringifiedData: {Physical: "BYTE_ARRAY", Logical: "JSON", Repetition: "required"},
		}, f.Columns, "data and the OLake columns: the partition column is left out")
	}
	sort.Strings(dirs)
	require.Equal(t, []string{"default_Region Name/u", "us/c"}, dirs)
	require.Len(t, rows, 3)
	require.Equal(t, `{"id":2,"nested":{"a":[1,2]}}`, rows[1][constants.StringifiedData])
	require.Equal(t, "0/1", rows[0][cdcLSN])
	require.Nil(t, rows[2][constants.OlakeTimestamp])
}

func TestSchemaEvolution(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	settings := testSettings()
	settings.Schema = arrow.NewSchema([]arrow.Field{
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: "n", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: true},
		{Name: "f", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
	}, nil)
	tbl := openTable(t, newLocalDestination(dir), settings)
	start := tbl.Schema()

	w, _ := newWriter(t, tbl, "evolve", true)
	write(t, w, row{constants.OlakeID: "1", constants.OlakeTimestamp: testTime, constants.OpType: "r",
		"n": int32(1), "price": "1.50", "f": float32(0.5)})

	// A new column and wider ones.
	proposed := arrow.NewSchema([]arrow.Field{
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 10, Scale: 4}, Nullable: true},
		{Name: "f", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "extra", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	next, err := w.EvolveSchema(ctx, proposed)
	require.NoError(t, err)
	require.Same(t, next, tbl.Schema(), "the evolved schema is published")
	require.NotSame(t, start, next)
	require.Equal(t, start.NumFields()+1, next.NumFields(), "the table's columns all stay, the new one last")
	nField, _ := next.FieldsByName("n")
	require.Equal(t, arrow.PrimitiveTypes.Int64, nField[0].Type)
	priceField, _ := next.FieldsByName("price")
	require.Equal(t, &arrow.Decimal128Type{Precision: 12, Scale: 4}, priceField[0].Type, "decimals meet at the one holding both")
	fField, _ := next.FieldsByName("f")
	require.Equal(t, arrow.PrimitiveTypes.Float64, fField[0].Type)
	extra, _ := next.FieldsByName("extra")
	require.True(t, extra[0].Nullable, "a new column is nullable")

	// The same proposal again: nothing changes, the same pointer.
	same, err := w.EvolveSchema(ctx, proposed)
	require.NoError(t, err)
	require.Same(t, next, same)
	// A narrower proposal (an older batch's types) keeps the wider column.
	narrow, err := w.EvolveSchema(ctx, start)
	require.NoError(t, err)
	require.Same(t, next, narrow)

	write(t, w, row{constants.OlakeID: "2", constants.OlakeTimestamp: testTime, constants.OpType: "r",
		"n": int64(1) << 40, "price": "123.4567", "f": 1e300, "extra": "x"})
	require.NoError(t, w.Commit(ctx, nil))

	files, rows := readAll(t, filepath.Join(dir, testBasePath))
	require.Len(t, files, 2, "a new schema rolls the file")
	require.Len(t, rows, 2)
	require.Equal(t, int32(1), rows[0]["n"])
	require.Equal(t, "1.50", rows[0]["price"])
	require.Equal(t, int64(1)<<40, rows[1]["n"])
	require.Equal(t, "123.4567", rows[1]["price"])
	require.Equal(t, 1e300, rows[1]["f"])
	require.Equal(t, "x", rows[1]["extra"])
	_, hasExtra := rows[0]["extra"]
	require.False(t, hasExtra, "the first file was written before the column existed")

	// A second Writer proposing from the old schema keeps what the first added.
	w2, _ := newWriter(t, tbl, "evolve-2", true)
	other := arrow.NewSchema(append(start.Fields(), arrow.Field{Name: "other", Type: arrow.FixedWidthTypes.Boolean}), nil)
	merged, err := w2.EvolveSchema(ctx, other)
	require.NoError(t, err)
	for _, name := range []string{"extra", "other"} {
		_, ok := merged.FieldsByName(name)
		require.True(t, ok, name)
	}
	nField, _ = merged.FieldsByName("n")
	require.Equal(t, arrow.PrimitiveTypes.Int64, nField[0].Type)
	require.NoError(t, w2.Abort(ctx))
}

func TestSchemaConflicts(t *testing.T) {
	ctx := context.Background()
	settings := testSettings()
	settings.Schema = arrow.NewSchema([]arrow.Field{
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String},
		{Name: "code", Type: &arrow.FixedSizeBinaryType{ByteWidth: 8}, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	tbl := openTable(t, newLocalDestination(t.TempDir()), settings)
	w, _ := newWriter(t, tbl, "conflict", true)
	before := tbl.Schema()

	for _, tc := range []struct {
		name  string
		field arrow.Field
	}{
		{"a new nested column", arrow.Field{Name: "list", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)}},
		{"a new nanosecond timestamp", arrow.Field{Name: "ns", Type: arrow.FixedWidthTypes.Timestamp_ns}},
		{"two fixed binary widths", arrow.Field{Name: "code", Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}}},
		{"an unknown type for an existing column", arrow.Field{Name: "s", Type: arrow.ListOf(arrow.BinaryTypes.String)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := w.EvolveSchema(ctx, arrow.NewSchema([]arrow.Field{tc.field}, nil))
			require.Error(t, err)
			require.Same(t, before, tbl.Schema(), "nothing published")
		})
	}

	// A string column takes a number: the common ancestor is string, nothing changes.
	got, err := w.EvolveSchema(ctx, arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.PrimitiveTypes.Int64}}, nil))
	require.NoError(t, err)
	require.Same(t, before, got)

	_, err = w.EvolveSchema(ctx, nil)
	require.Error(t, err)
	require.NoError(t, w.Abort(ctx))
}

func TestWriterLifecycle(t *testing.T) {
	ctx := context.Background()
	tbl := openTable(t, newLocalDestination(t.TempDir()), testSettings())

	t.Run("after commit", func(t *testing.T) {
		w, _ := newWriter(t, tbl, "a", true)
		write(t, w, testRows(0, 1)...)
		require.NoError(t, w.Commit(ctx, nil))
		require.ErrorIs(t, w.Write(ctx, newRecord(t, tbl.Schema(), testRows(1, 1)...)), errWriterDone)
		require.ErrorIs(t, w.Commit(ctx, nil), errWriterDone)
		_, err := w.EvolveSchema(ctx, tbl.Schema())
		require.ErrorIs(t, err, errWriterDone)
		require.NoError(t, w.Abort(ctx), "Abort after a commit is a no-op")
		require.Len(t, parquetFiles(t, filepath.Join(tbl.dest.cfg.Path, testBasePath)), 1, "and keeps the files")
	})

	t.Run("after abort", func(t *testing.T) {
		w, _ := newWriter(t, tbl, "b", true)
		require.NoError(t, w.Abort(ctx))
		require.NoError(t, w.Abort(ctx), "idempotent")
		require.ErrorIs(t, w.Write(ctx, newRecord(t, tbl.Schema(), testRows(1, 1)...)), errWriterDone)
		require.ErrorIs(t, w.Commit(ctx, nil), errWriterDone)
	})

	t.Run("after a failed commit Abort cleans up", func(t *testing.T) {
		mem := newMemoryS3()
		st := openTable(t, newS3Destination(t, mem, ""), testSettings())
		w, _ := newWriter(t, st, "c", false)
		write(t, w, testRows(0, 1)...)
		require.Error(t, w.Commit(ctx, nil)) // a CDC unit with rows needs a state
		require.NoError(t, w.Abort(ctx))
		requireNoTempDirs(t, st.dest.tempRoot)
	})

	t.Run("an empty unit commits nothing", func(t *testing.T) {
		dir := t.TempDir()
		lt := openTable(t, newLocalDestination(dir), testSettings())
		w, _ := newWriter(t, lt, "d", false)
		require.NoError(t, w.Write(ctx, newRecord(t, lt.Schema())))
		require.NoError(t, w.Commit(ctx, nil))
		require.Empty(t, parquetFiles(t, dir))
	})
}

func TestAbort(t *testing.T) {
	ctx := context.Background()

	t.Run("local mode removes the unit's files", func(t *testing.T) {
		dir := t.TempDir()
		d := newLocalDestination(dir)
		d.maxFileBytes = 1 // closed files and open ones
		settings := testSettings()
		settings.PartitionRegex = "/{name,,}"
		settings.Partition = pipelinePartitionFields(settings.PartitionRegex, identity)
		tbl := openTable(t, d, settings)

		kept, _ := newWriter(t, tbl, "kept", true)
		write(t, kept, row{constants.OlakeID: "k", "name": "a"})
		require.NoError(t, kept.Commit(ctx, nil))

		w, _ := newWriter(t, tbl, "aborted", true)
		for i := range 3 {
			write(t, w, row{constants.OlakeID: fmt.Sprint(i), "name": []string{"a", "b"}[i%2]})
		}
		d.maxFileBytes = 1 << 30
		write(t, w, row{constants.OlakeID: "open", "name": "c"}) // an open file too
		require.Len(t, parquetFiles(t, dir), 5)
		require.NoError(t, w.Abort(ctx))

		files, rows := readAll(t, dir)
		require.Len(t, files, 1, "only the committed unit's file is left")
		require.Equal(t, "k", rows[0][constants.OlakeID])
	})

	t.Run("object store removes the temp folder and leaves the store", func(t *testing.T) {
		mem := newMemoryS3()
		d := newS3Destination(t, mem, "")
		tbl := openTable(t, d, testSettings())
		w, _ := newWriter(t, tbl, "aborted", false)
		write(t, w, testRows(0, 10)...)
		require.DirExists(t, w.tempDir)
		require.NoError(t, w.Abort(ctx))
		requireNoTempDirs(t, d.tempRoot)
		require.Empty(t, mem.keys(""))
	})

	t.Run("after a cancel", func(t *testing.T) {
		mem := newMemoryS3()
		d := newS3Destination(t, mem, "")
		tbl := openTable(t, d, testSettings())
		w, _ := newWriter(t, tbl, "aborted", false)
		write(t, w, testRows(0, 10)...)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(t, w.Abort(canceled))
		requireNoTempDirs(t, d.tempRoot)
	})

	t.Run("after a failed commit keeps staging for recovery", func(t *testing.T) {
		mem := newMemoryS3()
		d := newS3Destination(t, mem, "")
		tbl := openTable(t, d, testSettings())
		w, _ := newWriter(t, tbl, "chunk", true)
		write(t, w, testRows(0, 10)...)
		mem.failNext(memoryS3Put, tbl.backfillFinishObjectKey("chunk"))
		require.Error(t, w.Commit(ctx, nil))
		staged := mem.keys(tbl.stagingRootPrefix())
		require.NotEmpty(t, staged, "uploaded files stay")
		require.NoError(t, w.Abort(ctx))
		require.Equal(t, staged, mem.keys(tbl.stagingRootPrefix()), "Abort is local only")
		requireNoTempDirs(t, d.tempRoot)

		_, state := newWriter(t, tbl, "next", true)
		require.Nil(t, state)
		require.Empty(t, mem.keys(tbl.stagingRootPrefix()), "the next unit discards the unfinished chunk")
	})
}

// TestCDCRetryAfterFailedCommit: a CDC unit's retry reads the committed state in NewWriter, so it
// resumes where the store says. Rows are committed once.
func TestCDCRetryAfterFailedCommit(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		fail      func(tbl *parquetTable, mem *memoryS3)
		committed bool
	}{
		{name: "upload failed", fail: func(_ *parquetTable, mem *memoryS3) {
			mem.failNextMatch(memoryS3Put, func(k string) bool { return strings.HasSuffix(k, ".parquet") })
		}},
		{name: "promotion failed", committed: true, fail: func(_ *parquetTable, mem *memoryS3) {
			mem.failNextMatch(memoryS3Copy, func(string) bool { return true })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := newMemoryS3()
			tbl := openTable(t, newS3Destination(t, mem, ""), testSettings())
			first := &types.MetadataState{State: `{"lsn":"1/1"}`}
			w, _ := newWriter(t, tbl, "cdc-1", false)
			write(t, w, testRows(0, 5)...)
			require.NoError(t, w.Commit(ctx, first))

			attempt, prev := newWriter(t, tbl, "cdc-2", false)
			require.Equal(t, first, prev)
			write(t, attempt, testRows(5, 5)...)
			tc.fail(tbl, mem)
			next := &types.MetadataState{State: `{"lsn":"1/2"}`}
			require.Error(t, attempt.Commit(ctx, next))
			require.NoError(t, attempt.Abort(ctx))

			retry, prev := newWriter(t, tbl, "cdc-3", false) // a CDC retry gets a new ID
			if tc.committed {
				require.Equal(t, next, prev, "the failed attempt is finished: the driver resumes after it")
				require.NoError(t, retry.Commit(ctx, prev))
			} else {
				require.Equal(t, first, prev, "the failed attempt is discarded: the driver reads again")
				write(t, retry, testRows(5, 5)...)
				require.NoError(t, retry.Commit(ctx, next))
			}
			rows := finalRows(t, tbl, mem)
			require.Len(t, rows, 10)
			for i := 1; i < len(rows); i++ {
				require.NotEqual(t, rows[i-1][constants.OlakeID], rows[i][constants.OlakeID], "each row once")
			}
			state, err := tbl.readMetadata(ctx)
			require.NoError(t, err)
			require.Equal(t, next, state)
		})
	}
}

func TestWriteFailures(t *testing.T) {
	ctx := context.Background()

	t.Run("a partition folder that can't be made", func(t *testing.T) {
		dir := t.TempDir()
		settings := testSettings()
		tbl := openTable(t, newLocalDestination(dir), settings)
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "namespace"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, testBasePath), []byte("a file"), 0o600))
		w, _ := newWriter(t, tbl, "fail", true)
		err := w.Write(ctx, newRecord(t, tbl.Schema(), testRows(0, 1)...))
		require.Error(t, err)
		require.True(t, destination.IsWriteFailure(err), "%v", err)
		require.NoError(t, w.Abort(ctx))
	})

	t.Run("a record the file can't hold", func(t *testing.T) {
		dir := t.TempDir()
		tbl := openTable(t, newLocalDestination(dir), testSettings())
		w, _ := newWriter(t, tbl, "fail", true)
		bad := arrow.NewSchema([]arrow.Field{{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true}}, nil)
		rec := newRecordWithNulls(t, bad, 1)
		require.Error(t, w.Write(ctx, rec))
		require.NoError(t, w.Abort(ctx))
		require.Empty(t, parquetFiles(t, dir))
	})
}

// newRecordWithNulls is a record of n null rows.
func newRecordWithNulls(t *testing.T, s *arrow.Schema, n int) arrow.RecordBatch {
	t.Helper()
	rows := make([]row, n)
	for i := range rows {
		rows[i] = row{}
	}
	return newRecord(t, s, rows...)
}

// TestConcurrentWriters runs many backfill Writers of one table at once, each writing, evolving
// and committing, in local mode and on an object store.
func TestConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	const writers, perWriter = 8, 300
	for _, mode := range []string{"local", "s3"} {
		t.Run(mode, func(t *testing.T) {
			var d *parquetDestination
			var mem *memoryS3
			dir := t.TempDir()
			if mode == "local" {
				d = newLocalDestination(dir)
			} else {
				mem = newMemoryS3()
				d = newS3Destination(t, mem, "root")
			}
			d.maxFileBytes = 16 * 1024
			settings := testSettings()
			settings.PartitionRegex = "/{name,,}"
			settings.Partition = pipelinePartitionFields(settings.PartitionRegex, identity)
			tbl := openTable(t, d, settings)

			var wg sync.WaitGroup
			errs := make(chan error, writers)
			for n := range writers {
				wg.Go(func() {
					if err := concurrentUnit(ctx, tbl, n, perWriter); err != nil {
						errs <- fmt.Errorf("writer %d: %w", n, err)
					}
				})
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}

			for n := range writers {
				_, ok := tbl.Schema().FieldsByName(fmt.Sprintf("extra_%d", n))
				require.True(t, ok)
			}
			var rows []row
			if mode == "local" {
				_, rows = readAll(t, dir)
			} else {
				rows = finalRows(t, tbl, mem)
				state, err := tbl.readMetadata(ctx)
				require.NoError(t, err)
				require.Len(t, state.FullRefreshCommittedIDs, writers)
				require.Empty(t, mem.keys(tbl.stagingRootPrefix()))
				requireNoTempDirs(t, d.tempRoot)
			}
			require.Len(t, rows, writers*perWriter)
			for i := 1; i < len(rows); i++ {
				require.NotEqual(t, rows[i-1][constants.OlakeID], rows[i][constants.OlakeID])
			}
		})
	}
}

// concurrentUnit is one Writer's unit: write half, evolve a column of its own, write the rest
// with the evolved schema, commit.
func concurrentUnit(ctx context.Context, tbl *parquetTable, n, rows int) error {
	w, _, err := tbl.NewWriter(ctx, destination.WriterOptions{ID: fmt.Sprintf("chunk-%d", n), Backfill: true})
	if err != nil {
		return err
	}
	fail := func(err error) error {
		return errors.Join(err, w.Abort(ctx))
	}
	batch := func(s *arrow.Schema, from, count int) error {
		rs := testRows(n*rows+from, count)
		for i := range rs {
			rs[i]["name"] = []string{"a", "b", "c"}[i%3]
			rs[i][fmt.Sprintf("extra_%d", n)] = "x"
		}
		rec, err := buildRecord(s, rs)
		if err != nil {
			return err
		}
		return w.Write(ctx, rec)
	}
	if err := batch(tbl.Schema(), 0, rows/2); err != nil {
		return fail(err)
	}
	proposed := arrow.NewSchema(append(tbl.Schema().Fields(),
		arrow.Field{Name: fmt.Sprintf("extra_%d", n), Type: arrow.BinaryTypes.String, Nullable: true}), nil)
	s, err := w.EvolveSchema(ctx, proposed)
	if err != nil {
		return fail(err)
	}
	if err := batch(s, rows/2, rows-rows/2); err != nil {
		return fail(err)
	}
	if err := w.Commit(ctx, nil); err != nil {
		return fail(err)
	}
	return nil
}

func TestDropTablesLocal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := newLocalDestination(dir)
	dotted := destination.TableRef{SourceNamespace: "my.db", DestinationTableName: "users"}
	for _, ref := range []destination.TableRef{testSettings().Ref, {SourceNamespace: "namespace", DestinationTableName: "table_backup"}, dotted} {
		settings := testSettings()
		settings.Ref = ref
		tbl := openTable(t, d, settings)
		w, _ := newWriter(t, tbl, "x", true)
		write(t, w, testRows(0, 1)...)
		require.NoError(t, w.Commit(ctx, nil))
	}
	require.Len(t, parquetFiles(t, dir), 3)

	require.NoError(t, d.DropTables(ctx, nil), "no tables: nothing to do")
	require.Len(t, parquetFiles(t, dir), 3)

	require.NoError(t, d.DropTables(ctx, []destination.TableRef{testSettings().Ref, dotted,
		{SourceNamespace: "never", DestinationTableName: "written"}}))
	require.NoDirExists(t, filepath.Join(dir, testBasePath))
	require.NoDirExists(t, filepath.Join(dir, "my.db", "users"), "the folder its files were written to")
	require.Len(t, parquetFiles(t, filepath.Join(dir, "namespace", "table_backup")), 1, "a sibling stays")

	// A database override names the folder.
	override := destination.TableRef{DestinationDatabase: "override", SourceNamespace: "namespace", DestinationTableName: "table_backup"}
	require.Equal(t, filepath.Join("override", "table_backup"), basePath(override))

	err := (&parquetDestination{cfg: &Config{}}).DropTables(ctx, []destination.TableRef{testSettings().Ref})
	require.ErrorContains(t, err, "invalid configuration found")
}

// cdcLSN is a driver's CDC column (Postgres): an OLake column of the raw layout by its _cdc_ name.
const cdcLSN = "_cdc_lsn"
