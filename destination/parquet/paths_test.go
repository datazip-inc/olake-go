package parquet

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// todayPartitionedFilePath is the path rendering of earlier versions, kept as it was but for the
// receiver: the stream's regex, its ResolveColumnName and the table path are arguments. It is the
// oracle the path template is compared with.
func todayPartitionedFilePath(basePath, pattern string, resolve func(string) string, values map[string]any, olakeTimestamp time.Time) string {
	if pattern == "" {
		return basePath
	}
	// path pattern example /{col_name, 'fallback', granularity}/random_string/{col_name, fallback, granularity}
	patternRegex := regexp.MustCompile(constants.PartitionRegexParquet)

	// Replace placeholders
	result := patternRegex.ReplaceAllStringFunc(pattern, func(match string) string {
		trimmed := strings.Trim(match, "{}")
		regexVarBlock := strings.Split(trimmed, ",")

		if len(regexVarBlock) < 3 {
			return ""
		}

		colName := strings.TrimSpace(strings.Trim(regexVarBlock[0], `'`))
		defaultValue := strings.TrimSpace(strings.Trim(regexVarBlock[1], `'`))
		granularity := strings.TrimSpace(strings.Trim(regexVarBlock[2], `'`))
		if defaultValue == "" {
			defaultValue = fmt.Sprintf("default_%s", colName)
		}

		granularityFunction := func(value any) string {
			if granularity != "" {
				timestampInterface, err := typeutils.ReformatValue(types.Timestamp, value)
				if err == nil {
					timestamp, converted := timestampInterface.(time.Time)
					if converted {
						switch granularity {
						case "HH":
							value = fmt.Sprintf("%02d", timestamp.UTC().Hour())
						case "DD":
							value = fmt.Sprintf("%02d", timestamp.UTC().Day())
						case "WW":
							_, week := timestamp.UTC().ISOWeek()
							value = fmt.Sprintf("%02d", week)
						case "MM":
							value = fmt.Sprintf("%02d", int(timestamp.UTC().Month()))
						case "YYYY":
							value = timestamp.UTC().Year()
						}
					}
				}
			}
			if b, isBytes := value.([]byte); isBytes {
				return url.QueryEscape(base64.StdEncoding.EncodeToString(b))
			}
			return fmt.Sprintf("%v", value)
		}
		if colName == "now()" {
			return granularityFunction(olakeTimestamp)
		}
		resolvedColName := resolve(colName)
		value, exists := values[resolvedColName]
		if !exists {
			value, exists = values[colName]
		}
		if exists && value != nil {
			return granularityFunction(value)
		}
		return defaultValue
	})

	if result == "" {
		// use default for invalid partitions
		return basePath
	}
	return filepath.Join(basePath, strings.TrimSuffix(result, "/"))
}

// pipelinePartitionFields is the pipeline's partitionFields (pipeline/settings.go), which builds
// TableSettings.Partition: the engine gets the blocks parsed this way.
func pipelinePartitionFields(regex string, resolve func(string) string) []destination.PartitionField {
	var out []destination.PartitionField
	for _, m := range regexp.MustCompile(constants.PartitionRegexParquet).FindAllStringSubmatch(regex, -1) {
		parts := strings.Split(m[1], ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(strings.Trim(strings.TrimSpace(parts[i]), `'"`))
		}
		col := strings.Replace(parts[0], "now()", constants.OlakeTimestamp, 1)
		out = append(out, destination.PartitionField{Column: resolve(col), Source: col, Args: parts[1:]})
	}
	return out
}

func identity(s string) string { return s }

func ts(s string) time.Time {
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return v.UTC()
}

// pathCase is one template over a few rows. Each row is rendered by the oracle (with the row's
// values as earlier versions held them) and by the pathPartitioner (with the row as an Arrow
// record).
type pathCase struct {
	name     string
	template string
	sources  []string      // source column names of the record's columns, in fields order
	fields   []arrow.Field // the record's columns besides _olake_id and _olake_timestamp
	rows     []row         // Arrow form; _olake_timestamp defaults to testTime
	// sourceKeys: the oracle's values map is keyed by source names (raw mode: the unflattened row).
	sourceKeys bool
	// useSource: the stream keeps source column names (ResolveColumnName is the identity).
	useSource bool
}

func (c pathCase) resolve() func(string) string {
	if c.useSource {
		return identity
	}
	return utils.Reformat
}

// todayValues is a row as earlier versions held it: decimals are typeutils.Decimal, nulls are
// missing keys.
func (c pathCase) todayValues(t *testing.T, r row) map[string]any {
	t.Helper()
	values := map[string]any{}
	for i, f := range c.fields {
		v, ok := r[f.Name]
		if !ok || v == nil {
			continue
		}
		if dt, isDecimal := f.Type.(*arrow.Decimal128Type); isDecimal {
			d, err := typeutils.ReformatDecimal(types.DecimalOf(int(dt.Precision), int(dt.Scale)), v)
			require.NoError(t, err)
			v = d
		}
		// a date and a date-time without zone as the source sends them
		if f.Type.ID() == arrow.DATE32 {
			v = typeutils.NewDate(v.(time.Time))
		}
		if tsType, isTimestamp := f.Type.(*arrow.TimestampType); isTimestamp && tsType.TimeZone == "" {
			v = typeutils.NewDateTime(v.(time.Time))
		}
		key := f.Name
		if c.sourceKeys {
			key = c.sources[i]
		}
		values[key] = v
	}
	values[constants.OlakeID] = r[constants.OlakeID]
	values[constants.OlakeTimestamp] = r[constants.OlakeTimestamp]
	return values
}

func (c pathCase) settings() destination.TableSettings {
	resolve := c.resolve()
	return destination.TableSettings{
		PartitionRegex: c.template,
		Partition:      pipelinePartitionFields(c.template, resolve),
		Raw:            c.sourceKeys,
	}
}

func (c pathCase) schema() *arrow.Schema {
	fields := []arrow.Field{
		{Name: constants.OlakeID, Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: constants.OlakeTimestamp, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
	}
	return arrow.NewSchema(append(fields, c.fields...), nil)
}

func field(name string, typ arrow.DataType) arrow.Field {
	return arrow.Field{Name: name, Type: typ, Nullable: true}
}

func pathCases() []pathCase {
	str := arrow.BinaryTypes.String
	tsType := arrow.FixedWidthTypes.Timestamp_us
	return []pathCase{
		{
			name: "no template", template: "",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}, {}},
		},
		{
			name: "string values", template: "/{region, default, }",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}, {"region": nil}, {"region": ""}, {"region": "a/b"}, {"region": "spaced value"},
				{"region": "ünïcödé"}, {"region": "100%"}, {"region": "x?y=z&w"}},
		},
		{
			name: "empty default names the column", template: "/{region, , }",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "eu"}, {}},
		},
		{
			name: "timestamp granularities", template: "/{ts,,YYYY}/{ts,,MM}/{ts,,DD}/{ts,,HH}/{ts,,WW}",
			sources: []string{"ts"}, fields: []arrow.Field{field("ts", tsType)},
			rows: []row{
				{"ts": ts("2024-05-06T07:08:09.123456Z")},
				{"ts": ts("2021-01-03T23:59:59Z")}, // ISO week 53 of 2020
				{"ts": ts("2024-12-30T00:00:00Z")}, // ISO week 1 of 2025
				{"ts": ts("1969-12-31T23:59:59.999999Z")},
				{"ts": ts("0001-01-01T00:00:00Z")}, // year 1: ReformatDate keeps it
				{"ts": nil},
			},
		},
		{
			name: "timestamp without granularity", template: "/{ts, , }",
			sources: []string{"ts"}, fields: []arrow.Field{field("ts", tsType)},
			rows: []row{{"ts": ts("2024-05-06T07:08:09.123456Z")}, {"ts": ts("2024-05-06T07:08:09Z")}},
		},
		{
			name: "date values", template: "/{born, , }/{born,,YYYY}/{born,,MM}/{born,,DD}",
			sources: []string{"born"}, fields: []arrow.Field{field("born", arrow.FixedWidthTypes.Date32)},
			rows: []row{{"born": ts("2024-03-09T00:00:00Z")}, {"born": ts("1969-12-31T00:00:00Z")}, {"born": nil}},
		},
		{
			name: "date-time values without zone", template: "/{seen, , }/{seen,,HH}",
			sources: []string{"seen"}, fields: []arrow.Field{field("seen", &arrow.TimestampType{Unit: arrow.Microsecond})},
			rows: []row{{"seen": ts("2024-03-10T10:00:00.123456Z")}, {"seen": ts("2024-03-10T23:59:59Z")}},
		},
		{
			name: "now() reads _olake_timestamp", template: "/{now(), , YYYY}-{now(),,MM}/{now(),,DD}/x",
			rows: []row{
				{constants.OlakeTimestamp: ts("2024-02-29T12:00:00Z")},
				{constants.OlakeTimestamp: ts("2025-12-31T23:59:59.999999Z")},
			},
		},
		{
			name: "int64 without and with granularity", template: "{id, , }/{id,,YYYY}",
			sources: []string{"id"}, fields: []arrow.Field{field("id", arrow.PrimitiveTypes.Int64)},
			rows: []row{{"id": int64(0)}, {"id": int64(-1)}, {"id": int64(1700000000)}, {"id": nil}},
		},
		{
			name: "int32 with granularity is printed as is", template: "/{n,,DD}/{n,,}",
			sources: []string{"n"}, fields: []arrow.Field{field("n", arrow.PrimitiveTypes.Int32)},
			rows: []row{{"n": int32(42)}, {"n": int32(-7)}},
		},
		{
			name: "floats", template: "/{f, , }/{g, , }",
			sources: []string{"f", "g"},
			fields:  []arrow.Field{field("f", arrow.PrimitiveTypes.Float64), field("g", arrow.PrimitiveTypes.Float32)},
			rows: []row{
				{"f": 1.5, "g": float32(0.1)},
				{"f": -0.25, "g": float32(-3)},
				{"f": 1e21, "g": float32(1e-7)},
			},
		},
		{
			name: "booleans", template: "/flag={flag, none, }",
			sources: []string{"flag"}, fields: []arrow.Field{field("flag", arrow.FixedWidthTypes.Boolean)},
			rows: []row{{"flag": true}, {"flag": false}, {}},
		},
		{
			name: "decimals", template: "/{price,,}/{big,,DD}",
			sources: []string{"price", "big"},
			fields: []arrow.Field{
				field("price", &arrow.Decimal128Type{Precision: 10, Scale: 2}),
				field("big", &arrow.Decimal128Type{Precision: 38, Scale: 10}),
			},
			rows: []row{
				{"price": "12.50", "big": "-1234567890123456789012345678.0123456789"},
				{"price": "-0.01", "big": "0.0000000001"},
				{"price": "0.00"},
			},
		},
		{
			name: "bytes", template: "/{bin, , }/{bin,,DD}",
			sources: []string{"bin"}, fields: []arrow.Field{field("bin", arrow.BinaryTypes.Binary)},
			rows: []row{
				{"bin": []byte("k0000001")},
				{"bin": []byte{0xff, 0xfe, 0xfb}}, // a '/' in the base64 stays in one folder
				{"bin": []byte("2024-05-06")},     // a date in bytes takes the granularity
				{"bin": []byte{}},
			},
		},
		{
			name: "fixed binary", template: "/{code, , }",
			sources: []string{"code"}, fields: []arrow.Field{field("code", &arrow.FixedSizeBinaryType{ByteWidth: 4})},
			rows: []row{{"code": []byte{1, 2, 3, 4}}, {}},
		},
		{
			name: "strings with granularity", template: "/{s,,DD}/{s,,YYYY}",
			sources: []string{"s"}, fields: []arrow.Field{field("s", str)},
			rows: []row{
				{"s": "2024-03-15"}, {"s": "2024-03-15T10:11:12Z"}, {"s": "2024-03-15 10:11:12.123456"},
				{"s": "abc"}, {"s": "2024-13-45"}, {"s": ""},
			},
		},
		{
			name: "blocks with fewer than three parts render empty", template: "/{region}/{region, x}/{region,,}",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}, {}},
		},
		{
			name: "only short blocks: the table path", template: "{region}",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}},
		},
		{
			name: "literal text and trailing slashes", template: "static/{region,,}/tail/",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}, {}},
		},
		{
			name: "text around blocks", template: "/prefix-{region,,}-{id,,}-suffix//",
			sources: []string{"region", "id"},
			fields:  []arrow.Field{field("region", str), field("id", arrow.PrimitiveTypes.Int64)},
			rows:    []row{{"region": "us", "id": int64(1)}, {"id": int64(2)}},
		},
		{
			name: "quotes are trimmed before spaces", template: "/{region, 'fallback', }/{ 'region' , 'x' , 'DD' }",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}, {}},
		},
		{
			name: "quoted granularity", template: "/{ts,'none','DD'}",
			sources: []string{"ts"}, fields: []arrow.Field{field("ts", tsType)},
			rows: []row{{"ts": ts("2024-05-06T07:08:09Z")}, {}},
		},
		{
			name: "column name reformatted", template: "/{Region Name, , }/{CamelCase,,}",
			sources: []string{"Region Name", "CamelCase"},
			fields:  []arrow.Field{field("region_name", str), field("camelcase", str)},
			rows:    []row{{"region_name": "us", "camelcase": "x"}, {}},
		},
		{
			name: "source column names kept", template: "/{RegionName, , }",
			sources: []string{"RegionName"}, fields: []arrow.Field{field("RegionName", str)},
			rows:      []row{{"RegionName": "us"}, {}},
			useSource: true,
		},
		{
			name: "raw mode reads the source row by its source names", template: "/{Region Name, , }/{now(),,YYYY}",
			sources: []string{"Region Name"}, fields: []arrow.Field{field("region_name", str)},
			rows:       []row{{"region_name": "us"}, {}},
			sourceKeys: true,
		},
		{
			name: "a column the record lacks takes the default", template: "/{absent,,}/{absent, here, DD}",
			sources: []string{"region"}, fields: []arrow.Field{field("region", str)},
			rows: []row{{"region": "us"}},
		},
		{
			name: "one column in several blocks", template: "/{ts,,YYYY}/{region,,}/{ts,,MM}/{now(),,HH}",
			sources: []string{"ts", "region"},
			fields:  []arrow.Field{field("ts", tsType), field("region", str)},
			rows: []row{
				{"ts": ts("2024-05-06T07:08:09Z"), "region": "us", constants.OlakeTimestamp: ts("2024-01-01T05:00:00Z")},
				{"ts": ts("2023-01-06T07:08:09Z"), "region": "eu"},
				{"region": "us"},
			},
		},
		{
			name: "an unknown granularity prints the value", template: "/{ts,,QQ}",
			sources: []string{"ts"}, fields: []arrow.Field{field("ts", tsType)},
			rows: []row{{"ts": ts("2024-05-06T07:08:09Z")}},
		},
	}
}

// TestPathTemplateMatchesToday renders every row of every case with the oracle and with the
// pathPartitioner, and checks each row lands in the same folder, rows in source order.
func TestPathTemplateMatchesToday(t *testing.T) {
	ctx := context.Background()
	for _, tc := range pathCases() {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]row, len(tc.rows))
			for i, r := range tc.rows {
				rows[i] = row{constants.OlakeID: fmt.Sprintf("%03d", i), constants.OlakeTimestamp: testTime}
				for k, v := range r {
					rows[i][k] = v
				}
			}
			want := make(map[string]string, len(rows))
			for _, r := range rows {
				want[r[constants.OlakeID].(string)] = todayPartitionedFilePath(testBasePath, tc.template, tc.resolve(),
					tc.todayValues(t, r), r[constants.OlakeTimestamp].(time.Time))
			}

			p := newPathPartitioner(testBasePath, tc.settings())
			rec := newRecord(t, tc.schema(), rows...)
			defer rec.Release()
			parts, err := p.Split(ctx, rec)
			require.NoError(t, err)
			defer filewriter.ReleaseSlices(parts)

			got := map[string]string{}
			var order []string
			for _, s := range parts {
				rel, err := filepath.Rel(testBasePath, s.Partition.Key)
				require.NoError(t, err)
				require.Equal(t, rel, s.Partition.Path)
				require.True(t, s.Record.Schema().Equal(rec.Schema()))
				ids := s.Record.Column(0).(*array.String)
				prev := ""
				for i := range ids.Len() {
					id := ids.Value(i)
					require.Greater(t, id, prev, "rows keep source order inside a partition")
					prev = id
					got[id] = s.Partition.Key
					order = append(order, s.Partition.Key)
				}
			}
			require.Equal(t, want, got)

			// Partitions come in the order their first row came.
			var first []string
			for _, r := range rows {
				key := want[r[constants.OlakeID].(string)]
				if len(first) == 0 || !containsString(first, key) {
					first = append(first, key)
				}
			}
			var seen []string
			for _, s := range parts {
				seen = append(seen, s.Partition.Key)
			}
			require.Equal(t, first, seen)
			require.Len(t, order, len(rows))
		})
	}
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// TestTodayGetPartitionedFilePathCases runs the path cases earlier versions tested, through the
// pathPartitioner.
func TestTodayGetPartitionedFilePathCases(t *testing.T) {
	testCases := []struct {
		name  string
		value any // nil: the column is null
		want  string
	}{
		{name: "bytes render as escaped base64", value: []byte("k0000001"), want: "azAwMDAwMDE%3D"},
		{name: "a slash in the base64 stays in one directory", value: []byte{0xff, 0xfe, 0xfb}, want: "%2F%2F77"},
		{name: "a missing value takes the default", want: "default"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			settings := destination.TableSettings{
				PartitionRegex: "/{pk, default, }",
				Partition:      pipelinePartitionFields("/{pk, default, }", utils.Reformat),
			}
			p := newPathPartitioner(testBasePath, settings)
			s := arrow.NewSchema([]arrow.Field{field("pk", arrow.BinaryTypes.Binary)}, nil)
			rec := newRecord(t, s, row{"pk": tc.value})
			defer rec.Release()
			parts, err := p.Split(context.Background(), rec)
			require.NoError(t, err)
			defer filewriter.ReleaseSlices(parts)
			require.Len(t, parts, 1)
			require.Equal(t, filepath.Join(testBasePath, tc.want), parts[0].Partition.Key)
		})
	}

	// text renders as itself
	settings := destination.TableSettings{PartitionRegex: "/{pk, default, }", Partition: pipelinePartitionFields("/{pk, default, }", utils.Reformat)}
	rec := newRecord(t, arrow.NewSchema([]arrow.Field{field("pk", arrow.BinaryTypes.String)}, nil), row{"pk": "k0000001"})
	defer rec.Release()
	parts, err := newPathPartitioner(testBasePath, settings).Split(context.Background(), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)
	require.Equal(t, filepath.Join(testBasePath, "k0000001"), parts[0].Partition.Key)
}

// TestPathDifferencesFromToday pins where a path differs from earlier versions because Arrow holds
// the value differently: a timestamp with no granularity prints from microseconds in UTC (earlier
// versions: nanoseconds in the value's location).
func TestPathDifferencesFromToday(t *testing.T) {
	settings := destination.TableSettings{PartitionRegex: "/{ts, , }", Partition: pipelinePartitionFields("/{ts, , }", utils.Reformat)}
	p := newPathPartitioner(testBasePath, settings)
	value := time.Date(2024, 5, 6, 9, 8, 9, 123456789, time.FixedZone("CEST", 2*3600))
	rec := newRecord(t, arrow.NewSchema([]arrow.Field{field("ts", arrow.FixedWidthTypes.Timestamp_us)}, nil), row{"ts": value})
	defer rec.Release()
	parts, err := p.Split(context.Background(), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)

	today := todayPartitionedFilePath(testBasePath, "/{ts, , }", utils.Reformat, map[string]any{"ts": value}, testTime)
	require.Equal(t, filepath.Join(testBasePath, "2024-05-06 09:08:09.123456789 +0200 CEST"), today)
	require.Equal(t, filepath.Join(testBasePath, "2024-05-06 07:08:09.123456 +0000 UTC"), parts[0].Partition.Key)
}

// TestSplit covers the grouping: one path keeps the record, several take rows per path.
func TestSplit(t *testing.T) {
	ctx := context.Background()
	s := arrow.NewSchema([]arrow.Field{
		field(constants.OlakeID, arrow.BinaryTypes.String),
		field("region", arrow.BinaryTypes.String),
		field("n", arrow.PrimitiveTypes.Int64),
	}, nil)
	template := "/{region, none, }"
	p := newPathPartitioner(testBasePath, destination.TableSettings{PartitionRegex: template, Partition: pipelinePartitionFields(template, utils.Reformat)})

	t.Run("no rows, no slice", func(t *testing.T) {
		rec := newRecord(t, s)
		defer rec.Release()
		parts, err := p.Split(ctx, rec)
		require.NoError(t, err)
		require.Empty(t, parts)
	})

	t.Run("one path keeps the record", func(t *testing.T) {
		rec := newRecord(t, s, row{constants.OlakeID: "a", "region": "us"}, row{constants.OlakeID: "b", "region": "us"})
		defer rec.Release()
		parts, err := p.Split(ctx, rec)
		require.NoError(t, err)
		require.Len(t, parts, 1)
		require.Same(t, rec, parts[0].Record)
		filewriter.ReleaseSlices(parts) // the slice's reference only: rec stays usable
		require.Equal(t, int64(2), rec.NumRows())
	})

	t.Run("no template keeps the record", func(t *testing.T) {
		none := newPathPartitioner(testBasePath, destination.TableSettings{})
		rec := newRecord(t, s, row{constants.OlakeID: "a", "region": "us"}, row{constants.OlakeID: "b", "region": "eu"})
		defer rec.Release()
		parts, err := none.Split(ctx, rec)
		require.NoError(t, err)
		defer filewriter.ReleaseSlices(parts)
		require.Len(t, parts, 1)
		require.Same(t, rec, parts[0].Record)
		require.Equal(t, testBasePath, parts[0].Partition.Key)
		require.Equal(t, ".", parts[0].Partition.Path)
	})

	t.Run("interleaved paths", func(t *testing.T) {
		regions := []any{"us", "eu", "us", nil, "eu", "us", "ap"}
		var rows []row
		for i, r := range regions {
			rows = append(rows, row{constants.OlakeID: fmt.Sprint(i), "region": r, "n": int64(i * 10)})
		}
		rec := newRecord(t, s, rows...)
		defer rec.Release()
		parts, err := p.Split(ctx, rec)
		require.NoError(t, err)
		defer filewriter.ReleaseSlices(parts)

		type group struct {
			path string
			ids  []string
			ns   []int64
		}
		var got []group
		for _, part := range parts {
			g := group{path: part.Partition.Path}
			for i := range int(part.Record.NumRows()) {
				g.ids = append(g.ids, part.Record.Column(0).(*array.String).Value(i))
				g.ns = append(g.ns, part.Record.Column(2).(*array.Int64).Value(i))
			}
			got = append(got, g)
		}
		require.Equal(t, []group{
			{path: "us", ids: []string{"0", "2", "5"}, ns: []int64{0, 20, 50}},
			{path: "eu", ids: []string{"1", "4"}, ns: []int64{10, 40}},
			{path: "none", ids: []string{"3"}, ns: []int64{30}},
			{path: "ap", ids: []string{"6"}, ns: []int64{60}},
		}, got)
	})

	t.Run("a long run of one value", func(t *testing.T) {
		var rows []row
		for i := range 1000 {
			region := "us"
			if i >= 600 {
				region = "eu"
			}
			rows = append(rows, row{constants.OlakeID: fmt.Sprintf("%04d", i), "region": region})
		}
		rec := newRecord(t, s, rows...)
		defer rec.Release()
		parts, err := p.Split(ctx, rec)
		require.NoError(t, err)
		defer filewriter.ReleaseSlices(parts)
		require.Len(t, parts, 2)
		require.Equal(t, int64(600), parts[0].Record.NumRows())
		require.Equal(t, int64(400), parts[1].Record.NumRows())
	})

	t.Run("bytes are never remembered as equal", func(t *testing.T) {
		bs := arrow.NewSchema([]arrow.Field{field(constants.OlakeID, arrow.BinaryTypes.String), field("region", arrow.BinaryTypes.Binary)}, nil)
		rec := newRecord(t, bs,
			row{constants.OlakeID: "0", "region": []byte("a")},
			row{constants.OlakeID: "1", "region": []byte("b")},
			row{constants.OlakeID: "2", "region": []byte("a")})
		defer rec.Release()
		parts, err := p.Split(ctx, rec)
		require.NoError(t, err)
		defer filewriter.ReleaseSlices(parts)
		require.Len(t, parts, 2)
		require.Equal(t, "YQ%3D%3D", parts[0].Partition.Path)
		require.Equal(t, int64(2), parts[0].Record.NumRows())
	})
}

// TestBlockColumn: block i reads the column the pipeline resolved for block i; a block the two
// parses trim differently reads none, so it gets the default, as earlier versions did.
func TestBlockColumn(t *testing.T) {
	tests := []struct {
		name     string
		template string
		want     []string
	}{
		{name: "the pipeline's resolved name", template: "/{Region Name,,}/{id, x, }", want: []string{"region_name", "id"}},
		{name: "now()", template: "/{now(),,YYYY}", want: []string{constants.OlakeTimestamp}},
		{name: "quotes", template: "/{'Region Name',,}", want: []string{"region_name"}},
		{name: "a double-quoted column", template: `/{"id",,}`, want: []string{""}},
		{name: "a quote after a space", template: "/{ 'id' ,,}", want: []string{""}},
		{name: "a short block", template: "/{id}/{Region Name,,}", want: []string{"", "region_name"}},
	}
	resolve := func(s string) string { return strings.ToLower(strings.ReplaceAll(s, " ", "_")) }
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPathPartitioner(testBasePath, destination.TableSettings{
				PartitionRegex: tt.template, Partition: pipelinePartitionFields(tt.template, resolve)})
			var got []string
			for _, b := range p.blocks {
				got = append(got, b.column)
			}
			require.Equal(t, tt.want, got)
		})
	}
	// No pipeline fields (not a pipeline table): every block reads nothing.
	p := newPathPartitioner(testBasePath, destination.TableSettings{PartitionRegex: "/{id,,}"})
	require.Empty(t, p.blocks[0].column)
}
