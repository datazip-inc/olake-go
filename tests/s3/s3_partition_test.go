package s3

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The s3 partition tables, by source format.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
// Parquet has typed integer, long and decimal columns. CSV, JSON and XML infer numbers as double, so they get no
// bucket or truncate on numbers; JSON leaves out mixed_col, which holds raw numbers and cannot be a string partition,
// and XML keeps only its string and timestamp columns because it leaves every other value as a string.
var s3ParquetPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{int32_col,identity}/{int64_col,identity}" +
			"/{float32_col,identity}/{float_col,identity}" +
			"/{dec64_col,identity}/{bool_col,identity}/{str_col,identity}" +
			"/{ts_col,identity}/{dec32_col,bucket[4]}" +
			"/{dec_bytes_col,bucket[4]}/{unicode_col,identity}" +
			"/{float_max_col,identity}/{float_tiny_col,identity}" +
			"/{float32_max_col,identity}/{str_special_col,identity}" +
			"/{str_long_col,bucket[8]}/{ts_far_col,bucket[4]}" +
			"/{dec38_col,identity}" +
			"/{int_null_col,identity}/{bool_null_col,identity}",
		IcebergPartitions: map[int]int{1: 20},
		// Null rows: {int_null_col,,} names no default, so the writer names their folder itself,
		// default_int_null_col. The other null columns name a default of their own (null_<column>).
		// str_long_col is not in the Parquet regex of t1 and t2: its value is 100,000 characters, the Parquet writer
		// names the folder with the whole value, and the sync fails with "file name too long".
		ParquetRegex: "/{int32_col,null_int32_col,}/{int64_col,null_int64_col,}" +
			"/{float32_col,null_float32_col,}/{float_col,null_float_col,}" +
			"/{dec64_col,null_dec64_col,}/{bool_col,null_bool_col,}" +
			"/{str_col,null_str_col,}/{ts_col,null_ts_col,}" +
			"/{dec32_col,null_dec32_col,}/{dec_bytes_col,null_dec_bytes_col,}" +
			"/{unicode_col,null_unicode_col,}/{float_max_col,null_float_max_col,}" +
			"/{float_tiny_col,null_float_tiny_col,}/{float32_max_col,null_float32_max_col,}" +
			"/{str_special_col,null_str_special_col,}" +
			"/{ts_far_col,null_ts_far_col,}/{dec38_col,null_dec38_col,}" +
			"/{int_null_col,,}/{bool_null_col,null_bool_null_col,}",
		ParquetFolders: map[int]int{1: 20},
	},
	{
		Key: "t2",
		IcebergRegex: "/{int32_col,bucket[4]}/{int64_col,bucket[4]}" +
			"/{dec64_col,bucket[4]}/{str_col,bucket[8]}/{ts_col,bucket[4]}" +
			"/{unicode_col,bucket[8]}/{str_special_col,bucket[8]}" +
			"/{str_long_col,truncate[3]}/{ts_far_col,year}" +
			"/{dec38_col,bucket[4]}",
		IcebergPartitions: map[int]int{1: 10},
		ParquetRegex: "/{int32_col,null_int32_col,}/{int64_col,null_int64_col,}" +
			"/{dec64_col,null_dec64_col,}/{str_col,null_str_col,}" +
			"/{ts_col,null_ts_col,}/{unicode_col,null_unicode_col,}" +
			"/{str_special_col,null_str_special_col,}" +
			"/{ts_far_col,null_ts_far_col,YYYY}/{dec38_col,null_dec38_col,}",
		ParquetFolders: map[int]int{1: 10},
	},
	{
		Key: "t3",
		IcebergRegex: "/{int32_col,truncate[10]}/{int64_col,bucket[8]}" +
			"/{dec64_col,truncate[50]}/{str_col,truncate[3]}/{ts_col,year}" +
			"/{unicode_col,truncate[3]}/{str_special_col,truncate[3]}" +
			"/{ts_far_col,month}",
		IcebergPartitions: map[int]int{1: 8},
		ParquetRegex: "/{int32_col,null_int32_col,}/{int64_col,null_int64_col,}" +
			"/{dec64_col,null_dec64_col,}/{str_col,null_str_col,}" +
			"/{ts_col,null_ts_col,YYYY}/{unicode_col,null_unicode_col,}" +
			"/{str_special_col,null_str_special_col,}/{ts_far_col,null_ts_far_col,MM}",
		ParquetFolders: map[int]int{1: 7},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{int64_col,truncate[100]}/{ts_col,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{int64_col,null_int64_col,}/{ts_col,null_ts_col,MM}",
		ParquetFolders:    map[int]int{1: 3},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{ts_col,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{ts_col,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
}

var s3CSVPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{str_col,identity}/{ts_col,identity}/{mixed_col,identity}" +
			"/{bool_col,identity}/{float_col,identity}/{id,identity}",
		IcebergPartitions: map[int]int{1: 12},
		ParquetRegex: "/{str_col,null_str_col,}/{ts_col,null_ts_col,}" +
			"/{mixed_col,null_mixed_col,}/{bool_col,null_bool_col,}" +
			"/{float_col,null_float_col,}/{id,null_id,}",
		ParquetFolders: map[int]int{1: 12},
	},
	{
		Key:               "t2",
		IcebergRegex:      "/{str_col,bucket[8]}/{ts_col,year}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,YYYY}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t3",
		IcebergRegex:      "/{str_col,truncate[3]}/{ts_col,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,MM}",
		ParquetFolders:    map[int]int{1: 3},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{ts_col,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{ts_col,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{ts_col,bucket[4]}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,}",
		ParquetFolders:    map[int]int{1: 2},
	},
}

var s3JSONPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		IcebergRegex: "/{str_col,identity}/{ts_col,identity}/{bool_col,identity}" +
			"/{float_col,identity}/{id,identity}",
		IcebergPartitions: map[int]int{1: 11},
		ParquetRegex: "/{str_col,null_str_col,}/{ts_col,null_ts_col,}" +
			"/{bool_col,null_bool_col,}/{float_col,null_float_col,}" +
			"/{id,null_id,}",
		ParquetFolders: map[int]int{1: 11},
	},
	{
		Key:               "t2",
		IcebergRegex:      "/{str_col,bucket[8]}/{ts_col,year}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,YYYY}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t3",
		IcebergRegex:      "/{str_col,truncate[3]}/{ts_col,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,MM}",
		ParquetFolders:    map[int]int{1: 3},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{ts_col,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{ts_col,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{ts_col,bucket[4]}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,}",
		ParquetFolders:    map[int]int{1: 2},
	},
}

var s3XMLPartitionCases = []integration.PartitionCase{
	{
		Key:               "t1",
		IcebergRegex:      "/{str_col,identity}/{ts_col,identity}/{mixed_col,identity}",
		IcebergPartitions: map[int]int{1: 5},
		ParquetRegex: "/{str_col,null_str_col,}/{ts_col,null_ts_col,}" +
			"/{mixed_col,null_mixed_col,}",
		ParquetFolders: map[int]int{1: 5},
	},
	{
		Key:               "t2",
		IcebergRegex:      "/{str_col,bucket[8]}/{ts_col,year}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,YYYY}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t3",
		IcebergRegex:      "/{str_col,truncate[3]}/{ts_col,month}",
		IcebergPartitions: map[int]int{1: 3},
		ParquetRegex:      "/{str_col,null_str_col,}/{ts_col,null_ts_col,MM}",
		ParquetFolders:    map[int]int{1: 3},
	},
	{
		Key:               "t4",
		IcebergRegex:      "/{ts_col,day}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,DD}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t5",
		IcebergRegex:      "/{ts_col,hour}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,HH}",
		ParquetFolders:    map[int]int{1: 2},
	},
	{
		Key:               "t6",
		IcebergRegex:      "/{ts_col,bucket[4]}",
		IcebergPartitions: map[int]int{1: 2},
		ParquetRegex:      "/{ts_col,null_ts_col,}",
		ParquetFolders:    map[int]int{1: 2},
	},
}

// s3RowKeyColumn is the column the seeded rows are told apart by: the id every file row carries.
const s3RowKeyColumn = "id"

// s3Setter changes the values of a seeded row's file so it lands in another partition than the base files do.
type s3Setter func(*rowValues)

// s3Setters give, for each column a partition regex names, the change to a row's values that sets it. One map serves
// every format: a builder writes only the fields its format has and ignores the rest. Every change keeps the row inside
// the filter (str_col not empty, float_col under 100). A column that follows another one (dec_bytes_col follows
// dec32_col, date_col follows ts_col) moves with it.
var s3Setters = map[string]s3Setter{
	"str_col":   func(v *rowValues) { v.Str = "abc" },
	"bool_col":  func(v *rowValues) { v.Bool = false },
	"float_col": func(v *rowValues) { v.Float = 1.5 },
	"mixed_col": func(v *rowValues) { v.Mixed = "text" },
	// the text formats write ts_col from TS, Parquet from TSMicro
	"ts_col": func(v *rowValues) {
		v.TS = time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC)
		v.TSMicro = v.TS
	},

	"int32_col":       func(v *rowValues) { v.Int32 = 7 },
	"int64_col":       func(v *rowValues) { v.Int64 = 7 },
	"float32_col":     func(v *rowValues) { v.Float32 = 2.5 },
	"dec64_col":       func(v *rowValues) { v.Dec64 = 7654321 },
	"dec32_col":       func(v *rowValues) { v.Dec32 = 777 },
	"dec_bytes_col":   func(v *rowValues) { v.Dec32 = -555 },
	"unicode_col":     func(v *rowValues) { v.Unicode = "ü" },
	"float_max_col":   func(v *rowValues) { v.FloatMax = 1.5 },
	"float_tiny_col":  func(v *rowValues) { v.FloatTiny = 1.5 },
	"float32_max_col": func(v *rowValues) { v.Float32Max = 1.5 },
	"str_special_col": func(v *rowValues) { v.Special = "plain" },
	"str_long_col":    func(v *rowValues) { v.LongStr = "short" },
	"ts_far_col":      func(v *rowValues) { v.TSFar = time.Date(2024, 12, 31, 23, 59, 59, 0, time.UTC) },
	"dec38_col":       func(v *rowValues) { v.Dec38 = "7" },
	"int_null_col":    func(v *rowValues) { v.NullInt = ptr(int64(7)) },
	"bool_null_col":   func(v *rowValues) { v.NullBool = ptr(true) },
}

// s3Expected is every value a synced row of the variant carries for the file values vals: what ExpectedRowData builds
// with the sub-second timestamps of WriterExpectedData over it (see applyWriterExpectations).
func (v S3TestVariant) s3Expected(vals rowValues) map[string]any {
	expected := v.ExpectedRowData(vals)
	if v.WriterExpectedData != nil {
		maps.Copy(expected, v.WriterExpectedData(vals))
	}
	return expected
}

// s3SeedRow is the row that sets column: the file values it changes (a setter, which is the PartitionValue's Source)
// and, for every column whose expected value then differs from the base row's, that value, so a column that follows the
// one set is expected too.
func (v S3TestVariant) s3SeedRow(column string, setter s3Setter) integration.PartitionRow {
	changed := seedValues
	setter(&changed)
	base, expected := v.s3Expected(seedValues), v.s3Expected(changed)
	row := integration.PartitionRow{column: {Source: setter, Expected: expected[column]}}
	for name, value := range expected {
		if _, set := row[name]; !set && value != nil && !reflect.DeepEqual(value, base[name]) {
			row[name] = integration.PartitionValue{Source: setter, Expected: value}
		}
	}
	return row
}

// s3PartitionCases is the partition tables of the variant's source format, each with one seeded row for every column
// of its regex (see s3SeedRow). The rows are files of one row each (see seedPartitionFiles).
func s3PartitionCases(variant S3TestVariant) []integration.PartitionCase {
	var cases []integration.PartitionCase
	switch variant.DataFormat {
	case "csv":
		cases = s3CSVPartitionCases
	case "json":
		cases = s3JSONPartitionCases
	case "xml":
		cases = s3XMLPartitionCases
	default:
		cases = s3ParquetPartitionCases
	}
	seeded := slices.Clone(cases)
	for i, partitionCase := range seeded {
		seeded[i].Rows = nil
		for _, column := range partitionCase.Columns() {
			if column == s3RowKeyColumn {
				continue
			}
			setter, ok := s3Setters[column]
			if !ok {
				panic(fmt.Sprintf("s3 partition case %q partitions on %s, which has no seeded value", partitionCase.Key, column))
			}
			seeded[i].Rows = append(seeded[i].Rows, variant.s3SeedRow(column, setter))
		}
	}
	return seeded
}

// s3PartitionOptions are the options every S3 partition table is built with. Rows are keyed by id: XML returns it as
// text, the CSV and JSON parsers as a double (which the keyed rows compare by value) and Parquet as a bigint. A
// file cannot delete a row, so there is no seeded delete; an update is a file that repeats the row's id.
func s3PartitionOptions(variant S3TestVariant) []integration.PartitionOption {
	options := []integration.PartitionOption{integration.PartitionNoDelete(), integration.PartitionKeyColumn(s3RowKeyColumn)}
	if variant.DataFormat == "xml" {
		options = append(options, integration.PartitionIDKey(func(id int64) any { return strconv.FormatInt(id, 10) }))
	}
	return options
}

// s3RowSetter is the setter of a seeded row: the Source of any of its columns.
func s3RowSetter(row integration.PartitionRow) s3Setter {
	for _, value := range row {
		return value.Source.(s3Setter)
	}
	return func(*rowValues) {}
}

// seedPartitionFiles uploads one file of one row for each seeded row i of the case, with the id firstID+i and the
// values base takes from the row rowOf(i); a file is gzipped on every other row where the variant allows it. The first
// file waits for the next second when wait is set (see putFile).
func (v S3TestVariant) seedPartitionFiles(ctx context.Context, t *testing.T, src s3Source, prefix, name string, partitionCase integration.PartitionCase, count int, firstID int64, base rowValues, rowOf func(i int) int, wait bool, excluded []string) {
	t.Helper()
	for i := 0; i < count; i++ {
		vals := base
		vals.Rows = 1
		s3RowSetter(partitionCase.SeedRows()[rowOf(i)])(&vals)
		v.putFile(ctx, t, src, prefix, fmt.Sprintf("%s_%d", name, i), v.BuildFile, firstID+int64(i), vals, v.Gzipped && i%2 == 1, wait && i == 0, excluded)
	}
}

// s3PartitionCaseOf finds the partition case of a table by its key.
func s3PartitionCaseOf(t *testing.T, variant S3TestVariant, key string) integration.PartitionCase {
	t.Helper()
	for _, partitionCase := range s3PartitionCases(variant) {
		if partitionCase.Key == key {
			return partitionCase
		}
	}
	t.Fatalf("no partition table has the key %q", key)
	return integration.PartitionCase{}
}
