package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
)

// checkedMem is an allocator that fails the test if anything taken from it is still held when the
// test ends.
func checkedMem(t *testing.T) *memory.CheckedAllocator {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	return mem
}

// iceType is the Arrow type the engine uses for an Iceberg type.
func iceType(t testing.TB, name string) arrow.DataType {
	t.Helper()
	dt, err := arrowTypeOf(name)
	require.NoError(t, err)
	return dt
}

// buildColumn builds an array of type dt; nil appends a null. A timestamp or date takes a
// time.Time (or its raw arrow.Timestamp / arrow.Date32), a time a time.Duration since midnight, a
// decimal and a uuid their text.
func buildColumn(t testing.TB, mem memory.Allocator, dt arrow.DataType, vals ...any) arrow.Array {
	t.Helper()
	b := array.NewBuilder(mem, dt)
	defer b.Release()
	for _, v := range vals {
		if v == nil {
			b.AppendNull()
			continue
		}
		switch b := b.(type) {
		case *array.BooleanBuilder:
			b.Append(v.(bool))
		case *array.Int32Builder:
			b.Append(v.(int32))
		case *array.Int64Builder:
			b.Append(v.(int64))
		case *array.Float32Builder:
			b.Append(v.(float32))
		case *array.Float64Builder:
			b.Append(v.(float64))
		case *array.StringBuilder:
			b.Append(v.(string))
		case *array.BinaryBuilder:
			b.Append(v.([]byte))
		case *array.FixedSizeBinaryBuilder:
			b.Append(v.([]byte))
		case *array.Decimal128Builder:
			d := dt.(*arrow.Decimal128Type)
			n, err := decimal128.FromString(v.(string), d.Precision, d.Scale)
			require.NoError(t, err)
			b.Append(n)
		case *array.Date32Builder:
			if raw, ok := v.(arrow.Date32); ok {
				b.Append(raw)
				continue
			}
			b.Append(arrow.Date32FromTime(v.(time.Time)))
		case *array.Time64Builder:
			b.Append(arrow.Time64(v.(time.Duration).Microseconds()))
		case *array.TimestampBuilder:
			if raw, ok := v.(arrow.Timestamp); ok {
				b.Append(raw)
				continue
			}
			ts, err := arrow.TimestampFromTime(v.(time.Time), dt.(*arrow.TimestampType).Unit)
			require.NoError(t, err)
			b.Append(ts)
		case *extensions.UUIDBuilder:
			require.NoError(t, b.AppendValueFromString(v.(string)))
		default:
			t.Fatalf("no test builder for %s", dt)
		}
	}
	return b.NewArray()
}

// transformed is one row of a transform's result: the partition value the commit sends and the
// path text before escaping.
type transformed struct {
	value any
	human string
}

func (r transformed) String() string { return fmt.Sprintf("%#v %q", r.value, r.human) }

// runTransform applies a transform to a column built from vals and reads back every row.
func runTransform(t *testing.T, transform string, dt arrow.DataType, vals ...any) ([]transformed, error) {
	t.Helper()
	mem := checkedMem(t)
	col := buildColumn(t, mem, dt, vals...)
	defer col.Release()
	kind, arg, err := parseTransform(transform)
	require.NoError(t, err)
	f := partitionField{column: "c", kind: kind, argument: arg}
	out, err := f.apply(mem, col)
	if err != nil {
		return nil, err
	}
	defer out.Release()
	require.Equal(t, col.Len(), out.Len())
	rows := make([]transformed, out.Len())
	for i := range rows {
		rows[i] = transformed{value: partitionValue(out, i), human: humanValue(&f, out, i)}
	}
	return rows, nil
}

func mustTransform(t *testing.T, transform string, dt arrow.DataType, vals ...any) []transformed {
	t.Helper()
	rows, err := runTransform(t, transform, dt, vals...)
	require.NoError(t, err)
	return rows
}

var nullRow = transformed{value: nil, human: nullPath}

func TestParseTransform(t *testing.T) {
	valid := []struct {
		in   string
		kind transformKind
		arg  int
	}{
		{"identity", transformIdentity, 0},
		{"IDENTITY", transformIdentity, 0},
		{" day ", transformDay, 0},
		{"year", transformYear, 0},
		{"Month", transformMonth, 0},
		{"hour", transformHour, 0},
		{"void", transformVoid, 0},
		{"bucket[16]", transformBucket, 16},
		{"Bucket[1]", transformBucket, 1},
		{"bucket[2147483647]", transformBucket, math.MaxInt32},
		{"truncate[10]", transformTruncate, 10},
	}
	for _, c := range valid {
		kind, arg, err := parseTransform(c.in)
		require.NoError(t, err, c.in)
		assert.Equal(t, c.kind, kind, c.in)
		assert.Equal(t, c.arg, arg, c.in)
	}
	invalid := []string{
		"", "foo", "bucket", "bucket[]", "bucket[x]", "bucket[0]", "bucket[-1]", "bucket[16",
		"bucket[2147483648]", "bucket[99999999999999999999]", "truncate", "truncate[0]", "day[3]",
		"identity[1]", "void[2]", "bucket[16][2]", "bucket(16)",
	}
	for _, in := range invalid {
		_, _, err := parseTransform(in)
		assert.Error(t, err, "%q", in)
	}
}

// partitionSourceTypes are the Iceberg types the engine reads, with a sample value each.
var partitionSourceTypes = []struct {
	name   string
	sample any
}{
	{"boolean", true},
	{"int", int32(-7)},
	{"long", int64(-7)},
	{"float", float32(1.5)},
	{"double", 2.5},
	{"string", "iceberg"},
	{"binary", []byte{0, 1, 2, 3}},
	{"fixed[4]", []byte{0, 1, 2, 3}},
	{"decimal(10, 2)", "-14.20"},
	{"date", time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)},
	{"time", 22*time.Hour + 31*time.Minute + 8*time.Second},
	{"timestamp", time.Date(1969, 12, 31, 23, 0, 0, 1000, time.UTC)},
	{"timestamptz", time.Date(1969, 12, 31, 23, 0, 0, 1000, time.UTC)},
	{"timestamp_ns", time.Date(1969, 12, 31, 23, 0, 0, 1, time.UTC)},
	{"timestamptz_ns", time.Date(1969, 12, 31, 23, 0, 0, 1, time.UTC)},
	{"uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7"},
}

// TestCheckSource checks which source types each transform takes, per the Iceberg spec's
// "Partition Transforms" table (identity on uuid refused: the commit carries no uuid value), and
// that every pair it allows runs.
func TestCheckSource(t *testing.T) {
	timestamps := []string{"timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"}
	var all, notUUID []string
	for _, s := range partitionSourceTypes {
		all = append(all, s.name)
		if s.name != "uuid" {
			notUUID = append(notUUID, s.name)
		}
	}
	allows := map[string][]string{
		"identity":    notUUID,
		"year":        append(slices.Clone(timestamps), "date"),
		"month":       append(slices.Clone(timestamps), "date"),
		"day":         append(slices.Clone(timestamps), "date"),
		"hour":        timestamps,
		"bucket[16]":  append(slices.Clone(timestamps), "int", "long", "decimal(10, 2)", "date", "time", "string", "uuid", "fixed[4]", "binary"),
		"truncate[4]": {"int", "long", "decimal(10, 2)", "string", "binary"},
		"void":        all,
	}
	for transform, ok := range allows {
		kind, _, err := parseTransform(transform)
		require.NoError(t, err)
		for _, src := range partitionSourceTypes {
			t.Run(transform+"/"+src.name, func(t *testing.T) {
				want := slices.Contains(ok, src.name)
				err := checkSource(kind, iceType(t, src.name))
				if !want {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				if kind == transformVoid {
					return
				}
				rows, err := runTransform(t, transform, iceType(t, src.name), src.sample, nil)
				require.NoError(t, err)
				assert.NotNil(t, rows[0].value)
				assert.Equal(t, nullRow, rows[1])
			})
		}
	}
	// Arrow types Iceberg doesn't have take no transform but void.
	for _, dt := range []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.LargeString, arrow.FixedWidthTypes.Time64ns,
		arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Date64,
	} {
		for kind := transformIdentity; kind < transformVoid; kind++ {
			assert.Error(t, checkSource(kind, dt), "transform %d on %s", kind, dt)
		}
		assert.NoError(t, checkSource(transformVoid, dt))
	}
}

// TestBucketSpecHashes checks the hash of every type against the Iceberg spec's appendix B test
// values, and that bucket[2147483647] keeps the hash with its sign bit dropped.
func TestBucketSpecHashes(t *testing.T) {
	pst := time.FixedZone("-08:00", -8*3600)
	at := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
	vectors := []struct {
		typ   string
		value any
		hash  int32
	}{
		{"int", int32(34), 2017239379},
		{"long", int64(34), 2017239379},
		{"decimal(9, 2)", "14.20", -500754589},
		{"date", time.Date(2017, 11, 16, 0, 0, 0, 0, time.UTC), -653330422},
		{"time", 22*time.Hour + 31*time.Minute + 8*time.Second, -662762989},
		{"timestamp", at, -2047944441},
		{"timestamp", at.Add(time.Microsecond), -1207196810},
		{"timestamptz", time.Date(2017, 11, 16, 14, 31, 8, 0, pst), -2047944441},
		{"timestamptz", time.Date(2017, 11, 16, 14, 31, 8, 1000, pst), -1207196810},
		{"timestamp_ns", at, -2047944441},
		{"timestamp_ns", at.Add(1001 * time.Nanosecond), -1207196810},
		{"timestamptz_ns", time.Date(2017, 11, 16, 14, 31, 8, 0, pst), -2047944441},
		{"timestamptz_ns", time.Date(2017, 11, 16, 14, 31, 8, 1001, pst), -1207196810},
		{"string", "iceberg", 1210000089},
		{"uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7", 1488055340},
		{"fixed[4]", []byte{0, 1, 2, 3}, -188683207},
		{"binary", []byte{0, 1, 2, 3}, -188683207},
	}
	for _, v := range vectors {
		t.Run(fmt.Sprintf("%s/%v", v.typ, v.value), func(t *testing.T) {
			mem := checkedMem(t)
			col := buildColumn(t, mem, iceType(t, v.typ), v.value)
			defer col.Release()
			hash, err := bucketHasher(col)
			require.NoError(t, err)
			assert.Equal(t, v.hash, int32(hash(0))) // #nosec G115 -- the spec prints the hash as a signed int

			rows := mustTransform(t, "bucket[2147483647]", iceType(t, v.typ), v.value, nil)
			masked := int32(uint32(v.hash) & math.MaxInt32) // #nosec G115 -- below 2^31
			assert.Equal(t, []transformed{{masked, fmt.Sprint(masked)}, nullRow}, rows)
		})
	}
}

// TestBucketTransform checks bucket values (every want matches iceberg-go v0.7.0) and the spec's
// rules that hold across types.
func TestBucketTransform(t *testing.T) {
	cases := []struct {
		name    string
		typ     string
		value   any
		buckets int
		want    int32
	}{
		{"binary hashes the spec test vector", "binary", []byte{0, 1, 2, 3}, 16, 9},
		{"fixed hashes the same bytes as binary", "fixed[4]", []byte{0, 1, 2, 3}, 16, 9},
		{"fixed[16] value of the mysql fixture", "fixed[16]",
			[]byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00}, 4, 2},
		{"variable-length binary", "binary", []byte{0x00, 0xff, 0x10, 0xfe}, 7, 4},
		{"empty binary", "binary", []byte{}, 16, 0},
		{"text bytes", "binary", []byte("olake"), 100, 92},
		{"largest bucket count", "fixed[16]", bytes.Repeat([]byte{0xff}, 16), math.MaxInt32, 1696150638},
		{"bucket takes the hash modulo the bucket count", "int", int32(34), 16, 3},
		{"bucket timestamptz hashes as spec", "timestamptz", time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC), math.MaxInt32, 99539207},
		{"bucket binary hashes as spec", "binary", []byte{0, 1, 2, 3}, math.MaxInt32, 1958800441},
		{"bucket decimal hashes the unscaled bytes as spec", "decimal(9, 2)", "14.20", math.MaxInt32, 1646729059},
		{"one bucket", "string", "anything", 1, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rows := mustTransform(t, fmt.Sprintf("bucket[%d]", c.buckets), iceType(t, c.typ), c.value)
			assert.Equal(t, []transformed{{c.want, fmt.Sprint(c.want)}}, rows)
		})
	}

	sameBucket := func(t *testing.T, a, b []transformed) {
		t.Helper()
		require.Equal(t, len(a), len(b))
		assert.Equal(t, a, b)
	}
	t.Run("an int hashes as the long it widens to", func(t *testing.T) {
		ints := []any{int32(0), int32(1), int32(-1), int32(34), int32(math.MinInt32), int32(math.MaxInt32)}
		longs := []any{int64(0), int64(1), int64(-1), int64(34), int64(math.MinInt32), int64(math.MaxInt32)}
		sameBucket(t, mustTransform(t, "bucket[1000]", iceType(t, "int"), ints...),
			mustTransform(t, "bucket[1000]", iceType(t, "long"), longs...))
	})
	t.Run("a decimal hashes its unscaled value, not its scale", func(t *testing.T) {
		sameBucket(t, mustTransform(t, "bucket[1000]", iceType(t, "decimal(9, 2)"), "14.20", "-0.01", "0.00"),
			mustTransform(t, "bucket[1000]", iceType(t, "decimal(38, 0)"), "1420", "-1", "0"))
	})
	t.Run("a nanosecond timestamp hashes as its floor microsecond", func(t *testing.T) {
		nanos := []any{arrow.Timestamp(-1), arrow.Timestamp(-1000), arrow.Timestamp(-1001), arrow.Timestamp(999), arrow.Timestamp(math.MinInt64)}
		micros := []any{arrow.Timestamp(-1), arrow.Timestamp(-1), arrow.Timestamp(-2), arrow.Timestamp(0), arrow.Timestamp(floorDiv(math.MinInt64, 1000))}
		sameBucket(t, mustTransform(t, "bucket[1000]", iceType(t, "timestamptz_ns"), nanos...),
			mustTransform(t, "bucket[1000]", iceType(t, "timestamptz"), micros...))
		sameBucket(t, mustTransform(t, "bucket[1000]", iceType(t, "timestamp_ns"), nanos...),
			mustTransform(t, "bucket[1000]", iceType(t, "timestamp"), micros...))
	})
	t.Run("a date hashes as the long of its day", func(t *testing.T) {
		sameBucket(t, mustTransform(t, "bucket[1000]", iceType(t, "date"), arrow.Date32(-1), arrow.Date32(17486)),
			mustTransform(t, "bucket[1000]", iceType(t, "long"), int64(-1), int64(17486)))
	})
	t.Run("null stays null", func(t *testing.T) {
		for _, src := range partitionSourceTypes {
			if checkSource(transformBucket, iceType(t, src.name)) != nil {
				continue
			}
			assert.Equal(t, []transformed{nullRow, nullRow}, mustTransform(t, "bucket[8]", iceType(t, src.name), nil, nil), src.name)
		}
	})
	t.Run("a type with no hash", func(t *testing.T) {
		for _, typ := range []string{"boolean", "float", "double"} {
			_, err := runTransform(t, "bucket[8]", iceType(t, typ), nil)
			assert.Error(t, err, typ)
		}
	})
}

// TestMinBigEndian checks the bytes a decimal bucket hashes against java's BigInteger.toByteArray.
func TestMinBigEndian(t *testing.T) {
	cases := []struct {
		v    string
		want []byte
	}{
		{"0", []byte{0x00}},
		{"1", []byte{0x01}},
		{"127", []byte{0x7f}},
		{"128", []byte{0x00, 0x80}},
		{"255", []byte{0x00, 0xff}},
		{"256", []byte{0x01, 0x00}},
		{"1420", []byte{0x05, 0x8c}},
		{"-1", []byte{0xff}},
		{"-128", []byte{0x80}},
		{"-129", []byte{0xff, 0x7f}},
		{"-256", []byte{0xff, 0x00}},
		{"-32768", []byte{0x80, 0x00}},
		{"-32769", []byte{0xff, 0x7f, 0xff}},
		{"18446744073709551615", []byte{0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"-18446744073709551616", []byte{0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}},
	}
	for _, c := range cases {
		n, err := decimal128.FromString(c.v, 38, 0)
		require.NoError(t, err)
		assert.Equal(t, c.want, minBigEndian(n), c.v)
	}
	// Against math/big for values across the whole decimal128 range.
	rng := rand.New(rand.NewPCG(7, 7)) // #nosec G404 -- a seeded generator: the test repeats exactly
	for range 2000 {
		n := decimal128.New(int64(rng.Uint64()), rng.Uint64()) // #nosec G115 -- random bits
		assert.Equal(t, javaToByteArray(n.BigInt()), minBigEndian(n), n.BigInt().String())
	}
}

// javaToByteArray is BigInteger.toByteArray: the fewest two's complement big endian bytes.
func javaToByteArray(v *big.Int) []byte {
	n := v.BitLen()/8 + 1
	if v.Sign() < 0 {
		// Two's complement of a negative value in n bytes: 2^(8n) + v, trimmed while the sign holds.
		n = new(big.Int).Not(v).BitLen()/8 + 1
		mod := new(big.Int).Lsh(big.NewInt(1), uint(8*n)) // #nosec G115 -- n is at most 17
		b := new(big.Int).Add(mod, v).Bytes()
		return append(bytes.Repeat([]byte{0xff}, n-len(b)), b...)
	}
	b := v.Bytes()
	return append(make([]byte, n-len(b)), b...)
}

func TestTruncateTransform(t *testing.T) {
	cases := []struct {
		name      string
		typ       string
		transform string
		value     any
		want      transformed
	}{
		{"int", "int", "truncate[10]", int32(1), transformed{int32(0), "0"}},
		{"int floors a negative value", "int", "truncate[10]", int32(-1), transformed{int32(-10), "-10"}},
		{"int at a multiple", "int", "truncate[10]", int32(-10), transformed{int32(-10), "-10"}},
		{"int zero", "int", "truncate[10]", int32(0), transformed{int32(0), "0"}},
		{"int -15", "int", "truncate[10]", int32(-15), transformed{int32(-20), "-20"}},
		{"int largest", "int", "truncate[10]", int32(math.MaxInt32), transformed{int32(2147483640), "2147483640"}},
		{"int width one", "int", "truncate[1]", int32(-7), transformed{int32(-7), "-7"}},
		{"long", "long", "truncate[10]", int64(15), transformed{int64(10), "10"}},
		{"long floors a negative value", "long", "truncate[10]", int64(-1), transformed{int64(-10), "-10"}},
		{"long largest", "long", "truncate[10]", int64(math.MaxInt64), transformed{int64(9223372036854775800), "9223372036854775800"}},
		{"decimal floors the unscaled value", "decimal(9, 2)", "truncate[50]", "10.65", transformed{decimalText("10.50"), "10.50"}},
		{"decimal floors a negative value", "decimal(9, 2)", "truncate[50]", "-0.05", transformed{decimalText("-0.50"), "-0.50"}},
		{"decimal zero", "decimal(9, 2)", "truncate[50]", "0", transformed{decimalText("0.00"), "0.00"}},
		{"decimal at a multiple", "decimal(9, 2)", "truncate[10]", "-12.30", transformed{decimalText("-12.30"), "-12.30"}},
		{"decimal negative", "decimal(9, 2)", "truncate[10]", "-12.34", transformed{decimalText("-12.40"), "-12.40"}},
		{"decimal grows a digit", "decimal(3, 0)", "truncate[10]", "-999", transformed{decimalText("-1000"), "-1000"}},
		{"decimal widest", "decimal(38, 10)", "truncate[3]", "9999999999999999999999999999.9999999999",
			transformed{decimalText("9999999999999999999999999999.9999999999"), "9999999999999999999999999999.9999999999"}},
		{"string keeps the first code points", "string", "truncate[3]", "iceberg", transformed{"ice", "ice"}},
		{"string shorter than the width", "string", "truncate[3]", "ic", transformed{"ic", "ic"}},
		{"empty string", "string", "truncate[3]", "", transformed{"", ""}},
		{"two-byte code points", "string", "truncate[2]", "héllo", transformed{"hé", "hé"}},
		{"three-byte code points", "string", "truncate[3]", "日本語テキスト", transformed{"日本語", "日本語"}},
		{"four-byte code points", "string", "truncate[2]", "😀😃😄😁", transformed{"😀😃", "😀😃"}},
		{"combining marks are code points of their own", "string", "truncate[2]", "é́x", transformed{"é", "é"}},
		{"invalid utf-8 counts a byte as a code point", "string", "truncate[3]", "\xff\xfeabc", transformed{"\xff\xfea", "\xff\xfea"}},
		{"binary longer than the width keeps its first bytes", "binary", "truncate[3]", []byte{0, 1, 2, 3, 4}, transformed{[]byte{0, 1, 2}, "AAEC"}},
		{"binary shorter than the width stays whole", "binary", "truncate[4]", []byte{0xde, 0xad}, transformed{[]byte{0xde, 0xad}, "3q0="}},
		{"binary as long as the width stays whole", "binary", "truncate[4]", []byte{0x00, 0xff, 0x10, 0xfe}, transformed{[]byte{0x00, 0xff, 0x10, 0xfe}, "AP8Q/g=="}},
		{"bytes that are not utf-8 are cut by byte, not by rune", "binary", "truncate[2]", []byte{0xff, 0xfe, 0xfd}, transformed{[]byte{0xff, 0xfe}, "//4="}},
		{"multi-byte text in binary is cut by byte", "binary", "truncate[2]", []byte("日本"), transformed{[]byte{0xe6, 0x97}, "5pc="}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rows := mustTransform(t, c.transform, iceType(t, c.typ), c.value, nil)
			assert.Equal(t, []transformed{c.want, nullRow}, rows)
		})
	}
	t.Run("a truncated decimal keeps its scale", func(t *testing.T) {
		mem := checkedMem(t)
		col := buildColumn(t, mem, iceType(t, "decimal(3, 1)"), "-99.9")
		defer col.Release()
		out, err := truncateTransform(mem, col, 10)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, &arrow.Decimal128Type{Precision: 38, Scale: 1}, out.DataType())
		assert.Equal(t, "-100.0", humanValue(&partitionField{kind: transformTruncate}, out, 0))
	})
	t.Run("a type with no truncate", func(t *testing.T) {
		for _, typ := range []string{"boolean", "float", "double", "fixed[4]", "date", "timestamptz", "uuid"} {
			_, err := runTransform(t, "truncate[2]", iceType(t, typ), nil)
			assert.Error(t, err, typ)
		}
	})
}

// TestTruncateDecimalMatchesBigInt checks decimal truncate against the spec's formula in math/big
// over random unscaled values of every size.
func TestTruncateDecimalMatchesBigInt(t *testing.T) {
	mem := checkedMem(t)
	rng := rand.New(rand.NewPCG(11, 3)) // #nosec G404 -- a seeded generator: the test repeats exactly
	dt := &arrow.Decimal128Type{Precision: 38, Scale: 4}
	b := array.NewDecimal128Builder(mem, dt)
	defer b.Release()
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(37), nil) // leaves room for the result's extra digit
	var vals []*big.Int
	for range 3000 {
		v := new(big.Int).Lsh(new(big.Int).SetUint64(rng.Uint64()), 64)
		v.Or(v, new(big.Int).SetUint64(rng.Uint64())).Mod(v, limit)
		v.Rsh(v, uint(rng.IntN(120))) // #nosec G115 -- a shift below 120
		if rng.IntN(2) == 0 {
			v.Neg(v)
		}
		vals = append(vals, v)
		b.Append(decimal128.FromBigInt(v))
	}
	col := b.NewArray()
	defer col.Release()
	for _, w := range []int{1, 2, 3, 7, 10, 50, 1000, 999983, math.MaxInt32} {
		out, err := truncateTransform(mem, col, w)
		require.NoError(t, err)
		got := out.(*array.Decimal128)
		width := big.NewInt(int64(w))
		for i, v := range vals {
			// v - (((v % W) + W) % W), with Java's remainder (sign of the dividend)
			rem := new(big.Int).Rem(v, width)
			rem.Add(rem, width).Rem(rem, width)
			want := new(big.Int).Sub(v, rem)
			require.Equal(t, want.String(), got.Value(i).BigInt().String(), "%s truncate[%d]", v, w)
		}
		out.Release()
	}
}

func TestTruncateString(t *testing.T) {
	for _, c := range []struct {
		in   string
		w    int
		want string
	}{
		{"", 1, ""}, {"a", 1, "a"}, {"ab", 1, "a"}, {"日本", 1, "日"}, {"日本", 5, "日本"},
		{"ab\xe6\x97", 3, "ab\xe6"}, {"\xe6\x97\xa5x", 1, "日"}, {"😀x", 1, "😀"},
	} {
		assert.Equal(t, c.want, truncateString(c.in, c.w), "%q[%d]", c.in, c.w)
	}
}

// timeCase is an instant with its expected year, month, day and hour ordinals and path texts.
type timeCase struct {
	at    time.Time
	ords  [4]int32  // year, month, day, hour
	paths [4]string // year, month, day, hour
}

var timeTransformNames = [4]string{"year", "month", "day", "hour"}

// timeCases are worked out with Python's datetime, independently of the code under test. Before
// 1970 every ordinal is a floor division, as Iceberg Java's DateTimeUtil computes it.
var timeCases = []timeCase{
	{time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC), [4]int32{47, 574, 17486, 419686},
		[4]string{"2017", "2017-11", "2017-11-16", "2017-11-16-22"}},
	{time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), [4]int32{0, 0, 0, 0},
		[4]string{"1970", "1970-01", "1970-01-01", "1970-01-01-00"}},
	{time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC), [4]int32{-1, -1, -1, -1},
		[4]string{"1969", "1969-12", "1969-12-31", "1969-12-31-23"}},
	{time.Date(1969, 12, 31, 12, 0, 0, 0, time.UTC), [4]int32{-1, -1, -1, -12},
		[4]string{"1969", "1969-12", "1969-12-31", "1969-12-31-12"}},
	{time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC), [4]int32{-1, -12, -365, -8760},
		[4]string{"1969", "1969-01", "1969-01-01", "1969-01-01-00"}},
	{time.Date(1968, 12, 31, 23, 59, 59, 999999000, time.UTC), [4]int32{-2, -13, -366, -8761},
		[4]string{"1968", "1968-12", "1968-12-31", "1968-12-31-23"}},
	{time.Date(1900, 3, 1, 5, 0, 0, 0, time.UTC), [4]int32{-70, -838, -25508, -612187},
		[4]string{"1900", "1900-03", "1900-03-01", "1900-03-01-05"}},
	{time.Date(2000, 2, 29, 23, 0, 0, 0, time.UTC), [4]int32{30, 361, 11016, 264407},
		[4]string{"2000", "2000-02", "2000-02-29", "2000-02-29-23"}},
	// The zero time.Time: the stored value is 0001-01-01, and so is its partition (not null).
	{time.Time{}, [4]int32{-1969, -23628, -719162, -17259888},
		[4]string{"1", "0001-01", "0001-01-01", "0001-01-01-00"}},
	{time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC), [4]int32{8029, 96359, 2932896, 70389527},
		[4]string{"9999", "9999-12", "9999-12-31", "9999-12-31-23"}},
	// The nanosecond range ends.
	{time.Unix(0, math.MinInt64).UTC(), [4]int32{-293, -3508, -106752, -2562048},
		[4]string{"1677", "1677-09", "1677-09-21", "1677-09-21-00"}},
	{time.Unix(0, math.MaxInt64).UTC(), [4]int32{292, 3507, 106751, 2562047},
		[4]string{"2262", "2262-04", "2262-04-11", "2262-04-11-23"}},
}

func TestTimeTransforms(t *testing.T) {
	for _, c := range timeCases {
		for k, name := range timeTransformNames {
			want := transformed{c.ords[k], c.paths[k]}
			for _, typ := range []string{"timestamptz", "timestamp", "timestamptz_ns", "timestamp_ns", "date"} {
				if typ == "date" && name == "hour" {
					continue
				}
				if strings.HasSuffix(typ, "_ns") {
					if _, err := arrow.TimestampFromTime(c.at, arrow.Nanosecond); err != nil {
						continue // outside the nanosecond range
					}
				}
				t.Run(fmt.Sprintf("%s/%s/%s", c.at.Format(time.RFC3339Nano), name, typ), func(t *testing.T) {
					rows := mustTransform(t, name, iceType(t, typ), c.at, nil, c.at)
					assert.Equal(t, []transformed{want, nullRow, want}, rows)
				})
			}
		}
	}
}

// TestTimeTransformsNanoseconds checks the floor at a nanosecond before 1970.
func TestTimeTransformsNanoseconds(t *testing.T) {
	for _, typ := range []string{"timestamptz_ns", "timestamp_ns"} {
		for k, name := range timeTransformNames {
			rows := mustTransform(t, name, iceType(t, typ), arrow.Timestamp(-1), arrow.Timestamp(0), arrow.Timestamp(1))
			assert.Equal(t, []any{int32(-1), int32(0), int32(0)}, []any{rows[0].value, rows[1].value, rows[2].value}, "%s %s", typ, timeTransformNames[k])
		}
	}
}

// TestTimeTransformsExtremes checks the ends of the int64 microsecond and the int32 day ranges: a
// year, month or day always fits Iceberg's int; an hour past it fails.
func TestTimeTransformsExtremes(t *testing.T) {
	for _, micros := range []int64{math.MinInt64, math.MaxInt64} {
		at := time.UnixMicro(micros).UTC()
		years := int32(at.Year() - 1970)                // #nosec G115 -- about ±292,000 years
		months := years*12 + int32(at.Month()) - 1      // #nosec G115 -- a month is 1 to 12
		days := int32(floorDiv(micros, 86_400_000_000)) // #nosec G115 -- about ±10^8 days
		for _, typ := range []string{"timestamptz", "timestamp"} {
			rows := mustTransform(t, "year", iceType(t, typ), arrow.Timestamp(micros))
			assert.Equal(t, years, rows[0].value)
			rows = mustTransform(t, "month", iceType(t, typ), arrow.Timestamp(micros))
			assert.Equal(t, months, rows[0].value)
			rows = mustTransform(t, "day", iceType(t, typ), arrow.Timestamp(micros))
			assert.Equal(t, days, rows[0].value)
			_, err := runTransform(t, "hour", iceType(t, typ), arrow.Timestamp(micros))
			assert.ErrorContains(t, err, "out of the int range")
		}
	}
	for _, days := range []int32{math.MinInt32, math.MaxInt32} {
		at := time.Unix(int64(days)*86400, 0).UTC()
		years := int32(at.Year() - 1970) // #nosec G115 -- about ±5.9 million years
		rows := mustTransform(t, "year", iceType(t, "date"), arrow.Date32(days))
		assert.Equal(t, years, rows[0].value)
		rows = mustTransform(t, "month", iceType(t, "date"), arrow.Date32(days))
		assert.Equal(t, years*12+int32(at.Month())-1, rows[0].value) // #nosec G115 -- a month is 1 to 12
		rows = mustTransform(t, "day", iceType(t, "date"), arrow.Date32(days))
		assert.Equal(t, days, rows[0].value)
	}
	_, err := runTransform(t, "hour", iceType(t, "date"), arrow.Date32(0))
	assert.Error(t, err)
	_, err = runTransform(t, "day", iceType(t, "long"), int64(0))
	assert.Error(t, err)
}

// TestCivilFromDaysMatchesTimePackage checks the calendar arithmetic against Go's time package:
// every day from year -800 to 10,000, then a stride over ±10^8 days.
func TestCivilFromDaysMatchesTimePackage(t *testing.T) {
	check := func(days int64) {
		y, m, _ := time.Unix(days*86400, 0).UTC().Date()
		year, month := civilFromDays(days)
		if year != int64(y) || month != int64(m) {
			t.Fatalf("day %d: got %d-%02d, want %d-%02d", days, year, month, y, m)
		}
	}
	for days := int64(-1_011_000); days <= 2_933_000; days++ {
		check(days)
	}
	for days := int64(-100_000_000); days <= 100_000_000; days += 997 {
		check(days)
	}
	check(math.MinInt32)
	check(math.MaxInt32)
}

func TestFloorDivMod(t *testing.T) {
	for _, c := range []struct{ a, b, div, mod int64 }{
		{0, 3, 0, 0}, {7, 3, 2, 1}, {-7, 3, -3, 2}, {-6, 3, -2, 0}, {-1, 86400, -1, 86399},
		{math.MinInt64, 1000, -9223372036854776, 192}, {math.MaxInt64, 1000, 9223372036854775, 807},
	} {
		assert.Equal(t, c.div, floorDiv(c.a, c.b), "%d / %d", c.a, c.b)
		assert.Equal(t, c.mod, floorMod(c.a, c.b), "%d mod %d", c.a, c.b)
	}
}

// TestIdentityValues checks the identity partition value and path text of every type.
func TestIdentityValues(t *testing.T) {
	at := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
	cases := []struct {
		typ   string
		value any
		want  transformed
	}{
		{"boolean", true, transformed{true, "true"}},
		{"boolean", false, transformed{false, "false"}},
		{"int", int32(7), transformed{int32(7), "7"}},
		{"int", int32(-7), transformed{int32(-7), "-7"}},
		{"long", int64(42), transformed{int64(42), "42"}},
		{"float", float32(1.5), transformed{float32(1.5), "1.5"}},
		{"float", float32(0.1), transformed{float32(0.1), "0.1"}},
		{"double", 2.5, transformed{2.5, "2.5"}},
		{"double", 1e21, transformed{1e21, "1e+21"}},
		{"double", math.Inf(-1), transformed{math.Inf(-1), "-Inf"}},
		{"string", "abc", transformed{"abc", "abc"}},
		{"string", "", transformed{"", ""}},
		{"string", "null", transformed{"null", "null"}},
		{"binary", []byte{0, 1, 2, 3}, transformed{[]byte{0, 1, 2, 3}, "AAECAw=="}},
		{"fixed[4]", []byte{0, 1, 2, 3}, transformed{[]byte{0, 1, 2, 3}, "AAECAw=="}},
		{"decimal(10, 2)", "7", transformed{decimalText("7.00"), "7.00"}},
		{"decimal(11, 3)", "-1.5", transformed{decimalText("-1.500"), "-1.500"}},
		{"date", at, transformed{int32(17486), "2017-11-16"}},
		{"date", time.Time{}, transformed{int32(-719162), "0001-01-01"}},
		{"time", 22*time.Hour + 31*time.Minute + 8*time.Second, transformed{int64(81068000000), "22:31:08"}},
		{"time", 22*time.Hour + 31*time.Minute + 8*time.Second + 123*time.Microsecond, transformed{int64(81068000123), "22:31:08.000123"}},
		{"timestamptz", at, transformed{at.UnixMicro(), "2017-11-16T22:31:08+00:00"}},
		{"timestamptz", at.In(time.FixedZone("", -8*3600)), transformed{at.UnixMicro(), "2017-11-16T22:31:08+00:00"}},
		{"timestamp", at, transformed{at.UnixMicro(), "2017-11-16T22:31:08"}},
		{"timestamptz_ns", at.Add(1), transformed{at.UnixNano() + 1, "2017-11-16T22:31:08+00:00"}},
		{"timestamp_ns", at.Add(1), transformed{at.UnixNano() + 1, "2017-11-16T22:31:08"}},
		// A zero time.Time is stored as 0001-01-01 and partitions as that value, not as null.
		{"timestamptz", time.Time{}, transformed{int64(-62135596800000000), "0001-01-01T00:00:00+00:00"}},
		{"timestamptz", time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC), transformed{int64(-1), "1969-12-31T23:59:59+00:00"}},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s/%v", c.typ, c.value), func(t *testing.T) {
			rows := mustTransform(t, "identity", iceType(t, c.typ), c.value, nil)
			assert.Equal(t, []transformed{c.want, nullRow}, rows)
		})
	}
	t.Run("NaN", func(t *testing.T) {
		rows := mustTransform(t, "identity", iceType(t, "double"), math.NaN())
		assert.True(t, math.IsNaN(rows[0].value.(float64)))
		assert.Equal(t, "NaN", rows[0].human)
	})
}

func TestPathSegment(t *testing.T) {
	cases := []struct {
		value, column string
		kind          transformKind
		want          string
	}{
		{"v", "c", transformIdentity, "c=v"},
		{"3", "c", transformBucket, "c_bucket=3"},
		{"ab", "c", transformTruncate, "c_trunc=ab"},
		{"2017", "c", transformYear, "c_year=2017"},
		{"2017-11", "c", transformMonth, "c_month=2017-11"},
		{"2017-11-16", "c", transformDay, "c_day=2017-11-16"},
		{"2017-11-16-22", "c", transformHour, "c_hour=2017-11-16-22"},
		{nullPath, "c", transformVoid, "c_void=null"},
		{"a b&c=d/e", "my col/x", transformIdentity, "my+col%2Fx=a+b%26c%3Dd%2Fe"},
		{"2017-11-16T22:31:08+00:00", "ts", transformIdentity, "ts=2017-11-16T22%3A31%3A08%2B00%3A00"},
		{"AP8Q/g==", "b", transformTruncate, "b_trunc=AP8Q%2Fg%3D%3D"},
		{"日本語", "s", transformTruncate, "s_trunc=%E6%97%A5%E6%9C%AC%E8%AA%9E"},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, pathSegment(c.value, c.column, c.kind))
	}
}

// splitSchema is a table for the Split tests.
func splitSchema(t testing.TB) *arrow.Schema {
	t.Helper()
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "id", Type: "long", Required: true},
		{Id: 2, Name: "p", Type: "string"},
		{Id: 3, Name: "ts", Type: "timestamptz"},
		{Id: 4, Name: "amount", Type: "decimal(10, 2)"},
		{Id: 5, Name: "payload", Type: "binary"},
		{Id: 6, Name: "n", Type: "int"},
		{Id: 7, Name: "f", Type: "float"},
	}})
	require.NoError(t, err)
	return s
}

func buildRecord(t testing.TB, mem memory.Allocator, s *arrow.Schema, cols ...[]any) arrow.RecordBatch {
	t.Helper()
	require.Len(t, cols, s.NumFields())
	arrs := make([]arrow.Array, len(cols))
	defer releaseArrays(arrs)
	for i, vals := range cols {
		arrs[i] = buildColumn(t, mem, s.Field(i).Type, vals...)
	}
	return array.NewRecordBatch(s, arrs, int64(arrs[0].Len()))
}

func mustPartitioner(t testing.TB, s *arrow.Schema, spec ...*proto.PartitionSpecField) *partitioner {
	t.Helper()
	p, err := newPartitioner(spec, s)
	require.NoError(t, err)
	return p
}

func specField(sourceID int32, transform string) *proto.PartitionSpecField {
	return &proto.PartitionSpecField{SourceId: sourceID, Transform: transform, Name: fmt.Sprintf("f%d_%s", sourceID, transform)}
}

// requireSliceRows checks that every row of every slice is its record row, value for value, and
// that the slices cover each record row once.
func requireSliceRows(t *testing.T, rec arrow.RecordBatch, parts []filewriter.Slice) {
	t.Helper()
	covered := make([]bool, rec.NumRows())
	for _, s := range parts {
		require.Same(t, rec.Schema(), s.Record.Schema())
		require.Equal(t, rec.NumCols(), s.Record.NumCols())
		if s.Rows != nil {
			require.Len(t, s.Rows, int(s.Record.NumRows()))
			require.True(t, slices.IsSorted(s.Rows), "rows keep source order")
		}
		for j := range int(s.Record.NumRows()) {
			i := sliceRow(s, j)
			require.False(t, covered[i], "row %d in two slices", i)
			covered[i] = true
			for c := range int(rec.NumCols()) {
				want := array.NewSlice(rec.Column(c), int64(i), int64(i+1))
				got := array.NewSlice(s.Record.Column(c), int64(j), int64(j+1))
				ok := sameCell(want, got)
				want.Release()
				got.Release()
				require.True(t, ok, "column %s: slice row %d is not record row %d", rec.ColumnName(c), j, i)
			}
		}
	}
	for i, ok := range covered {
		require.True(t, ok, "row %d in no slice", i)
	}
}

// sameCell compares two one-row arrays; floats compare by their bits, so NaN equals itself and
// -0 differs from 0.
func sameCell(a, b arrow.Array) bool {
	if a.IsNull(0) || b.IsNull(0) {
		return a.IsNull(0) == b.IsNull(0) && arrow.TypeEqual(a.DataType(), b.DataType())
	}
	switch a := a.(type) {
	case *array.Float32:
		f, ok := b.(*array.Float32)
		return ok && math.Float32bits(a.Value(0)) == math.Float32bits(f.Value(0))
	case *array.Float64:
		f, ok := b.(*array.Float64)
		return ok && math.Float64bits(a.Value(0)) == math.Float64bits(f.Value(0))
	}
	return array.Equal(a, b)
}

func splitCtx(mem memory.Allocator) context.Context {
	return compute.WithAllocator(context.Background(), mem)
}

// fiveRows is a record of five rows whose p column is a b a c b.
func fiveRows(t *testing.T, mem memory.Allocator, s *arrow.Schema) arrow.RecordBatch {
	at := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
	return buildRecord(t, mem, s,
		[]any{int64(1), int64(2), int64(3), int64(4), int64(5)},
		[]any{"a", "b", "a", "c", "b"},
		[]any{at, nil, at.Add(-48 * time.Hour), at, time.Time{}},
		[]any{"1.10", "-2.20", nil, "3.30", "0"},
		[]any{[]byte{1}, nil, []byte{}, []byte{2, 3}, []byte{4}},
		[]any{int32(1), int32(2), int32(3), nil, int32(5)},
		[]any{float32(1.5), nil, float32(-0.5), float32(0), float32(2)},
	)
}

func TestSplitUnpartitioned(t *testing.T) {
	mem := checkedMem(t)
	s := splitSchema(t)
	rec := fiveRows(t, mem, s)
	p := mustPartitioner(t, s)
	parts, err := p.Split(splitCtx(mem), rec)
	require.NoError(t, err)
	require.Len(t, parts, 1)
	assert.Same(t, rec, parts[0].Record, "no copy")
	assert.Nil(t, parts[0].Rows)
	assert.Zero(t, parts[0].Partition.Key)
	assert.Empty(t, parts[0].Partition.Values)
	assert.Empty(t, parts[0].Partition.Path)
	rec.Release() // the slice holds its own reference
	assert.Equal(t, int64(5), parts[0].Record.NumRows())
	filewriter.ReleaseSlices(parts)
}

func TestSplitOnePartition(t *testing.T) {
	mem := checkedMem(t)
	s := splitSchema(t)
	rec := fiveRows(t, mem, s)
	defer rec.Release()
	// Every row has a ts in 2017, and the void field adds nothing to tell them apart.
	p := mustPartitioner(t, s, specField(3, "year"), specField(5, "void"))
	parts, err := p.Split(splitCtx(mem), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)
	require.Len(t, parts, 3, "the null and zero-time rows are in partitions of their own")
	assert.Equal(t, [][]int32{{0, 2, 3}, {1}, {4}}, [][]int32{parts[0].Rows, parts[1].Rows, parts[2].Rows})
	assert.Equal(t, []string{"ts_year=2017/payload_void=null", "ts_year=null/payload_void=null",
		"ts_year=1/payload_void=null"}, []string{parts[0].Partition.Path, parts[1].Partition.Path, parts[2].Partition.Path})

	only := buildRecord(t, mem, s,
		[]any{int64(1), int64(2)}, []any{"a", "b"},
		[]any{time.Date(2017, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2017, 12, 31, 23, 59, 59, 0, time.UTC)},
		[]any{nil, nil}, []any{nil, nil}, []any{nil, nil}, []any{nil, nil})
	defer only.Release()
	one, err := p.Split(splitCtx(mem), only)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(one)
	require.Len(t, one, 1)
	assert.Same(t, only, one[0].Record, "no copy")
	assert.Nil(t, one[0].Rows)
	assert.Equal(t, []any{int32(47), nil}, one[0].Partition.Values)
	assert.Equal(t, "ts_year=2017/payload_void=null", one[0].Partition.Path)
	assert.NotEmpty(t, one[0].Partition.Key)
}

// TestSplitOrderAndContents checks first-seen order, the rows of each slice, and their values.
func TestSplitOrderAndContents(t *testing.T) {
	mem := checkedMem(t)
	s := splitSchema(t)
	rec := fiveRows(t, mem, s)
	p := mustPartitioner(t, s, specField(2, "identity"))
	parts, err := p.Split(splitCtx(mem), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)

	require.Len(t, parts, 3)
	var got [][]int32
	var paths []string
	var values [][]any
	for _, s := range parts {
		got = append(got, s.Rows)
		paths = append(paths, s.Partition.Path)
		values = append(values, s.Partition.Values)
	}
	assert.Equal(t, [][]int32{{0, 2}, {1, 4}, {3}}, got)
	assert.Equal(t, []string{"p=a", "p=b", "p=c"}, paths)
	assert.Equal(t, [][]any{{"a"}, {"b"}, {"c"}}, values)
	requireSliceRows(t, rec, parts)

	// The slices are copies: they outlive the record.
	rec.Release()
	kept := parts[0].Record.Column(1).(*array.String)
	assert.Equal(t, []string{"a", "a"}, []string{kept.Value(0), kept.Value(1)})
}

// TestSplitRunBeforeSecondPartition checks the rows of the first partition when a second one
// appears only after a run: the first partition's rows so far are listed then.
func TestSplitRunBeforeSecondPartition(t *testing.T) {
	mem := checkedMem(t)
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "id", Type: "int"}, {Id: 2, Name: "p", Type: "string"},
	}})
	require.NoError(t, err)
	rec := buildRecord(t, mem, s,
		[]any{int32(0), int32(1), int32(2), int32(3), int32(4), int32(5), int32(6)},
		[]any{"a", "a", "a", "b", "a", "c", "c"})
	defer rec.Release()
	parts, err := mustPartitioner(t, s, specField(2, "identity")).Split(splitCtx(mem), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)
	require.Len(t, parts, 3)
	assert.Equal(t, [][]int32{{0, 1, 2, 4}, {3}, {5, 6}}, [][]int32{parts[0].Rows, parts[1].Rows, parts[2].Rows})
	requireSliceRows(t, rec, parts)
}

// TestSplitManyFields checks a spec of several transforms, including a void field whose column is
// gone, against partitions worked out by hand.
func TestSplitManyFields(t *testing.T) {
	mem := checkedMem(t)
	s := splitSchema(t)
	rec := fiveRows(t, mem, s)
	defer rec.Release()
	p := mustPartitioner(t, s,
		specField(2, "identity"),
		specField(3, "day"),
		specField(1, "bucket[2]"),
		specField(4, "truncate[100]"),
		&proto.PartitionSpecField{SourceId: 99, SourceColumn: "dropped", Transform: "void", Name: "dropped_void"},
	)
	parts, err := p.Split(splitCtx(mem), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)
	requireSliceRows(t, rec, parts)

	// bucket[2] of ids 1..5 by the spec's long hash.
	bucketOf := func(id int64) int32 { return int32(int64(hashLong(id)&math.MaxInt32) % 2) } // #nosec G115 -- 0 or 1
	require.Len(t, parts, 5)
	want := []struct {
		values []any
		path   string
	}{
		{[]any{"a", int32(17486), bucketOf(1), decimalText("1.00"), nil}, fmt.Sprintf("p=a/ts_day=2017-11-16/id_bucket=%d/amount_trunc=1.00/dropped_void=null", bucketOf(1))},
		{[]any{"b", nil, bucketOf(2), decimalText("-3.00"), nil}, fmt.Sprintf("p=b/ts_day=null/id_bucket=%d/amount_trunc=-3.00/dropped_void=null", bucketOf(2))},
		{[]any{"a", int32(17484), bucketOf(3), nil, nil}, fmt.Sprintf("p=a/ts_day=2017-11-14/id_bucket=%d/amount_trunc=null/dropped_void=null", bucketOf(3))},
		{[]any{"c", int32(17486), bucketOf(4), decimalText("3.00"), nil}, fmt.Sprintf("p=c/ts_day=2017-11-16/id_bucket=%d/amount_trunc=3.00/dropped_void=null", bucketOf(4))},
		{[]any{"b", int32(-719162), bucketOf(5), decimalText("0.00"), nil}, fmt.Sprintf("p=b/ts_day=0001-01-01/id_bucket=%d/amount_trunc=0.00/dropped_void=null", bucketOf(5))},
	}
	for i, w := range want {
		assert.Equal(t, w.values, parts[i].Partition.Values, "partition %d", i)
		assert.Equal(t, w.path, parts[i].Partition.Path, "partition %d", i)
		assert.Equal(t, []int32{int32(i)}, parts[i].Rows) // #nosec G115 -- below 5
	}
}

// TestSplitKeys checks that a partition key names exactly one tuple of values: values whose texts
// or paths look alike still get keys of their own, and equal values share one key.
func TestSplitKeys(t *testing.T) {
	keysOf := func(t *testing.T, s *arrow.Schema, spec []*proto.PartitionSpecField, cols ...[]any) ([]string, []string) {
		t.Helper()
		mem := checkedMem(t)
		rec := buildRecord(t, mem, s, cols...)
		defer rec.Release()
		parts, err := mustPartitioner(t, s, spec...).Split(splitCtx(mem), rec)
		require.NoError(t, err)
		defer filewriter.ReleaseSlices(parts)
		requireSliceRows(t, rec, parts)
		var keys, paths []string
		for _, p := range parts {
			keys = append(keys, p.Partition.Key)
			paths = append(paths, p.Partition.Path)
		}
		return keys, paths
	}
	two := func(name, typ string) *arrow.Schema {
		s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
			{Id: 1, Name: "a", Type: typ}, {Id: 2, Name: "b", Type: typ},
		}})
		require.NoError(t, err, name)
		return s
	}

	t.Run("null and the string null", func(t *testing.T) {
		s := two("strings", "string")
		keys, paths := keysOf(t, s, []*proto.PartitionSpecField{specField(1, "identity")},
			[]any{nil, "null", nil}, []any{"x", "x", "x"})
		require.Len(t, keys, 2)
		assert.NotEqual(t, keys[0], keys[1])
		assert.Equal(t, []string{"a=null", "a=null"}, paths, "the paths match, as today's do")
	})
	t.Run("values shifted between fields", func(t *testing.T) {
		s := two("strings", "string")
		keys, _ := keysOf(t, s, []*proto.PartitionSpecField{specField(1, "identity"), specField(2, "identity")},
			[]any{"ab", "a", "v1:a", "", nil}, []any{"c", "bc", "", "v1:a", ""})
		require.Len(t, keys, 5)
		assert.Len(t, uniq(keys), 5)
	})
	t.Run("timestamps a microsecond apart share a path, not a key", func(t *testing.T) {
		s := two("timestamps", "timestamptz")
		at := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
		keys, paths := keysOf(t, s, []*proto.PartitionSpecField{specField(1, "identity")},
			[]any{at, at.Add(time.Microsecond), at}, []any{nil, nil, nil})
		require.Len(t, keys, 2)
		assert.Equal(t, paths[0], paths[1])
	})
	t.Run("signed zeros and NaN", func(t *testing.T) {
		s := two("doubles", "double")
		nan2 := math.Float64frombits(math.Float64bits(math.NaN()) ^ 1)
		keys, paths := keysOf(t, s, []*proto.PartitionSpecField{specField(1, "identity")},
			[]any{0.0, math.Copysign(0, -1), math.NaN(), nan2, 0.0}, []any{nil, nil, nil, nil, nil})
		// 0 and -0 are different values, as Java's Double.equals sees them; every NaN is one value.
		require.Len(t, keys, 3)
		assert.Equal(t, []string{"a=0", "a=-0", "a=NaN"}, paths)
	})
	t.Run("binary values", func(t *testing.T) {
		s := two("binary", "binary")
		keys, paths := keysOf(t, s, []*proto.PartitionSpecField{specField(1, "identity")},
			[]any{[]byte{}, nil, []byte{0}, []byte{0, 0}, []byte{}}, []any{nil, nil, nil, nil, nil})
		require.Len(t, keys, 4)
		assert.Equal(t, []string{"a=", "a=null", "a=AA%3D%3D", "a=AAA%3D"}, paths)
	})
}

func uniq(vals []string) []string {
	out := slices.Clone(vals)
	slices.Sort(out)
	return slices.Compact(out)
}

// TestSplitWidenedColumn checks a partitioner built before a column widened: the record's wider
// column partitions as before, and the key of a value doesn't change with its width.
func TestSplitWidenedColumn(t *testing.T) {
	ints, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "n", Type: "int"}, {Id: 2, Name: "f", Type: "float"}, {Id: 3, Name: "d", Type: "decimal(9, 2)"},
	}})
	require.NoError(t, err)
	wide, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "n", Type: "long"}, {Id: 2, Name: "f", Type: "double"}, {Id: 3, Name: "d", Type: "decimal(18, 2)"},
	}})
	require.NoError(t, err)
	p := mustPartitioner(t, ints, specField(1, "identity"), specField(2, "identity"), specField(3, "identity"))

	mem := checkedMem(t)
	narrowRec := buildRecord(t, mem, ints, []any{int32(5), int32(-1)}, []any{float32(1.5), float32(0.1)}, []any{"1.25", "-7"})
	defer narrowRec.Release()
	wideRec := buildRecord(t, mem, wide, []any{int64(5), int64(-1)}, []any{1.5, float64(float32(0.1))}, []any{"1.25", "-7"})
	defer wideRec.Release()

	before, err := p.Split(splitCtx(mem), narrowRec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(before)
	after, err := p.Split(splitCtx(mem), wideRec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(after)
	requireSliceRows(t, wideRec, after)

	require.Len(t, before, 2)
	require.Len(t, after, 2)
	for i := range before {
		assert.Equal(t, before[i].Partition.Key, after[i].Partition.Key)
	}
	assert.Equal(t, "n=5/f=1.5/d=1.25", before[0].Partition.Path)
	assert.Equal(t, before[0].Partition.Path, after[0].Partition.Path)
	// The values take the record's type: the commit sends what the table's column now is.
	assert.Equal(t, []any{int64(5), 1.5, decimalText("1.25")}, after[0].Partition.Values)
	assert.Equal(t, []any{int32(5), float32(1.5), decimalText("1.25")}, before[0].Partition.Values)
	// A float that isn't exact in binary is the double it widens to, not the decimal text.
	assert.Equal(t, "n=-1/f=0.1/d=-7.00", before[1].Partition.Path)
	assert.Equal(t, "n=-1/f=0.10000000149011612/d=-7.00", after[1].Partition.Path)
}

// TestSplitLargeRecord checks a large interleaved record against groups worked out directly.
func TestSplitLargeRecord(t *testing.T) {
	mem := checkedMem(t)
	s := splitSchema(t)
	rng := rand.New(rand.NewPCG(5, 8)) // #nosec G404 -- a seeded generator: the test repeats exactly
	const n = 20_000
	cols := make([][]any, s.NumFields())
	for c := range cols {
		cols[c] = make([]any, n)
	}
	var order []any
	groups := map[any][]int32{}
	for i := range n {
		var p any
		if v := rng.IntN(40); v > 0 {
			p = fmt.Sprintf("p%02d", v)
		}
		if rng.IntN(3) == 0 && i > 0 {
			p = cols[1][i-1] // runs of one partition, as a source sends them
		}
		if _, ok := groups[p]; !ok {
			order = append(order, p)
		}
		groups[p] = append(groups[p], int32(i)) // #nosec G115 -- below n
		cols[0][i] = int64(i)
		cols[1][i] = p
		cols[2][i] = time.UnixMicro(rng.Int64N(1 << 50)).UTC()
		cols[3][i] = fmt.Sprintf("%d.%02d", rng.IntN(1000), rng.IntN(100))
		if rng.IntN(4) > 0 {
			cols[4][i] = []byte(fmt.Sprint(i))
		}
		cols[5][i] = int32(rng.IntN(100)) // #nosec G115 -- below 100
		cols[6][i] = rng.Float32()
	}
	rec := buildRecord(t, mem, s, cols...)
	defer rec.Release()
	parts, err := mustPartitioner(t, s, specField(2, "identity")).Split(splitCtx(mem), rec)
	require.NoError(t, err)
	defer filewriter.ReleaseSlices(parts)

	require.Len(t, parts, len(order))
	for g, p := range order {
		want := []any{p}
		assert.Equal(t, want, parts[g].Partition.Values, "partition %d", g)
		assert.Equal(t, groups[p], parts[g].Rows, "partition %v", p)
	}
	requireSliceRows(t, rec, parts)
}

func TestSplitErrors(t *testing.T) {
	s := splitSchema(t)
	t.Run("empty record has no slice", func(t *testing.T) {
		mem := checkedMem(t)
		rec := buildRecord(t, mem, s, nil, nil, nil, nil, nil, nil, nil)
		defer rec.Release()
		for _, p := range []*partitioner{mustPartitioner(t, s), mustPartitioner(t, s, specField(2, "identity"))} {
			parts, err := p.Split(splitCtx(mem), rec)
			require.NoError(t, err)
			assert.Empty(t, parts)
		}
	})
	t.Run("source column not at its position", func(t *testing.T) {
		mem := checkedMem(t)
		other, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
			{Id: 1, Name: "id", Type: "long"}, {Id: 9, Name: "q", Type: "string"},
		}})
		require.NoError(t, err)
		rec := buildRecord(t, mem, other, []any{int64(1)}, []any{"x"})
		defer rec.Release()
		_, err = mustPartitioner(t, s, specField(1, "bucket[4]"), specField(2, "identity")).Split(splitCtx(mem), rec)
		assert.ErrorContains(t, err, `"p" is not at position 1`)
		_, err = mustPartitioner(t, s, specField(7, "identity")).Split(splitCtx(mem), rec)
		assert.ErrorContains(t, err, `"f" is not at position 6`)
	})
	t.Run("a transform fails on one row", func(t *testing.T) {
		mem := checkedMem(t)
		hs, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
			{Id: 1, Name: "p", Type: "string"}, {Id: 2, Name: "ts", Type: "timestamptz"},
		}})
		require.NoError(t, err)
		rec := buildRecord(t, mem, hs, []any{"a", "b"}, []any{arrow.Timestamp(0), arrow.Timestamp(math.MaxInt64)})
		defer rec.Release()
		_, err = mustPartitioner(t, hs, specField(1, "identity"), specField(2, "hour")).Split(splitCtx(mem), rec)
		assert.ErrorContains(t, err, `failed to partition column "ts"`)
	})
}

// TestSplitValuesOutliveRecord checks that partition values don't share the record's buffers.
func TestSplitValuesOutliveRecord(t *testing.T) {
	mem := checkedMem(t)
	s, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{
		{Id: 1, Name: "s", Type: "string"}, {Id: 2, Name: "b", Type: "binary"},
	}})
	require.NoError(t, err)
	rec := buildRecord(t, mem, s, []any{"abc", "abd"}, []any{[]byte{1, 2}, []byte{1, 2}})
	parts, err := mustPartitioner(t, s, specField(1, "identity"), specField(2, "identity")).Split(splitCtx(mem), rec)
	require.NoError(t, err)
	values := parts[0].Partition.Values
	values[1].([]byte)[0] = 9
	assert.Equal(t, []byte{1, 2}, rec.Column(1).(*array.Binary).Value(0), "the record is untouched")
	filewriter.ReleaseSlices(parts)
	rec.Release()
	assert.Equal(t, []any{"abc", []byte{9, 2}}, values)
}

func TestNewPartitioner(t *testing.T) {
	s := splitSchema(t)
	t.Run("resolves by field ID, named by the current column", func(t *testing.T) {
		p := mustPartitioner(t, s, &proto.PartitionSpecField{SourceId: 2, SourceColumn: "old_name", Transform: "Identity", Name: "old_name"},
			&proto.PartitionSpecField{SourceId: 3, Transform: " DAY ", Name: "ts_day"})
		assert.Equal(t, []partitionField{
			{columnIndex: 1, column: "p", kind: transformIdentity},
			{columnIndex: 2, column: "ts", kind: transformDay},
		}, p.fields)
	})
	t.Run("a void field may outlive its column", func(t *testing.T) {
		p := mustPartitioner(t, s,
			&proto.PartitionSpecField{SourceId: 99, SourceColumn: "gone", Transform: "void", Name: "gone_void"},
			&proto.PartitionSpecField{SourceId: 98, Transform: "void", Name: "other"},
			&proto.PartitionSpecField{SourceId: 4, Transform: "void", Name: "amount_void"})
		assert.Equal(t, []partitionField{
			{columnIndex: -1, column: "gone", kind: transformVoid},
			{columnIndex: -1, column: "other", kind: transformVoid},
			{columnIndex: 3, column: "amount", kind: transformVoid},
		}, p.fields)
	})
	t.Run("empty spec", func(t *testing.T) {
		assert.Empty(t, mustPartitioner(t, s).fields)
	})
	for _, c := range []struct {
		name string
		spec *proto.PartitionSpecField
		err  string
	}{
		{"unknown column", specField(99, "identity"), "source column ID 99"},
		{"bad transform", specField(2, "bucket[x]"), "invalid partition transform"},
		{"unknown transform", specField(2, "zorder"), "unknown partition transform"},
		{"missing argument", specField(2, "truncate"), "needs an argument"},
		{"year of a string", specField(2, "year"), "does not apply"},
		{"hour of a decimal", specField(4, "hour"), "does not apply"},
		{"truncate of a timestamp", specField(3, "truncate[4]"), "does not apply"},
		{"bucket of a float", specField(7, "bucket[4]"), "does not apply"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := newPartitioner([]*proto.PartitionSpecField{c.spec}, s)
			assert.ErrorContains(t, err, c.err)
		})
	}
	t.Run("identity of a uuid", func(t *testing.T) {
		us, err := publishedSchema(&proto.IcebergSchema{Fields: []*proto.IcebergField{{Id: 1, Name: "u", Type: "uuid"}}})
		require.NoError(t, err)
		_, err = newPartitioner([]*proto.PartitionSpecField{specField(1, "identity")}, us)
		assert.ErrorContains(t, err, "does not apply")
		_, err = newPartitioner([]*proto.PartitionSpecField{specField(1, "bucket[4]")}, us)
		assert.NoError(t, err)
	})
}

func TestToProtoPartitionValues(t *testing.T) {
	got, err := toProtoPartitionValues([]any{
		nil, int32(-1), int64(2), float32(1.5), 2.5, "s", true, []byte{1}, decimalText("-1.50"),
	})
	require.NoError(t, err)
	want := []*proto.ArrowPayload_FileMetadata_PartitionValue{
		{},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_IntValue{IntValue: -1}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_LongValue{LongValue: 2}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_FloatValue{FloatValue: 1.5}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_DoubleValue{DoubleValue: 2.5}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_StringValue{StringValue: "s"}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_BoolValue{BoolValue: true}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_BytesValue{BytesValue: []byte{1}}},
		{Value: &proto.ArrowPayload_FileMetadata_PartitionValue_DecimalValue{DecimalValue: "-1.50"}},
	}
	require.Len(t, got, len(want))
	for i := range want {
		assert.Equal(t, want[i].GetValue(), got[i].GetValue(), "value %d", i)
	}

	_, err = toProtoPartitionValues([]any{uint8(1)})
	assert.ErrorContains(t, err, "unsupported partition value type: uint8")

	// Every value partitionValue can return converts.
	mem := checkedMem(t)
	for _, src := range partitionSourceTypes {
		if src.name == "uuid" {
			continue // only bucket applies, and a bucket is an int
		}
		col := buildColumn(t, mem, iceType(t, src.name), src.sample, nil)
		_, err := toProtoPartitionValues([]any{partitionValue(col, 0), partitionValue(col, 1)})
		col.Release()
		assert.NoError(t, err, src.name)
	}
}
