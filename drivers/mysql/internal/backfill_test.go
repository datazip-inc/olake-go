package driver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSplitEvenlyForInt(t *testing.T) {
	tests := []struct {
		name        string
		input       *NumericChunkBounds
		expected    []types.Chunk
		expectError bool
	}{
		// evenly divides a positive integer range into fixed-width chunks
		{
			name: "even positive range",
			input: &NumericChunkBounds{
				MinBoundary: 0,
				MaxBoundary: 100,
				ChunkStep:   25,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "0"},
				{Min: "0", Max: "25"},
				{Min: "25", Max: "50"},
				{Min: "50", Max: "75"},
				{Min: "75", Max: "100"},
				{Min: "100", Max: nil},
			},
		},
		// supports ranges that cross from negative values to positive values
		{
			name: "negative range",
			input: &NumericChunkBounds{
				MinBoundary: -10,
				MaxBoundary: 10,
				ChunkStep:   10,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "-10"},
				{Min: "-10", Max: "0"},
				{Min: "0", Max: "10"},
				{Min: "10", Max: nil},
			},
		},
		// creates only open-ended edge chunks when step size is larger than the range
		{
			name: "step larger than range",
			input: &NumericChunkBounds{
				MinBoundary: 10,
				MaxBoundary: 20,
				ChunkStep:   50,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "10"},
				{Min: "10", Max: nil},
			},
		},
		// rejects a zero step to avoid a non-progressing chunk loop
		{
			name: "zero step",
			input: &NumericChunkBounds{
				MinBoundary: 1,
				MaxBoundary: 2,
				ChunkStep:   0,
			},
			expectError: true,
		},
		// detects int64 overflow while calculating the next chunk boundary
		{
			name: "overflow",
			input: &NumericChunkBounds{
				MinBoundary: math.MaxInt64 - 1,
				MaxBoundary: math.MaxInt64,
				ChunkStep:   2,
			},
			expectError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks, err := splitEvenlyForInt(tc.input)
			if tc.expectError {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("split evenly for int: %s", err)
			}
			assertChunksEqual(t, chunks, tc.expected)
		})
	}
}

func TestIsNumericAndEvenDistributed(t *testing.T) {
	tests := []struct {
		name           string
		minVal         any
		maxVal         any
		approxRowCount int64
		chunkSize      int64
		dataType       string
		expected       bool
	}{
		// accepts numeric primary keys when the estimated distribution is even enough
		{name: "supported bigint", minVal: 1, maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "BIGINT", expected: true},
		// skips numeric chunking for non-numeric column types
		{name: "unsupported type", minVal: 1, maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "varchar"},
		// skips numeric chunking when the minimum value cannot be parsed as int64
		{name: "invalid minimum", minVal: "not-a-number", maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking when the maximum value cannot be parsed as int64
		{name: "invalid maximum", minVal: 1, maxVal: "not-a-number", approxRowCount: 100, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking for sparse key ranges that would create uneven chunks
		{name: "sparse distribution", minVal: 1, maxVal: 10002, approxRowCount: 10, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking when row-count statistics are unavailable
		{name: "zero row estimate", minVal: 1, maxVal: 100, approxRowCount: 0, chunkSize: 10, dataType: "bigint"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bounds := isNumericAndEvenDistributed(tc.minVal, tc.maxVal, tc.approxRowCount, tc.chunkSize, tc.dataType, mysqlTypeToDataTypes())
			if (bounds != nil) != tc.expected {
				t.Fatalf("expected bounds=%t, got %v", tc.expected, bounds)
			}
		})
	}
}

func TestIsStringSupportedPK(t *testing.T) {
	tests := []struct {
		name          string
		minVal        any
		maxVal        any
		dataMaxLength sql.NullInt64
		dataType      string
		expected      bool
	}{
		// accepts varchar primary keys whose min and max values are encodable
		{name: "supported varchar", minVal: "aa", maxVal: "az", dataMaxLength: validNullInt64(3), dataType: "varchar", expected: true},
		// accepts fixed-length char primary keys when the encoded range is increasing
		{name: "supported char", minVal: "a", maxVal: "z", dataMaxLength: validNullInt64(1), dataType: "char", expected: true},
		// skips string chunking for unsupported string-like column types
		{name: "unsupported type", minVal: "aa", maxVal: "az", dataMaxLength: validNullInt64(2), dataType: "text"},
		// skips string chunking when MySQL does not provide a valid max length
		{name: "missing max length", minVal: "aa", maxVal: "az", dataType: "varchar"},
		// skips string chunking when boundaries contain characters outside the supported charset
		{name: "unsupported character", minVal: "aa", maxVal: "az\n", dataMaxLength: validNullInt64(3), dataType: "varchar"},
		// skips string chunking when the encoded min value is not lower than the max value
		{name: "non increasing range", minVal: "az", maxVal: "aa", dataMaxLength: validNullInt64(2), dataType: "varchar"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bounds := isStringSupportedPK(tc.minVal, tc.maxVal, tc.dataMaxLength, tc.dataType)
			if (bounds != nil) != tc.expected {
				t.Fatalf("expected bounds=%t, got %v", tc.expected, bounds)
			}
		})
	}
}

func TestCharsetEncodingRoundTrip(t *testing.T) {
	// supported charset values should encode to big.Int and decode back without loss
	values := []string{"", "0", "Az9", "a z", "~!@"}
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			encoded, err := encodeCharsetStringToBigInt(value)
			if err != nil {
				t.Fatalf("encode %q: %s", value, err)
			}
			if actual := decodeBigIntToCharsetString(encoded); actual != value {
				t.Fatalf("expected %q after round trip, got %q", value, actual)
			}
		})
	}

	// unsupported characters should return an encoding error
	if _, err := encodeCharsetStringToBigInt("\n"); err == nil {
		t.Fatal("expected unsupported character error")
	}
}

func TestPadRightWithZeroes(t *testing.T) {
	tests := []struct {
		value     string
		maxLength int
		expected  string
	}{
		// pads shorter values with zeroes until the requested max length
		{value: "ab", maxLength: 4, expected: "ab00"},
		// leaves values unchanged when they already match the requested max length
		{value: "abcd", maxLength: 4, expected: "abcd"},
		// leaves values unchanged when they are longer than the requested max length
		{value: "abcdef", maxLength: 4, expected: "abcdef"},
		// pads a single-character value to the requested max length
		{value: "a", maxLength: 2, expected: "a0"},
	}

	for _, tc := range tests {
		if actual := padRightWithZeroes(tc.value, tc.maxLength); actual != tc.expected {
			t.Fatalf("pad %q to %d: expected %q, got %q", tc.value, tc.maxLength, tc.expected, actual)
		}
	}
}

func TestCondenseStrings(t *testing.T) {
	tests := []struct {
		name       string
		candidates []string
		chunkCount int64
		expected   []string
	}{
		// returns all candidate boundaries when fewer boundaries are available than requested
		{name: "already small enough", candidates: []string{"a", "b"}, chunkCount: 3, expected: []string{"a", "b"}},
		// keeps the first boundary when only one output boundary is requested
		{name: "single boundary", candidates: []string{"a", "b", "c"}, chunkCount: 1, expected: []string{"a"}},
		// picks an evenly-spaced subset from a larger candidate boundary list
		{
			name:       "balanced subset",
			candidates: []string{"0", "1", "2", "3", "4", "5", "6"},
			chunkCount: 4,
			expected:   []string{"0", "2", "4", "6"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if actual := condenseStrings(tc.candidates, tc.chunkCount); !reflect.DeepEqual(actual, tc.expected) {
				t.Fatalf("expected %v, got %v", tc.expected, actual)
			}
		})
	}
}

// chunkTestDestination is registered by TestMySQLGetOrSplitChunks and TestMySQLBackfillMatchesSource, for a pool to count rows on.
const chunkTestDestination types.DestinationType = "mysql-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking never writes.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

// indexReads returns how many rows the server has fetched from a table through each index, "" for a table scan.
func indexReads(t *testing.T, m *MySQL, table string) map[string]int {
	t.Helper()
	rows, err := m.client.QueryContext(t.Context(), "SELECT COALESCE(INDEX_NAME, ''), COUNT_READ FROM performance_schema.table_io_waits_summary_by_index_usage "+
		"WHERE OBJECT_SCHEMA = DATABASE() AND OBJECT_NAME = ? AND COUNT_READ > 0", table)
	require.NoError(t, err)
	defer rows.Close()
	reads := map[string]int{}
	for rows.Next() {
		var index string
		var count int
		require.NoError(t, rows.Scan(&index, &count))
		reads[index] = count
	}
	require.NoError(t, rows.Err())
	return reads
}

func TestMySQLGetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })

	// 60 rows share one 16 KB page, so chunks of 5462 bytes hold 20 of them and the table makes three
	defaultBytes := constants.EffectiveParquetSize
	constants.EffectiveParquetSize = 5462
	t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
	orders := func(columns, values string) []string {
		return []string{
			`CREATE TABLE orders (` + columns + `)`,
			`INSERT INTO orders WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 60) SELECT ` + values + ` FROM seq`,
			`ANALYZE TABLE orders`,
		}
	}
	// splitAt lists the chunks between consecutive boundaries, the first and last of them open-ended
	splitAt := func(bounds ...string) []types.Chunk {
		var chunks []types.Chunk
		var lower any
		for _, bound := range bounds {
			chunks = append(chunks, types.Chunk{Min: lower, Max: bound})
			lower = bound
		}
		return append(chunks, types.Chunk{Min: lower, Max: nil})
	}
	// splitTextAt is splitAt for a key with text in it, whose boundaries are marked as holding that text as hex
	splitTextAt := func(bounds ...string) []types.Chunk {
		chunks := splitAt(bounds...)
		for i := range chunks {
			chunks[i].TextAsHex = true
		}
		return chunks
	}
	asHex := func(text string) string { return fmt.Sprintf("%X", text) }

	// the stream the mock server describes: codes "aa" to "az" in three chunks' worth of data
	codes := types.NewStream("orders", "shop", nil).WithPrimaryKey("code").Wrap(0)
	connectionLost := errors.New("read tcp: connection reset by peer")
	// the boundaries and the chunk size are computed inside, so those queries match by their heads
	alignQuery := regexp.QuoteMeta("SELECT DISTINCT actual_pk COLLATE utf8mb4_bin AS val")
	chunkEndQuery := regexp.QuoteMeta("SELECT CONCAT_WS(',', `code`) AS key_str")
	expectKey := func(mock sqlmock.Sqlmock) *sqlmock.ExpectedQuery {
		mock.ExpectQuery(regexp.QuoteMeta(jdbc.MySQLTableStatsQuery())).WithArgs("orders").
			WillReturnRows(sqlmock.NewRows([]string{"TABLE_ROWS", "avg_row_bytes", "DATA_LENGTH"}).AddRow(1000, []byte("100"), 3*constants.EffectiveParquetSize))
		mock.ExpectQuery(regexp.QuoteMeta(jdbc.MySQLIndexColumnsQuery())).WithArgs("shop", "orders").
			WillReturnRows(sqlmock.NewRows([]string{"INDEX_NAME", "COLUMN_NAME", "PREFIX", "COLLATION"}).AddRow("PRIMARY", "code", false, "A"))
		mock.ExpectQuery(regexp.QuoteMeta(jdbc.MinMaxQueryMySQL(codes, []string{"code"}))).
			WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow("aa", "az"))
		return mock.ExpectQuery(regexp.QuoteMeta(jdbc.MySQLColumnStatsQuery())).WithArgs("orders", "code")
	}
	// expectAligned answers the even split's boundaries with aligned, the rows mysql holds at or after them
	expectAligned := func(mock sqlmock.Sqlmock, aligned *sqlmock.Rows) {
		expectKey(mock).WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "COLLATION_NAME"}).AddRow("varchar", 2, "utf8mb4_bin"))
		mock.ExpectQuery(alignQuery).WillReturnRows(aligned).RowsWillBeClosed()
	}
	expectKeyWalk := func(mock sqlmock.Sqlmock) {
		mock.ExpectBegin()
		mock.ExpectQuery(chunkEndQuery).WithArgs("aa").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("am"))
		mock.ExpectQuery(chunkEndQuery).WithArgs("am").WillReturnRows(sqlmock.NewRows([]string{"key_str"}))
		mock.ExpectCommit()
	}

	testCases := []struct {
		name string
		// statements seed a table on the server, which the case splits and then reads chunk by chunk
		statements  []string
		chunkColumn string
		// grant is the only right of the user who splits the table, in place of root
		grant string
		// dropped drops the table once it has been discovered
		dropped  bool
		canceled bool
		// expect scripts a mock server instead, for a connection lost partway
		expect func(mock sqlmock.Sqlmock)
		// stateVersion is the version an older job is pinned at; zero means the latest
		stateVersion int
		filter       string
		want         []types.Chunk
		wantToSync   int64
		// wantRows is how many rows the filter keeps
		wantRows int64
		// wantIndex is the index that serves every query on the table, when the key has one
		wantIndex string
		// wantReadIndex is the index the chunk reads use when it is not wantIndex: a filter's own index
		wantReadIndex string
		wantErr       string
	}{
		{
			name:       "an evenly spread integer key splits into ranges of one chunk's rows",
			statements: orders("id int PRIMARY KEY", "n"),
			want:       splitAt("1", "21", "41"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "an integer key spread too thin walks the key one chunk's rows at a time",
			statements: orders("id bigint PRIMARY KEY", "n * n * n * 1000"),
			want:       splitAt("1000", "10648000", "79507000"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "ranges past the largest bigint fall back to walking the key",
			statements: orders("id bigint PRIMARY KEY", "9223372036854775807 - (60 - n) * 17"),
			want:       splitAt("9223372036854774804", "9223372036854775161", "9223372036854775518"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "a string key splits on the boundaries mysql aligns",
			statements: orders("id varchar(3) PRIMARY KEY", "CONCAT('c', LPAD(n, 2, '0'))"),
			want:       splitTextAt(asHex("c01"), asHex("c31"), asHex("c60")),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "a string key with a quote splits on boundaries that keep it",
			statements: orders("id varchar(7) COLLATE utf8mb4_bin PRIMARY KEY", "CONCAT('it''s ', LPAD(n, 2, '0'))"),
			want:       splitTextAt(asHex("it's 01"), asHex("it's 31"), asHex("it's 60")),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "a string key outside the split's character set walks the key",
			statements: orders("id varchar(12) CHARACTER SET latin1 PRIMARY KEY", "CONCAT('é', LPAD(n, 2, '0'))"),
			want:       splitTextAt(asHex("é01"), asHex("é22"), asHex("é43")),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			// key columns keep the PRIMARY index order, so (order_id, line) walks as it is stored, with no sort
			name:       "a composite primary key walks its key tuples column by column",
			statements: orders("order_id int, line int, PRIMARY KEY (order_id, line)", "n, n % 2"),
			want:       splitAt("1,1", "22,0", "43,1"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			// before the fix the columns sorted by name, (line, order_id), and every boundary sorted the table
			name:       "a composite primary key out of name order walks in index order",
			statements: orders("zone int, area int, PRIMARY KEY (zone, area)", "n, 61 - n"),
			want:       splitAt("1,60", "22,39", "43,18"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:        "a chunk column splits the table in place of its primary key",
			statements:  orders("id int PRIMARY KEY, seq int NOT NULL", "n * 100000, 61 - n"),
			chunkColumn: "seq",
			want:        splitAt("1", "21", "41"),
			wantToSync:  60,
		},
		{
			name:       "a decimal key bounds its chunks in the order of its numbers",
			statements: orders("id decimal(10, 2) PRIMARY KEY", "n * 1.25 - 20"),
			want:       splitAt("-18.75", "7.50", "33.75"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "a double key bounds its chunks with every digit of its numbers",
			statements: orders("id double PRIMARY KEY", "SQRT(n)"),
			want:       splitAt("1", "4.69041575982343", "6.557438524302"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:       "a datetime key bounds its chunks at the microsecond",
			statements: orders("id datetime(6) PRIMARY KEY", "'2024-01-01 08:30:00' + INTERVAL n * 333333 MICROSECOND"),
			want:       splitAt("2024-01-01 08:30:00.333333", "2024-01-01 08:30:07.333326", "2024-01-01 08:30:14.333319"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			// every key starts with a byte that is not UTF-8, a comma and a backslash
			name:       "a binary key bounds its chunks with the hex of its bytes",
			statements: orders("id binary(4) PRIMARY KEY", "UNHEX(CONCAT('FF2C5C', LPAD(HEX(n), 2, '0')))"),
			want:       splitAt("FF2C5C01", "FF2C5C16", "FF2C5C2B"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			// an id spans up to 30 rows, so the walk has to continue inside one
			name:       "a composite key bounds its chunks with hex for its binary column only",
			statements: orders("id binary(4), line int, PRIMARY KEY (id, line)", "UNHEX(CONCAT('FF2C5C', LPAD(HEX(n DIV 30), 2, '0'))), n"),
			want:       splitAt("FF2C5C00,1", "FF2C5C00,22", "FF2C5C01,43"),
			wantToSync: 60,
			wantIndex:  "PRIMARY",
		},
		{
			name:         "a binary key bounds its chunks with text before state version 8",
			statements:   orders("id binary(4) PRIMARY KEY", "CONCAT('a', LPAD(n, 3, '0'))"),
			stateVersion: 7,
			want:         splitAt("a001", "a022", "a043"),
			wantToSync:   60,
			wantIndex:    "PRIMARY",
		},
		{
			name:       "a table without a key splits into row offsets",
			statements: orders("id int", "n"),
			want:       splitAt("20", "40", "60"),
			wantToSync: 60,
		},
		{
			name: "an empty table has no chunks",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
			},
			want: []types.Chunk{},
		},
		{
			// mysql caches table statistics for a day, so rows inserted after the first look stay uncounted
			name: "rows the cached statistics do not count fail the split",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
				`INSERT INTO orders VALUES (1)`,
			},
			wantErr: "Please run ANALYZE TABLE",
		},
		{
			name: "a user who may not read the table fails its check for rows",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
			},
			grant:   "INSERT ON *.*",
			wantErr: "failed to check if table has rows",
		},
		{
			name:        "a chunk column the table does not have fails",
			statements:  orders("id int PRIMARY KEY", "n"),
			chunkColumn: "missing",
			wantToSync:  60,
			wantErr:     "Failed to get table extremes",
		},
		{
			name:        "an indexed chunk column walks its own index",
			statements:  orders("id int PRIMARY KEY, made datetime NOT NULL, KEY made (made)", "n, '2024-01-01' + INTERVAL (n * 7) % 61 DAY"),
			chunkColumn: "made",
			want:        splitAt("2024-01-02 00:00:00", "2024-01-23 00:00:00", "2024-02-13 00:00:00"),
			wantToSync:  60,
			wantIndex:   "made",
		},
		{
			name:          "a filter on an indexed column reads through the index mysql picks for it",
			statements:    orders("id int PRIMARY KEY, st int NOT NULL, KEY st (st)", "n, n % 20"),
			filter:        "st = 1",
			want:          splitAt("1", "21", "41"),
			wantToSync:    60,
			wantRows:      3,
			wantIndex:     "PRIMARY",
			wantReadIndex: "st",
		},
		{
			// a mixed direction key still splits: MySQL ranges on its leading part and sorts the descending one
			name:       "a primary key with a descending part splits in index order",
			statements: orders("zone int, area int, PRIMARY KEY (zone, area DESC)", "n DIV 2, 61 - n"),
			want:       splitAt("0,60", "11,38", "21,19"),
			wantToSync: 60,
		},
		{
			// a prefix part cannot order the full column, so its boundaries sort, but the chunks still cover the table
			name:       "a primary key with a prefix part splits in index order",
			statements: orders("tenant int, path varchar(30), PRIMARY KEY (tenant, path(4))", "n DIV 10, CONCAT(LPAD(n, 3, '0'), 'xxxxxxxxxx')"),
			want:       splitTextAt("0,"+asHex("001xxxxxxxxxx"), "2,"+asHex("022xxxxxxxxxx"), "4,"+asHex("043xxxxxxxxxx")),
			wantToSync: 60,
		},
		{
			name:       "a unique key out of name order walks in index order",
			statements: orders("zone int NOT NULL, area int NOT NULL, UNIQUE KEY zone_area (zone, area)", "n, 61 - n"),
			want:       splitAt("1,60", "22,39", "43,18"),
			wantToSync: 60,
			wantIndex:  "zone_area",
		},
		{
			name:       "a table dropped after discovery fails",
			statements: orders("id int PRIMARY KEY", "n"),
			dropped:    true,
			wantErr:    "failed to fetch TableStats query for table=orders: sql: no rows in result set",
		},
		{
			name:       "a canceled sync fails at the table statistics",
			statements: orders("id int PRIMARY KEY", "n"),
			canceled:   true,
			wantErr:    "failed to fetch TableStats query for table=orders: context canceled",
		},
		{
			name: "a boundary that fails to scan falls back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow(nil))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			name: "a boundary read error falls back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow("am").RowError(1, errors.New("connection reset")))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			// keys that mostly share a prefix get here, but the queries before it would take gigabytes on a real server
			name: "too few boundaries when the statement reaches its limit fall back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow("az"))
				mock.ExpectQuery(alignQuery).WillReturnError(errors.New("Error 1390 (HY000): Prepared statement contains too many placeholders"))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			name: "a connection lost at the key's column type fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				expectKey(mock).WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to fetch column datatype and max length for column code",
		},
		{
			name: "a connection lost during the key walk fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				expectKey(mock).WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "COLLATION_NAME"}).AddRow("text", 65535, "utf8mb4_bin"))
				mock.ExpectBegin()
				mock.ExpectQuery(chunkEndQuery).WithArgs("aa").WillReturnError(connectionLost)
				mock.ExpectRollback()
			},
			wantToSync: 1000,
			wantErr:    "failed to get next chunk end: " + connectionLost.Error(),
		},
		{
			name: "boundaries that come round again fail the split",
			expect: func(mock sqlmock.Sqlmock) {
				expectKey(mock).WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "COLLATION_NAME"}).AddRow("text", 65535, "utf8mb4_bin"))
				mock.ExpectBegin()
				mock.ExpectQuery(chunkEndQuery).WithArgs("aa").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("am"))
				mock.ExpectQuery(chunkEndQuery).WithArgs("am").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("at"))
				mock.ExpectQuery(chunkEndQuery).WithArgs("at").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("am"))
				mock.ExpectRollback()
			},
			wantToSync: 1000,
			wantErr:    "returned a boundary it had returned before",
		},
		{
			// before state version 8 a boundary holds its text as it is, so a comma in a value still cuts it short
			name:         "a comma in a text key fails the split before state version 8",
			stateVersion: 7,
			statements:   orders("name varchar(20), num int, PRIMARY KEY (name, num)", "CONCAT('Smith, ', n), n"),
			wantToSync:   60,
			wantErr:      "returned a boundary it had returned before",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// a walk that never ends fails its own case instead of hanging the package
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if tc.stateVersion != 0 {
				constants.LoadedStateVersion = tc.stateVersion
				t.Cleanup(func() { constants.LoadedStateVersion = constants.LatestStateVersion })
			}
			var m *MySQL
			stream := codes
			if tc.expect != nil {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				t.Cleanup(func() {
					assert.NoError(t, mock.ExpectationsWereMet())
					_ = db.Close()
				})
				m = &MySQL{client: sqlx.NewDb(db, "sqlmock"), typeMapping: mysqlTypeToDataTypes(), chunkPlans: &sync.Map{}}
				tc.expect(mock)
			} else {
				m = standardSource(t, tc.statements...)
				discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "orders"})
				require.NoError(t, err)
				stream = discovered.Wrap(0)
				stream.StreamMetadata.ChunkColumn = tc.chunkColumn
				stream.StreamMetadata.Filter = tc.filter
				if tc.grant != "" {
					m = connectAs(t, m.config, tc.grant)
				}
				if tc.dropped {
					_, err := m.client.ExecContext(t.Context(), "DROP TABLE orders")
					require.NoError(t, err)
				}
				if tc.canceled {
					cancel()
				}
			}
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := m.GetOrSplitChunks(ctx, pool, stream)

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, chunks.Array())
			if tc.expect != nil {
				return // a mock server holds no rows to read
			}
			// planning fetches each row about once: a scan or a sort per boundary would fetch the table once per chunk
			// the counts add up over the test, so the chunk read step sees the planning reads too
			assertIndex := func(step string, indexes []string, maxReads int) {
				if tc.wantIndex == "" {
					return
				}
				fetched := indexReads(t, m, "orders")
				assert.Equal(t, indexes, slices.Sorted(maps.Keys(fetched)), "indexes used by the %s queries", step)
				for _, index := range indexes {
					assert.LessOrEqual(t, fetched[index], maxReads, "rows fetched through %s by the %s queries", index, step)
				}
			}
			assertIndex("planning", []string{tc.wantIndex}, 2*int(tc.wantToSync))
			reads := map[string]int{}
			for _, chunk := range chunks.Array() {
				err := m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					reads[fmt.Sprint(record)]++
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
			}
			for row, count := range reads {
				assert.Equal(t, 1, count, "row %s read by more than one chunk", row)
			}
			if tc.filter == "" {
				tc.wantRows = tc.wantToSync
			}
			assert.EqualValues(t, tc.wantRows, len(reads), "distinct rows read")
			readIndexes := []string{tc.wantIndex}
			if tc.wantReadIndex != "" {
				readIndexes = slices.Sorted(slices.Values([]string{tc.wantIndex, tc.wantReadIndex}))
			}
			assertIndex("chunk read", readIndexes, 4*int(tc.wantToSync))
		})
	}
}

// TestMySQLBackfillMatchesSource splits a table whose composite primary key is not in name order, reads every
// chunk, and compares each row it read, column by column, with the rows the source returns for a plain SELECT.
// It checks the plan on the way: the key in PRIMARY index order, saved in the state for a resume.
func TestMySQLBackfillMatchesSource(t *testing.T) {
	testutils.UseStateFile(t)
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	// small chunks, so the 300 rows split into several
	defaultBytes := constants.EffectiveParquetSize
	constants.EffectiveParquetSize = 4096
	t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })

	// the customer's layout in small: the key starts with `month`, but `date` sorts first by name
	statements := []string{
		"CREATE TABLE points (`month` date NOT NULL, `date` date NOT NULL, store_code varchar(20) NOT NULL, " +
			"`role` varchar(10) NOT NULL, points decimal(10,2) NOT NULL, note varchar(10) NULL, " +
			"PRIMARY KEY (`month`, `date`, store_code, `role`), KEY `date` (`date`))",
		"INSERT INTO points WITH RECURSIVE seq (n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 299) " +
			"SELECT DATE_FORMAT('2024-01-01' + INTERVAL (n % 90) DAY, '%Y-%m-01'), '2024-01-01' + INTERVAL (n % 90) DAY, " +
			"CONCAT('ST', LPAD(n % 7, 2, '0')), ELT(1 + n % 4, 'biller', 'manager', 'optom', 'staff'), (n % 100) * 1.25, " +
			"IF(n % 5 = 0, NULL, CONCAT('n', n)) FROM seq",
		"ANALYZE TABLE points",
	}
	// sourceRows reads the table with SQL: one line per row, columns in name order, as formatRecord prints them
	sourceRows := func(t *testing.T, m *MySQL) []string {
		rows, err := m.client.QueryContext(t.Context(), "SELECT DATE_FORMAT(`date`, '%Y-%m-%d'), DATE_FORMAT(`month`, '%Y-%m-%d'), "+
			"IFNULL(note, 'NULL'), CAST(points AS CHAR), `role`, store_code FROM points")
		require.NoError(t, err)
		defer rows.Close()
		var lines []string
		for rows.Next() {
			values := make([]string, 6)
			pointers := make([]any, len(values))
			for i := range values {
				pointers[i] = &values[i]
			}
			require.NoError(t, rows.Scan(pointers...))
			lines = append(lines, strings.Join(values, "|"))
		}
		require.NoError(t, rows.Err())
		sort.Strings(lines)
		return lines
	}
	// readAll reads every chunk and returns the rows, formatted like sourceRows
	readAll := func(t *testing.T, m *MySQL, stream types.StreamInterface, chunks []types.Chunk) []string {
		var lines []string
		for _, chunk := range chunks {
			err := m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
				lines = append(lines, formatRecord(record, "date", "month", "note", "points", "role", "store_code"))
				return nil
			})
			require.NoError(t, err, "chunk %v", chunk)
		}
		sort.Strings(lines)
		return lines
	}

	testCases := []struct {
		name string
		// resumed reads the chunks from a new source that knows only the state the split saved
		resumed bool
	}{
		{name: "the rows read in the sync that split the table match the source"},
		{name: "the rows read after a restart, from the plan saved in the state, match the source", resumed: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, statements...)
			discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "points"})
			require.NoError(t, err)
			stream := discovered.Wrap(0)
			// a mode that saves its chunks, and so its plan, in the state
			stream.StreamMetadata.SyncMode = types.CDC
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			m.SetupState(state)
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := m.GetOrSplitChunks(t.Context(), pool, stream)
			require.NoError(t, err)
			require.Greater(t, chunks.Len(), 2, "the table splits into several chunks")
			wantColumns := []string{"month", "date", "store_code", "role"}
			assert.Equal(t, wantColumns, m.state.GetCursor(stream.Self(), chunkColumnsKey), "the plan is the PRIMARY index order")

			reader := m
			if tc.resumed {
				// what a restart keeps: the state file, reloaded from JSON, and no plan in memory
				data, err := json.Marshal(state)
				require.NoError(t, err)
				reloaded := &types.State{RWMutex: &sync.RWMutex{}}
				require.NoError(t, json.Unmarshal(data, reloaded))
				reader = &MySQL{client: m.client, config: m.config, typeMapping: m.typeMapping, chunkPlans: &sync.Map{}}
				reader.SetupState(reloaded)
				assert.Equal(t, chunkPlan{Columns: wantColumns}, reader.chunkPlanForRead(stream))
			}

			want := sourceRows(t, m)
			require.Len(t, want, 300)
			assert.Equal(t, want, readAll(t, reader, stream, chunks.Array()), "every source row read once, with the same values")
		})
	}
}

// TestMySQLBackfillTextKeys splits and reads tables whose key text holds what a chunk boundary could be cut or
// quoted wrongly on: commas, quotes, backslashes, spaces at either end, an empty string, letters outside ASCII.
// Every source row must be read once, in the sync that split the table and after a restart.
func TestMySQLBackfillTextKeys(t *testing.T) {
	testutils.UseStateFile(t)
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	// small chunks, so the rows split into several
	defaultBytes := constants.EffectiveParquetSize
	constants.EffectiveParquetSize = 2048
	t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })

	// names returns count rows of each format, the row number filled in, and an empty string
	names := func(count int, formats ...string) []string {
		values := []string{""}
		for _, format := range formats {
			for n := range count {
				values = append(values, fmt.Sprintf(format, n))
			}
		}
		return values
	}
	ascii := []string{"Smith, %d", "O'Brien %d", `C:\new\%d`, `end %d\`, " lead %d", "trail %d ", `"quoted", %d`, ",%d", "a,,%d,"}
	unicode := append([]string{"Zoë, %d", "\tØrsted %d", "東京, %d", "😀, %d"}, ascii...)

	testCases := []struct {
		name string
		// key is the definition of the key columns and the primary key; every table also has the row number n
		key string
		// columns are the key columns filled with the name
		columns []string
		names   []string
	}{
		{
			name:    "many rows share the text before a comma in a composite key",
			key:     "name varchar(40) NOT NULL, PRIMARY KEY (name, n)",
			columns: []string{"name"}, names: names(200, "Smith, %d"),
		},
		{
			name:    "a composite key of text and number",
			key:     "name varchar(40) NOT NULL, PRIMARY KEY (name, n)",
			columns: []string{"name"}, names: names(20, unicode...),
		},
		{
			name:    "a composite key of two texts",
			key:     "name varchar(40) NOT NULL, other varchar(40) NOT NULL, PRIMARY KEY (name, other)",
			columns: []string{"name", "other"}, names: names(20, unicode...),
		},
		{
			name:    "a composite key in a binary collation",
			key:     "name varchar(40) COLLATE utf8mb4_bin NOT NULL, PRIMARY KEY (name, n)",
			columns: []string{"name"}, names: names(20, unicode...),
		},
		{
			name:    "a composite key in latin1",
			key:     "name varchar(40) CHARACTER SET latin1 NOT NULL, PRIMARY KEY (name, n)",
			columns: []string{"name"}, names: names(20, append([]string{"Zoë, %d"}, ascii...)...),
		},
		{
			name:    "a single key with letters outside ASCII",
			key:     "name varchar(40) NOT NULL, PRIMARY KEY (name)",
			columns: []string{"name"}, names: names(20, unicode...),
		},
		{
			name:    "a single key of ASCII text",
			key:     "name varchar(40) NOT NULL, PRIMARY KEY (name)",
			columns: []string{"name"}, names: names(20, ascii...),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			want := make([]string, len(tc.names))
			rows := make([]string, len(tc.names))
			for n, name := range tc.names {
				want[n] = fmt.Sprintf("%d|%s", n, name)
				rows[n] = fmt.Sprintf("(%d%s)", n, strings.Repeat(fmt.Sprintf(", _utf8mb4 X'%x'", name), len(tc.columns)))
			}
			sort.Strings(want)
			m := standardSource(t,
				fmt.Sprintf("CREATE TABLE people (n int NOT NULL, %s)", tc.key),
				fmt.Sprintf("INSERT INTO people (n, %s) VALUES %s", strings.Join(tc.columns, ", "), strings.Join(rows, ", ")),
				"ANALYZE TABLE people",
			)
			discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "people"})
			require.NoError(t, err)
			stream := discovered.Wrap(0)
			// a mode that saves its chunks, and how to read them, in the state
			stream.StreamMetadata.SyncMode = types.CDC
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			m.SetupState(state)
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)

			// a split that never ends fails here instead of hanging the test
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			chunks, err := m.GetOrSplitChunks(ctx, pool, stream)
			require.NoError(t, err)
			require.Greater(t, chunks.Len(), 3, "the table splits into several chunks")
			state.SetChunks(stream.Self(), chunks)

			// what a restart keeps: the state file, reloaded from JSON, and no plan in memory
			data, err := json.Marshal(state)
			require.NoError(t, err)
			reloaded := &types.State{RWMutex: &sync.RWMutex{}}
			require.NoError(t, json.Unmarshal(data, reloaded))
			restarted := &MySQL{client: m.client, config: m.config, typeMapping: m.typeMapping, chunkPlans: &sync.Map{}}
			restarted.SetupState(reloaded)

			for when, reader := range map[string]*MySQL{"in the sync that split the table": m, "after a restart": restarted} {
				var got []string
				for _, chunk := range reader.state.GetChunks(stream.Self()).Array() {
					err := reader.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
						got = append(got, formatRecord(record, "n", "name"))
						return nil
					})
					require.NoError(t, err, "chunk %v", chunk)
				}
				sort.Strings(got)
				assert.Equal(t, want, got, "every source row read once %s", when)
			}
		})
	}
}

// formatRecord prints the columns of a record like the SQL in TestMySQLBackfillMatchesSource: dates as
// YYYY-MM-DD, decimals as their exact text (typeutils.Decimal), floats with 2 decimals, a missing value as NULL.
func formatRecord(record map[string]any, columns ...string) string {
	values := make([]string, len(columns))
	for i, column := range columns {
		switch value := record[column].(type) {
		case nil:
			values[i] = "NULL"
		case typeutils.Date:
			values[i] = value.Format("2006-01-02")
		case time.Time:
			values[i] = value.UTC().Format("2006-01-02")
		case float64:
			values[i] = fmt.Sprintf("%.2f", value)
		case float32:
			values[i] = fmt.Sprintf("%.2f", value)
		default:
			values[i] = fmt.Sprint(value)
		}
	}
	return strings.Join(values, "|")
}

func assertChunksEqual(t *testing.T, chunks *types.Set[types.Chunk], expected []types.Chunk) {
	t.Helper()
	if chunks.Len() != len(expected) {
		t.Fatalf("expected %d chunks %v, got %d chunks %v", len(expected), expected, chunks.Len(), chunks.Array())
	}
	for _, chunk := range expected {
		if !chunks.Exists(chunk) {
			t.Fatalf("expected chunk %v in %v", chunk, chunks.Array())
		}
	}
}

func validNullInt64(value int64) sql.NullInt64 {
	return sql.NullInt64{Int64: value, Valid: true}
}

func TestMySQLChunkIterator(t *testing.T) {
	testutils.UseStateFile(t)
	items := []string{
		`CREATE TABLE items (id int PRIMARY KEY, seq int)`,
		`INSERT INTO items VALUES (1, 50), (2, 40), (3, 30), (4, 20), (5, 10)`,
	}
	blobs := `CREATE TABLE blobs (id int PRIMARY KEY, code varchar(10), name varchar(10), data varbinary(10), amount decimal(5,2))`
	testCases := []struct {
		name        string
		statements  []string
		table       string
		chunkColumn string
		chunk       types.Chunk
		filter      string
		// cursorField syncs the stream incrementally on it, from the cursor values a previous sync saved.
		cursorField string
		cursor      map[string]any
		canceled    bool
		// want maps the id of each row read to the bytes it was sized at.
		want map[string]int64
		// wantValues holds the text of some converted values of the row with id 1.
		wantValues map[string]string
		wantErr    string
	}{
		{
			name: "sizes fixed-width values by their storage width",
			statements: []string{
				`CREATE TABLE widths (id int PRIMARY KEY, tiny tinyint, small smallint, medium mediumint, big bigint unsigned,
					ratio float, score double, born date, alarm time, stamp timestamp NULL, created datetime, made year)`,
				`INSERT INTO widths VALUES (1, 7, 300, 70000, 5000000000, 1.5, 2.5, '2024-01-02', '03:04:05',
					'2024-01-02 03:04:05', '2024-01-02 03:04:05', 2024)`,
			},
			table: "widths",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, 1 tinyint, 2 smallint, 3 mediumint, 8 bigint, 4 float, 8 double, 3 date, 6 time,
			// 7 timestamp, 8 datetime, 1 year.
			want: map[string]int64{"1": 55},
		},
		{
			name: "sizes variable-width values by their length",
			statements: []string{
				blobs,
				`INSERT INTO blobs VALUES (1, 'abc', 'héllo', 0x010203, 123.45)`,
			},
			table: "blobs",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, 3 varchar, 6 for the utf8mb4 bytes of héllo, 3 varbinary, 6 for the decimal's text 123.45
			want: map[string]int64{"1": 22},
		},
		{
			name: "a null value adds no bytes",
			statements: []string{
				blobs,
				`INSERT INTO blobs VALUES (1, NULL, NULL, NULL, NULL)`,
			},
			table: "blobs",
			chunk: types.Chunk{Min: "1", Max: nil},
			want:  map[string]int64{"1": 4},
		},
		{
			name: "reads an unsigned decimal with every digit of its declared precision",
			statements: []string{
				`CREATE TABLE prices (id int PRIMARY KEY, amount decimal(10,2) unsigned, net decimal(10,2))`,
				`INSERT INTO prices VALUES (1, 12345678.90, -12345678.90)`,
			},
			table: "prices",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, then each decimal's text
			want: map[string]int64{"1": 27},
			wantValues: map[string]string{
				"amount": "12345678.90",
				"net":    "-12345678.90",
			},
		},
		{
			name:       "reads from its lower bound up to before its upper bound",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "2", Max: "4"},
			want:       map[string]int64{"2": 8, "3": 8},
		},
		{
			name:       "reads every row from the lower bound of the last chunk",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "4", Max: nil},
			want:       map[string]int64{"4": 8, "5": 8},
		},
		{
			name:        "bounds the chunk on the chunk column that replaces the key",
			statements:  items,
			table:       "items",
			chunkColumn: "seq",
			chunk:       types.Chunk{Min: "20", Max: "40"},
			want:        map[string]int64{"3": 8, "4": 8},
		},
		{
			name: "reads a table without a key from its row offset",
			statements: []string{
				`CREATE TABLE logs (id int)`,
				`INSERT INTO logs VALUES (1), (2), (3)`,
			},
			table: "logs",
			chunk: types.Chunk{Min: "1", Max: nil},
			want:  map[string]int64{"2": 4, "3": 4},
		},
		{
			name:        "an incremental stream reads only the rows up to its saved cursor",
			statements:  items,
			table:       "items",
			chunk:       types.Chunk{Min: "1", Max: nil},
			cursorField: "seq",
			cursor: map[string]any{
				"seq": int64(30),
			},
			want: map[string]int64{"3": 8, "4": 8, "5": 8},
		},
		{
			name:       "fails on a filter it cannot parse",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "1", Max: nil},
			filter:     "id >",
			wantErr:    "failed to parse filter during chunk iteration",
		},
		{
			name:        "fails on an incremental cursor missing from the schema",
			statements:  items,
			table:       "items",
			chunk:       types.Chunk{Min: "1", Max: nil},
			cursorField: "missing",
			wantErr:     "failed to set threshold filter",
		},
		{
			name:       "fails when the server cannot be asked",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "1", Max: nil},
			canceled:   true,
			wantErr:    "failed to load column types of",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, tc.statements...)
			stream, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: tc.table})
			require.NoError(t, err)
			configured := stream.Wrap(0)
			configured.StreamMetadata.ChunkColumn = tc.chunkColumn
			configured.StreamMetadata.Filter = tc.filter
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			if tc.cursorField != "" {
				configured.StreamMetadata.SyncMode = types.INCREMENTAL
				configured.StreamMetadata.CursorField = tc.cursorField
			}
			for cursor, value := range tc.cursor {
				state.SetCursor(configured, cursor, value)
			}
			m.SetupState(state)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got := map[string]int64{}
			gotValues := map[string]string{}
			err = m.ChunkIterator(ctx, configured, tc.chunk, func(_ context.Context, record map[string]any, sourceBytes int64) error {
				id := fmt.Sprint(record["id"])
				got[id] = sourceBytes
				for column := range tc.wantValues {
					if id == "1" {
						gotValues[column] = fmt.Sprint(record[column])
					}
				}
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			if tc.wantValues != nil {
				require.Equal(t, tc.wantValues, gotValues)
			}
		})
	}
}

func TestIndexOrderGap(t *testing.T) {
	tests := []struct {
		name       string
		hasPrefix  bool
		directions []string
		wantGap    bool
	}{
		{"all ascending", false, []string{"A", "A"}, false},
		{"all descending is read backward", false, []string{"D", "D"}, false},
		{"single part", false, []string{"A"}, false},
		{"mixed directions", false, []string{"A", "D"}, true},
		{"prefix part", true, []string{"A", "A"}, true},
		{"prefix part and mixed directions", true, []string{"D", "A"}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantGap, indexOrderGap(tc.hasPrefix, tc.directions) != "")
		})
	}
}

// TestMySQLChunksOfAnOlderState reads chunks as a state saved them before their text became hex: bounds of plain
// text, without the text_as_hex mark. Every row must come back once, so a backfill can resume after an upgrade.
func TestMySQLChunksOfAnOlderState(t *testing.T) {
	testutils.UseStateFile(t)
	const rows = 40
	m := standardSource(t,
		"CREATE TABLE people (name varchar(20) NOT NULL, seq int NOT NULL, PRIMARY KEY (name, seq))",
		"INSERT INTO people (name, seq) WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 40) SELECT CONCAT('O''Né ', LPAD(n, 2, '0')), n FROM seq",
	)
	discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "people"})
	require.NoError(t, err)
	var chunks []types.Chunk
	require.NoError(t, json.Unmarshal([]byte(`[{"min": null, "max": "O'Né 10,10"}, {"min": "O'Né 10,10", "max": "O'Né 30,30"}, {"min": "O'Né 30,30", "max": null}]`), &chunks))

	reads := map[string]int{}
	var perChunk []int
	for _, chunk := range chunks {
		count := 0
		err := m.ChunkIterator(t.Context(), discovered.Wrap(0), chunk, func(_ context.Context, record map[string]any, _ int64) error {
			reads[formatRecord(record, "name", "seq")]++
			count++
			return nil
		})
		require.NoError(t, err)
		perChunk = append(perChunk, count)
	}

	assert.Equal(t, []int{9, 20, 11}, perChunk)
	assert.Len(t, reads, rows)
}
