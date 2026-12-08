package driver

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// chunkTestDestination is the fake destination TestPostgresGetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "postgres-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking writes nothing.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

func TestPostgresGetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
	require.NoError(t, err)
	wholeTable := []types.Chunk{{Min: "'(0,0)'", Max: "'(4294967295,0)'"}}

	testCases := []struct {
		name        string
		statements  []string
		table       string
		chunkColumn string
		// chunkBytes is the chunk target for the case; 0 keeps the default.
		chunkBytes int64
		// key names the columns that identify a row.
		key      []string
		wantRows int
		// wantChunks, when set, is the exact chunk set; ctid chunks sized from page counts leave it nil.
		wantChunks []types.Chunk
		wantErr    string
	}{
		{
			name: "a table without a primary key is one ctid chunk over every page",
			statements: []string{
				`CREATE TABLE logs (id int, note text)`,
				`INSERT INTO logs SELECT g, 'note ' || g FROM generate_series(1, 1000) g`,
			},
			table:      "logs",
			key:        []string{"id"},
			wantRows:   1000,
			wantChunks: wholeTable,
		},
		{
			name: "an empty table is one ctid chunk that reads nothing",
			statements: []string{
				`CREATE TABLE logs (id int, note text)`,
			},
			table:      "logs",
			key:        []string{"id"},
			wantRows:   0,
			wantChunks: wholeTable,
		},
		{
			name: "a text primary key table splits into page ranges of the chunk target",
			statements: []string{
				`CREATE TABLE codes (code text PRIMARY KEY, note text)`,
				`INSERT INTO codes SELECT 'code-' || g, repeat('y', 200) FROM generate_series(1, 3000) g`,
			},
			table:      "codes",
			chunkBytes: 32 * 1024,
			key:        []string{"code"},
			wantRows:   3000,
		},
		{
			name: "a TOAST-heavy table gets chunks sized by its TOAST data",
			statements: []string{
				`CREATE TABLE docs (id int PRIMARY KEY, body text)`,
				// EXTERNAL moves every body out of line uncompressed, so TOAST holds about the bytes read.
				`ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL`,
				`INSERT INTO docs SELECT g, repeat('x', 2100) FROM generate_series(1, 2000) g`,
			},
			table:      "docs",
			chunkBytes: 1024 * 1024,
			key:        []string{"id"},
			wantRows:   2000,
		},
		{
			name: "a partitioned table splits the page ranges of its partitions",
			statements: []string{
				`CREATE TABLE sales (id int, region text, note text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`,
				`CREATE TABLE sales_east PARTITION OF sales FOR VALUES IN ('east')`,
				`CREATE TABLE sales_west PARTITION OF sales FOR VALUES IN ('west')`,
				`CREATE TABLE sales_north PARTITION OF sales FOR VALUES IN ('north')`,
				`INSERT INTO sales SELECT g, 'east', repeat('y', 200) FROM generate_series(1, 3000) g`,
				`INSERT INTO sales SELECT g, 'west', repeat('y', 200) FROM generate_series(1, 1000) g`,
			},
			table:      "sales",
			chunkBytes: 32 * 1024,
			key:        []string{"id", "region"},
			wantRows:   4000,
		},
		{
			name: "a partitioned table with only empty partitions reads nothing",
			statements: []string{
				`CREATE TABLE archive (id int) PARTITION BY RANGE (id)`,
				`CREATE TABLE archive_low PARTITION OF archive FOR VALUES FROM (0) TO (100)`,
			},
			table:    "archive",
			key:      []string{"id"},
			wantRows: 0,
		},
		{
			name: "a bigint chunk column splits into ranges of 10000 values",
			statements: []string{
				`CREATE TABLE orders (id bigint PRIMARY KEY, total int)`,
				`INSERT INTO orders SELECT g, g FROM generate_series(1, 25000) g`,
			},
			table:       "orders",
			chunkColumn: "id",
			key:         []string{"id"},
			wantRows:    25000,
			wantChunks: []types.Chunk{
				{Min: int64(1), Max: int64(10001)},
				{Min: int64(10001), Max: int64(20001)},
				{Min: int64(20001), Max: nil},
			},
		},
		{
			name: "a double precision chunk column splits into ranges of 10000 values",
			statements: []string{
				`CREATE TABLE readings (id double precision PRIMARY KEY)`,
				`INSERT INTO readings VALUES (0.5), (10000.5), (20000.25)`,
			},
			table:       "readings",
			chunkColumn: "id",
			key:         []string{"id"},
			wantRows:    3,
			wantChunks: []types.Chunk{
				{Min: 0.5, Max: 10000.5},
				{Min: 10000.5, Max: nil},
			},
		},
		{
			name: "an int chunk column splits every 10000 rows",
			statements: []string{
				`CREATE TABLE items (id int PRIMARY KEY)`,
				`INSERT INTO items SELECT g FROM generate_series(1, 25000) g`,
			},
			table:       "items",
			chunkColumn: "id",
			key:         []string{"id"},
			wantRows:    25000,
			wantChunks: []types.Chunk{
				{Min: int64(1), Max: int64(10001)},
				{Min: int64(10001), Max: int64(20001)},
				{Min: int64(20001), Max: int64(25000)},
				{Min: int64(25000), Max: nil},
			},
		},
		{
			name: "a composite primary key splits on its chunk column without splitting a value",
			statements: []string{
				`CREATE TABLE lines (tenant int, line int, PRIMARY KEY (tenant, line))`,
				`INSERT INTO lines SELECT t, l FROM generate_series(1, 12) t, generate_series(1, 2000) l`,
			},
			table:       "lines",
			chunkColumn: "tenant",
			key:         []string{"tenant", "line"},
			wantRows:    24000,
			wantChunks: []types.Chunk{
				{Min: int64(1), Max: int64(6)},
				{Min: int64(6), Max: int64(11)},
				{Min: int64(11), Max: int64(12)},
				{Min: int64(12), Max: nil},
			},
		},
		{
			name: "a single row is one chunk open from its key",
			statements: []string{
				`CREATE TABLE singles (id int PRIMARY KEY)`,
				`INSERT INTO singles VALUES (7)`,
			},
			table:       "singles",
			chunkColumn: "id",
			key:         []string{"id"},
			wantRows:    1,
			wantChunks: []types.Chunk{
				{Min: int64(7), Max: nil},
			},
		},
		{
			name: "a chunk column outside the primary key fails",
			statements: []string{
				`CREATE TABLE notes (id int PRIMARY KEY, author int)`,
				`INSERT INTO notes VALUES (1, 10), (2, 20)`,
			},
			table:       "notes",
			chunkColumn: "author",
			wantErr:     "provided split column is not a primary key",
		},
		{
			name:    "a table that does not exist fails",
			table:   "ghost",
			wantErr: "failed to get approx row count",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
			p := &Postgres{config: testConfig(testhandler.New(t))}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			for _, statement := range tc.statements {
				_, err := p.client.ExecContext(t.Context(), statement)
				require.NoError(t, err)
			}
			schema, err := p.ProduceSchema(t.Context(), types.StreamID{Namespace: "public", Name: tc.table})
			require.NoError(t, err)
			stream := schema.Wrap(0)
			stream.StreamMetadata.ChunkColumn = tc.chunkColumn

			chunks, err := p.GetOrSplitChunks(t.Context(), pool, stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantChunks != nil {
				require.ElementsMatch(t, tc.wantChunks, chunks.Array())
			}

			// Every row comes back from exactly one chunk, and no chunk reads much past the chunk target.
			seen := map[string]int{}
			for _, chunk := range chunks.Array() {
				var chunkBytes int64
				err := p.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, sourceBytes int64) error {
					values := make([]string, len(tc.key))
					for i, column := range tc.key {
						values[i] = fmt.Sprint(record[column])
					}
					seen[strings.Join(values, ",")]++
					chunkBytes += sourceBytes
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
				assert.LessOrEqual(t, chunkBytes, 2*constants.EffectiveParquetSize, "chunk %v", chunk)
			}
			for key, reads := range seen {
				require.Equal(t, 1, reads, "row %s read by more than one chunk", key)
			}
			require.Equal(t, tc.wantRows, len(seen), "distinct rows read")
		})
	}
}
