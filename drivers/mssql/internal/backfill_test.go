package driver

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chunkTestDestination is the fake destination TestMSSQLGetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "mssql_chunk_test"

// chunkTestWriter only passes the pool's destination check; GetOrSplitChunks writes nothing.
type chunkTestWriter struct {
	destination.Writer
}

func (chunkTestWriter) Check(context.Context) error { return nil }

// newStrictMockMSSQL fails the test on a query sent out of turn. Plain sqlmock only returns that
// error to the driver, and a chunking fallback would hide it.
func newStrictMockMSSQL(t *testing.T) (*MSSQL, sqlmock.Sqlmock) {
	t.Helper()
	strict := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		err := sqlmock.QueryMatcherEqual.Match(expectedSQL, actualSQL)
		assert.NoError(t, err, "query sent out of turn")
		return err
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(strict))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return &MSSQL{client: sqlx.NewDb(db, "sqlmock"), config: &Config{}}, mock
}

func TestMSSQLGetOrSplitChunks(t *testing.T) {
	// a heap table: with no primary key, the IAM walk probe picks the split strategy
	stream := types.NewStream("events", "dbo", nil).Wrap(0)
	// 1024-byte rows divide EffectiveParquetSize evenly, which fixes the physloc chunk size
	const avgRowBytes = 1024
	firstPage := []byte{0x50, 0, 0, 0, 1, 0, 0, 0}
	lastPage := []byte{0x60, 0, 0, 0, 1, 0, 0, 0}
	// SQL Server 2022 Enterprise passes the version and edition checks, leaving the permission probe
	expectIAMWalkServer := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(16, 3))
	}

	// keyed tables split on their primary key, or on the chunk column that replaces it
	orders := types.NewStream("orders", "dbo", nil).WithPrimaryKey("id").Wrap(0)
	lines := types.NewStream("lines", "dbo", nil).WithPrimaryKey("order_id", "line").Wrap(0)
	visits := types.NewStream("visits", "dbo", nil).WithPrimaryKey("id").Wrap(0)
	visits.StreamMetadata.ChunkColumn = "created_at"
	// three files' worth of 1024-byte rows asks for three chunks
	chunkRows := constants.EffectiveParquetSize / avgRowBytes
	threeChunksOfRows := 3 * chunkRows
	threeChunkSample := utils.ComputeSamplePercent(threeChunksOfRows, 3)
	// a uniqueidentifier's first three groups are stored little-endian
	lowGUID := []byte{0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x01}
	midGUID := []byte{0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02}
	day := func(d int) time.Time { return time.Date(2024, 1, d, 8, 30, 0, 0, time.UTC) }

	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return chunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
	require.NoError(t, err)

	testCases := []struct {
		name   string
		stream *types.ConfiguredStream
		// rowCount is the table's row count in its statistics
		rowCount int64
		// expect queues the queries after the row statistics: the probes and the split they lead to
		expect  func(mock sqlmock.Sqlmock)
		want    []types.Chunk
		wantErr string
	}{
		{
			name:     "permission probe passes and the IAM walk plans the chunks",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkServer(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}))
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(int64(901578250)))
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}).AddRow(1, 80))
			},
			// a single allocated page fits in one open-ended chunk
			want: []types.Chunk{
				{
					Min: nil,
					Max: nil,
				},
			},
		},
		{
			name:     "permission query fails and physloc splits the table",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkServer(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnError(errors.New("VIEW DATABASE STATE permission denied in database 'app'"))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
				mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x5000000001000000",
				},
				{
					Min: "0x5000000001000000",
					Max: nil,
				},
			},
		},
		{
			// an error the server sends after the result header surfaces only once the rows are read
			name:     "permission result fails while read and physloc splits the table",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkServer(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}).AddRow(0).RowError(0, errors.New("the user does not have permission to perform this action")))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
				mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x5000000001000000",
				},
				{
					Min: "0x5000000001000000",
					Max: nil,
				},
			},
		},
		{
			name:     "a primary key splits on evenly spaced sampled keys",
			stream:   orders,
			rowCount: threeChunksOfRows,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(orders, []string{"id"}, threeChunkSample)).
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(10)).AddRow(int64(20)).AddRow(int64(30)).AddRow(int64(40)).AddRow(int64(50)).AddRow(int64(60)))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "10",
				},
				{
					Min: "10",
					Max: "30",
				},
				{
					Min: "30",
					Max: "50",
				},
				{
					Min: "50",
					Max: nil,
				},
			},
		},
		{
			name:     "a chunk column replaces the primary key and keeps datetime2 boundaries as SQL Server literals",
			stream:   visits,
			rowCount: threeChunksOfRows,
			expect: func(mock sqlmock.Sqlmock) {
				createdAt := sqlmock.NewColumn("created_at").OfType("DATETIME2", time.Time{})
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(visits, []string{"created_at"}, threeChunkSample)).
					WillReturnRows(sqlmock.NewRowsWithColumnDefinition(createdAt).AddRow(day(1)).AddRow(day(2)).AddRow(day(3)).AddRow(day(4)).AddRow(day(5)).AddRow(day(6)))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "2024-01-01 08:30:00",
				},
				{
					Min: "2024-01-01 08:30:00",
					Max: "2024-01-03 08:30:00",
				},
				{
					Min: "2024-01-03 08:30:00",
					Max: "2024-01-05 08:30:00",
				},
				{
					Min: "2024-01-05 08:30:00",
					Max: nil,
				},
			},
		},
		{
			name:     "too few sampled keys fall back to walking the primary key",
			stream:   orders,
			rowCount: threeChunksOfRows,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(orders, []string{"id"}, threeChunkSample)).
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(10)).AddRow(int64(20)))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(orders, []string{"id"})).
					WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(int64(1), threeChunksOfRows))
				mock.ExpectQuery(jdbc.MSSQLColumnTypeQuery()).WithArgs("dbo", "orders", "id").
					WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE"}).AddRow("int"))
				walk := jdbc.MSSQLNextChunkEndQuery(orders, []string{"id"}, chunkRows)
				mock.ExpectQuery(walk).WithArgs("1").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow(chunkRows + 1))
				mock.ExpectQuery(walk).WithArgs(strconv.FormatInt(chunkRows+1, 10)).WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow(2*chunkRows + 1))
				mock.ExpectQuery(walk).WithArgs(strconv.FormatInt(2*chunkRows+1, 10)).WillReturnRows(sqlmock.NewRows([]string{"key_str"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "1",
				},
				{
					Min: "1",
					Max: strconv.FormatInt(chunkRows+1, 10),
				},
				{
					Min: strconv.FormatInt(chunkRows+1, 10),
					Max: strconv.FormatInt(2*chunkRows+1, 10),
				},
				{
					Min: strconv.FormatInt(2*chunkRows+1, 10),
					Max: nil,
				},
			},
		},
		{
			name:     "a failing sample falls back to walking a uniqueidentifier key in its canonical text",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(orders, []string{"id"}, utils.ComputeSamplePercent(1000, 1))).
					WillReturnError(errors.New("TABLESAMPLE is not supported on this table"))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(orders, []string{"id"})).
					WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(lowGUID, midGUID))
				mock.ExpectQuery(jdbc.MSSQLColumnTypeQuery()).WithArgs("dbo", "orders", "id").
					WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE"}).AddRow("uniqueidentifier"))
				walk := jdbc.MSSQLNextChunkEndQuery(orders, []string{"id"}, chunkRows)
				mock.ExpectQuery(walk).WithArgs("00112233-4455-6677-8899-aabbccddee01").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow(midGUID))
				mock.ExpectQuery(walk).WithArgs("00112233-4455-6677-8899-aabbccddee02").WillReturnRows(sqlmock.NewRows([]string{"key_str"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "00112233-4455-6677-8899-aabbccddee01",
				},
				{
					Min: "00112233-4455-6677-8899-aabbccddee01",
					Max: "00112233-4455-6677-8899-aabbccddee02",
				},
				{
					Min: "00112233-4455-6677-8899-aabbccddee02",
					Max: nil,
				},
			},
		},
		{
			// key columns order by name, so (order_id, line) walks as (line, order_id)
			name:     "a composite primary key walks its key tuples column by column",
			stream:   lines,
			rowCount: threeChunksOfRows,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(lines, []string{"line", "order_id"}, threeChunkSample)).
					WillReturnRows(sqlmock.NewRows([]string{"key"}))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(lines, []string{"line", "order_id"})).
					WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow("1,7", "3,9"))
				walk := jdbc.MSSQLNextChunkEndQuery(lines, []string{"line", "order_id"}, chunkRows)
				mock.ExpectQuery(walk).WithArgs("1", "1", "7").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("2,5"))
				mock.ExpectQuery(walk).WithArgs("2", "2", "5").WillReturnRows(sqlmock.NewRows([]string{"key_str"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "1,7",
				},
				{
					Min: "1,7",
					Max: "2,5",
				},
				{
					Min: "2,5",
					Max: nil,
				},
			},
		},
		{
			name:     "an empty table has no chunks",
			stream:   orders,
			rowCount: 0,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLTableExistsQuery(orders)).WillReturnRows(sqlmock.NewRows([]string{"has_rows"}).AddRow(false))
			},
			want: []types.Chunk{},
		},
		{
			name:     "rows the statistics do not count yet fail the split",
			stream:   orders,
			rowCount: 0,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLTableExistsQuery(orders)).WillReturnRows(sqlmock.NewRows([]string{"has_rows"}).AddRow(true))
			},
			wantErr: "Please run UPDATE STATISTICS",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, mock := newStrictMockMSSQL(t)
			mock.ExpectQuery(jdbc.MSSQLTableRowStatsQuery()).WillReturnRows(sqlmock.NewRows([]string{"row_count", "avg_row_bytes"}).AddRow(tc.rowCount, []byte(strconv.Itoa(avgRowBytes))))
			tc.expect(mock)

			chunks, err := m.GetOrSplitChunks(t.Context(), pool, tc.stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, chunks.Array())
		})
	}
}
