package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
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
	// a heap the IAM walk cannot plan falls back to walking %%physloc%%, here a table that fits one chunk
	expectPhysLocSplit := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
		mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
	}
	physLocChunks := []types.Chunk{
		{
			Min: nil,
			Max: "0x5000000001000000",
		},
		{
			Min: "0x5000000001000000",
			Max: nil,
		},
	}
	expectIAMWalkAllowed := func(mock sqlmock.Sqlmock) {
		expectIAMWalkServer(mock)
		mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}))
		mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(int64(901578250)))
	}
	// a table that fits one chunk samples a single key, which bounds both of its chunks
	oneChunkSample := jdbc.MSSQLPKSampleBoundaryQuery(orders, []string{"id"}, utils.ComputeSamplePercent(1000, 1))
	splitOn := func(boundary string) []types.Chunk {
		return []types.Chunk{
			{
				Min: nil,
				Max: boundary,
			},
			{
				Min: boundary,
				Max: nil,
			},
		}
	}
	// a sample too small for the chunks it needs falls back to walking the key from its extremes
	expectKeyWalk := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(orders, []string{"id"})).
			WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(int64(1), int64(3)))
	}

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
		// chunkBytes, when set, replaces the chunk target for the case.
		chunkBytes int64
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
		{
			name:     "a failing check for rows fails the split",
			stream:   orders,
			rowCount: 0,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLTableExistsQuery(orders)).WillReturnError(errors.New("connection reset"))
			},
			wantErr: "failed to check if table has rows",
		},
		{
			name:       "the IAM walk cuts a chunk at every chunk's worth of pages",
			stream:     stream,
			rowCount:   1000,
			chunkBytes: 3 * usableBytesPerPage,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				pages := sqlmock.NewRows([]string{"file_id", "page_id"})
				for page := 86; page >= 80; page-- {
					pages.AddRow(1, page)
				}
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(pages)
			},
			// a boundary is the page's %%physloc%%: page id and file id little-endian, then the end-of-page slot
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x530000000100ffff",
				},
				{
					Min: "0x530000000100ffff",
					Max: "0x560000000100ffff",
				},
				{
					Min: "0x560000000100ffff",
					Max: nil,
				},
			},
		},
		{
			name:     "an IAM walk that finds no pages falls back to physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "an IAM walk that cannot find the table falls back to physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkServer(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}))
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnError(sql.ErrNoRows)
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "a failing IAM walk falls back to physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnError(errors.New("the user does not have permission to perform this action"))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "an IAM walk page it cannot read falls back to physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}).AddRow(1, "not a page"))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "an IAM walk that fails while read falls back to physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}).AddRow(1, 80).RowError(0, errors.New("connection reset")))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "a server older than SQL Server 2012 splits by physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(10, 3))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "Azure SQL Database blocks the IAM walk and splits by physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(12, 5))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "server properties it cannot read split by physloc",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnError(errors.New("connection reset"))
				expectPhysLocSplit(mock)
			},
			want: physLocChunks,
		},
		{
			name:     "physloc walks from chunk end to chunk end up to the table's end",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				midPage := []byte{0x58, 0, 0, 0, 1, 0, 0, 0}
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(10, 3))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
				walk := jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)
				mock.ExpectQuery(walk).WithArgs(firstPage).WillReturnRows(sqlmock.NewRows([]string{"physloc"}).AddRow(midPage))
				mock.ExpectQuery(walk).WithArgs(midPage).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x5000000001000000",
				},
				{
					Min: "0x5000000001000000",
					Max: "0x5800000001000000",
				},
				{
					Min: "0x5800000001000000",
					Max: nil,
				},
			},
		},
		{
			name:     "failing physloc extremes fail the split",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(10, 3))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnError(errors.New("connection reset"))
			},
			wantErr: "failed to get %physloc% extremes",
		},
		{
			name:     "a heap emptied since its statistics has no chunks",
			stream:   stream,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(10, 3))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(nil, nil))
			},
			want: []types.Chunk{},
		},
		{
			name:     "a keyed table emptied since its statistics has no chunks",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRows([]string{"id"}))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(orders, []string{"id"})).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(nil, nil))
			},
			want: []types.Chunk{},
		},
		{
			name:     "sampled keys that fail while read fall back to a key walk, whose failing extremes fail the split",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(1)).RowError(0, errors.New("connection reset")))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(orders, []string{"id"})).WillReturnError(errors.New("connection reset"))
			},
			wantErr: "failed to get table extremes",
		},
		{
			name:     "a key whose column type cannot be read fails the split",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				expectKeyWalk(mock)
				mock.ExpectQuery(jdbc.MSSQLColumnTypeQuery()).WithArgs("dbo", "orders", "id").WillReturnError(errors.New("connection reset"))
			},
			wantErr: "failed to get table column type",
		},
		{
			name:     "a date key bounds its chunks as a SQL Server date literal",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				id := sqlmock.NewColumn("id").OfType("DATE", time.Time{})
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRowsWithColumnDefinition(id).AddRow(day(2)))
			},
			want: splitOn("2024-01-02"),
		},
		{
			name:     "a time key bounds its chunks as a SQL Server time literal",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				id := sqlmock.NewColumn("id").OfType("TIME", time.Time{})
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRowsWithColumnDefinition(id).AddRow(time.Date(1, 1, 1, 8, 30, 0, 500000000, time.UTC)))
			},
			want: splitOn("08:30:00.5"),
		},
		{
			name:     "a decimal key bounds its chunks with the digits SQL Server sent",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				id := sqlmock.NewColumn("id").OfType("DECIMAL", []byte{})
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRowsWithColumnDefinition(id).AddRow([]byte("12.50")))
			},
			want: splitOn("12.50"),
		},
		{
			name:     "a binary key bounds its chunks in hex",
			stream:   orders,
			rowCount: 1000,
			expect: func(mock sqlmock.Sqlmock) {
				id := sqlmock.NewColumn("id").OfType("VARBINARY", []byte{})
				mock.ExpectQuery(oneChunkSample).WillReturnRows(sqlmock.NewRowsWithColumnDefinition(id).AddRow([]byte{0x0a, 0x0b}))
			},
			want: splitOn("0x0a0b"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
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

func TestMSSQLChunkIterator(t *testing.T) {
	items := []string{
		`CREATE TABLE dbo.items (id int PRIMARY KEY, seq int)`,
		`INSERT INTO dbo.items VALUES (1, 50), (2, 40), (3, 30), (4, 20), (5, 10)`,
	}
	blobs := `CREATE TABLE dbo.blobs (id int PRIMARY KEY, code varchar(10), name nvarchar(10), blob varbinary(10))`
	testCases := []struct {
		name        string
		statements  []string
		table       string
		chunkColumn string
		chunk       types.Chunk
		filter      string
		// cursorField syncs the stream incrementally on it.
		cursorField string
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
				`CREATE TABLE dbo.widths (id int PRIMARY KEY, tiny tinyint, flag bit, small smallint, big bigint, born date,
					alarm time, stamp datetime2, zoned datetimeoffset, guid uniqueidentifier, cash money, petty smallmoney,
					ratio real, score float, created datetime)`,
				`INSERT INTO dbo.widths VALUES (1, 7, 1, 300, 5000000000, '2024-01-02', '03:04:05', '2024-01-02 03:04:05',
					'2024-01-02 03:04:05 +05:30', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 12.3456, 1.5, 1.5, 2.5, '2024-01-02 03:04:05')`,
			},
			table: "widths",
			// 4 int, 1 each tinyint and bit, 2 smallint, 8 bigint, 3 date, 5 time, 8 datetime2, 10 datetimeoffset,
			// 16 uniqueidentifier, 8 money, 4 smallmoney, 4 real, 8 float, 8 datetime.
			want: map[string]int64{"1": 90},
		},
		{
			name: "reads money and decimals as decimals of their scale",
			statements: []string{
				`CREATE TABLE dbo.prices (id int PRIMARY KEY, cash money, petty smallmoney, amount decimal(10, 2))`,
				`INSERT INTO dbo.prices VALUES (1, 12.3456, 1.5, 123.45)`,
			},
			table: "prices",
			// a decimal is sized by its text, 123.45
			want: map[string]int64{"1": 22},
			wantValues: map[string]string{
				"cash":   "12.3456",
				"petty":  "1.5000",
				"amount": "123.45",
			},
		},
		{
			name: "reads a uniqueidentifier, a time and a hierarchyid as text",
			statements: []string{
				`CREATE TABLE dbo.nodes (id int PRIMARY KEY, guid uniqueidentifier, alarm time, tree hierarchyid)`,
				`INSERT INTO dbo.nodes VALUES (1, '6F9619FF-8B86-D011-B42D-00C04FC964FF', '03:04:05', hierarchyid::Parse('/1/'))`,
			},
			table: "nodes",
			// a hierarchyid is sized by its 1 stored byte, 0x58
			want: map[string]int64{"1": 26},
			wantValues: map[string]string{
				"guid":  "6f9619ff-8b86-d011-b42d-00c04fc964ff",
				"alarm": "03:04:05",
				"tree":  "58",
			},
		},
		{
			name: "sizes variable-width values by their length",
			statements: []string{
				blobs,
				`INSERT INTO dbo.blobs VALUES (1, 'abc', N'héllo', 0x010203)`,
			},
			table: "blobs",
			// 4 int, 3 varchar, 2 for each of the 5 nvarchar characters, 3 varbinary
			want: map[string]int64{"1": 20},
		},
		{
			name: "a null value adds no bytes",
			statements: []string{
				blobs,
				`INSERT INTO dbo.blobs VALUES (1, NULL, NULL, NULL)`,
			},
			table: "blobs",
			want:  map[string]int64{"1": 4},
		},
		{
			name:       "reads from its lower bound up to before its upper bound",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "2", Max: "4"},
			want:       map[string]int64{"2": 8, "3": 8},
		},
		{
			name:       "reads every row past the lower bound of the last chunk",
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
			name: "reads a table without a key by its physical location",
			statements: []string{
				`CREATE TABLE dbo.logs (id int)`,
				`INSERT INTO dbo.logs VALUES (1), (2)`,
			},
			table: "logs",
			want:  map[string]int64{"1": 4, "2": 4},
		},
		{
			name:       "fails on a filter it cannot parse",
			statements: items,
			table:      "items",
			filter:     "id >",
			wantErr:    "failed to parse filter during MSSQL chunk iteration",
		},
		{
			name:        "fails on an incremental cursor missing from the schema",
			statements:  items,
			table:       "items",
			cursorField: "missing",
			wantErr:     "failed to set threshold filter",
		},
		{
			name:       "fails when the transaction cannot begin",
			statements: items,
			table:      "items",
			canceled:   true,
			wantErr:    "failed to begin transaction",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, tc.statements...)
			stream, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: "dbo", Name: tc.table})
			require.NoError(t, err)
			configured := stream.Wrap(0)
			configured.StreamMetadata.ChunkColumn = tc.chunkColumn
			configured.StreamMetadata.Filter = tc.filter
			if tc.cursorField != "" {
				configured.StreamMetadata.SyncMode = types.INCREMENTAL
				configured.StreamMetadata.CursorField = tc.cursorField
			}
			m.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType})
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
