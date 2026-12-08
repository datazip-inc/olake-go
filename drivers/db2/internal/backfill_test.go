package driver

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newStrictMockDB2 fails the test on a query sent out of turn: plain sqlmock only returns that
// error to the driver, which can read it as the end of the table.
func newStrictMockDB2(t *testing.T) (*DB2, sqlmock.Sqlmock) {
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
	return &DB2{client: sqlx.NewDb(db, "sqlmock"), config: &Config{Database: "TESTDB"}}, mock
}

// db2ChunkTestDestination is the fake destination TestDB2GetOrSplitChunks builds its pool on.
const db2ChunkTestDestination types.DestinationType = "db2_chunk_test"

// db2ChunkTestWriter only passes the pool's destination check; chunking writes nothing.
type db2ChunkTestWriter struct {
	destination.Writer
}

func (db2ChunkTestWriter) Check(context.Context) error { return nil }

func TestDB2GetOrSplitChunks(t *testing.T) {
	ordersStream := func(primaryKeys ...string) *types.ConfiguredStream {
		stream := types.NewStream("ORDERS", "SALES", nil)
		for _, key := range primaryKeys {
			stream.WithPrimaryKey(key)
		}
		return stream.Wrap(0)
	}
	byID := ordersStream("ID")
	byIDAndRegion := ordersStream("REGION", "ID")
	byChunkColumn := ordersStream("ID")
	byChunkColumn.StreamMetadata.ChunkColumn = "SEQ"
	withoutKey := ordersStream()
	// a chunk holds one parquet file: of rows for key ranges, of pages for RID ranges
	rowsPerChunk := int64(math.Ceil(float64(constants.EffectiveParquetSize) / 300))
	pagesPerChunk := int64(math.Ceil(float64(constants.EffectiveParquetSize) / 4096))
	statsErr := errors.New("SQL0551N: the user does not have the privilege")
	rowCount := func(mock sqlmock.Sqlmock, stream types.StreamInterface, rows int64) {
		mock.ExpectQuery(jdbc.DB2ApproxRowCountQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"card"}).AddRow(rows))
	}
	avgRowSize := func(mock sqlmock.Sqlmock, stream types.StreamInterface) {
		mock.ExpectQuery(jdbc.DB2AvgRowSizeQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"avg_row_size"}).AddRow(300))
	}
	nextChunkEnd := func(mock sqlmock.Sqlmock, stream types.StreamInterface, columns []string, after []any, next any) {
		query := jdbc.DB2NextChunkEndQuery(stream, columns, rowsPerChunk)
		rows := sqlmock.NewRows([]string{"key_str"})
		if next != nil {
			rows.AddRow(next)
		}
		mock.ExpectQuery(query).WithArgs(db2SQLMockArgs(after)...).WillReturnRows(rows)
	}

	testCases := []struct {
		name       string
		stream     *types.ConfiguredStream
		expect     func(mock sqlmock.Sqlmock)
		wantChunks []types.Chunk
		wantToSync int64
		wantErr    string
	}{
		{
			name:   "a primary key splits the table into key ranges of one parquet file each",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, 1000)
				avgRowSize(mock, byID)
				mock.ExpectQuery(jdbc.DB2MinMaxPKQuery(byID, []string{"ID"})).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(int64(1), int64(900)))
				nextChunkEnd(mock, byID, []string{"ID"}, []any{"1"}, int64(400))
				nextChunkEnd(mock, byID, []string{"ID"}, []any{"400"}, int64(800))
				nextChunkEnd(mock, byID, []string{"ID"}, []any{"800"}, nil)
			},
			wantChunks: []types.Chunk{
				{Min: nil, Max: "1"},
				{Min: "1", Max: "400"},
				{Min: "400", Max: "800"},
				{Min: "800", Max: nil},
			},
			wantToSync: 1000,
		},
		{
			name:   "a composite key passes every key part of the last boundary to the next",
			stream: byIDAndRegion,
			expect: func(mock sqlmock.Sqlmock) {
				columns := []string{"ID", "REGION"}
				rowCount(mock, byIDAndRegion, 1000)
				avgRowSize(mock, byIDAndRegion)
				mock.ExpectQuery(jdbc.DB2MinMaxPKQuery(byIDAndRegion, columns)).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow("1,EU", "9,US"))
				nextChunkEnd(mock, byIDAndRegion, columns, []any{"1", "1", "EU"}, "5,AP")
				nextChunkEnd(mock, byIDAndRegion, columns, []any{"5", "5", "AP"}, nil)
			},
			wantChunks: []types.Chunk{
				{Min: nil, Max: "1,EU"},
				{Min: "1,EU", Max: "5,AP"},
				{Min: "5,AP", Max: nil},
			},
			wantToSync: 1000,
		},
		{
			name:   "a chunk column takes the place of the primary key",
			stream: byChunkColumn,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byChunkColumn, 1000)
				avgRowSize(mock, byChunkColumn)
				mock.ExpectQuery(jdbc.DB2MinMaxPKQuery(byChunkColumn, []string{"SEQ"})).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(int64(10), int64(20)))
				nextChunkEnd(mock, byChunkColumn, []string{"SEQ"}, []any{"10"}, nil)
			},
			wantChunks: []types.Chunk{
				{Min: nil, Max: "10"},
				{Min: "10", Max: nil},
			},
			wantToSync: 1000,
		},
		{
			name:   "a keyed table emptied since its statistics has no chunks",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, 1000)
				avgRowSize(mock, byID)
				mock.ExpectQuery(jdbc.DB2MinMaxPKQuery(byID, []string{"ID"})).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(nil, nil))
			},
			wantChunks: []types.Chunk{},
			wantToSync: 1000,
		},
		{
			name:   "a table without a key splits into RID ranges sized by its pages",
			stream: withoutKey,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, withoutKey, 1000)
				mock.ExpectQuery(jdbc.DB2MinMaxRidQuery(withoutKey)).WillReturnRows(sqlmock.NewRows([]string{"min_rid", "max_rid"}).AddRow(int64(0), int64(100)))
				mock.ExpectQuery(jdbc.DB2PageStatsQuery(withoutKey)).WillReturnRows(sqlmock.NewRows([]string{"pagesize", "npages"}).AddRow(int64(4096), 3*pagesPerChunk))
			},
			wantChunks: []types.Chunk{
				{Min: int64(0), Max: int64(34)},
				{Min: int64(34), Max: int64(68)},
				{Min: int64(68), Max: int64(101)},
			},
			wantToSync: 1000,
		},
		{
			name:   "an empty table has no chunks",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, 0)
				mock.ExpectQuery(jdbc.DB2TableStatsExistQuery(byID)).WillReturnRows(sqlmock.NewRows([]string{"has_rows"}).AddRow(false))
			},
			wantChunks: []types.Chunk{},
		},
		{
			name:   "a table with rows but no statistics asks for RUNSTATS",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, -1)
				mock.ExpectQuery(jdbc.DB2TableStatsExistQuery(byID)).WillReturnRows(sqlmock.NewRows([]string{"has_rows"}).AddRow(true))
			},
			wantErr: "RUNSTATS ON TABLE SALES.ORDERS",
		},
		{
			name:   "a failed row count fails the split",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2ApproxRowCountQuery(byID)).WillReturnError(statsErr)
			},
			wantErr: "failed to get approx row count",
		},
		{
			name:   "a failed key range read fails the split",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, 1000)
				avgRowSize(mock, byID)
				mock.ExpectQuery(jdbc.DB2MinMaxPKQuery(byID, []string{"ID"})).WillReturnError(statsErr)
			},
			wantToSync: 1000,
			wantErr:    "failed to get table extremes",
		},
		{
			name:   "failed page statistics fail the split",
			stream: withoutKey,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, withoutKey, 1000)
				mock.ExpectQuery(jdbc.DB2MinMaxRidQuery(withoutKey)).WillReturnRows(sqlmock.NewRows([]string{"min_rid", "max_rid"}).AddRow(int64(0), int64(100)))
				mock.ExpectQuery(jdbc.DB2PageStatsQuery(withoutKey)).WillReturnError(statsErr)
			},
			wantToSync: 1000,
			wantErr:    "failed to get the page size and number of pages",
		},
	}

	destination.RegisteredWriters[db2ChunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return db2ChunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, db2ChunkTestDestination) })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockDB2(t)
			tc.expect(mock)
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: db2ChunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := driver.GetOrSplitChunks(t.Context(), pool, tc.stream)

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantChunks, chunks.Array())
		})
	}
}
