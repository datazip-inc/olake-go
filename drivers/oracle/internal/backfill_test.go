package driver

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"regexp"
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

// oracleTestTask stands in for the DBMS_PARALLEL_EXECUTE task name, which carries the clock.
const oracleTestTask = "chunk_SALES_ORDERS_TASK"

var oracleTaskName = regexp.MustCompile(`chunk_SALES_ORDERS_\d{14}\.\d{6}`)

// newStrictMockOracle fails the test on a query sent out of turn: plain sqlmock only returns that
// error to the driver, and a chunking fallback would hide it.
func newStrictMockOracle(t *testing.T) (*Oracle, sqlmock.Sqlmock) {
	t.Helper()
	strict := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		err := sqlmock.QueryMatcherEqual.Match(expectedSQL, oracleTaskName.ReplaceAllString(actualSQL, oracleTestTask))
		assert.NoError(t, err, "query sent out of turn")
		return err
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(strict))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return &Oracle{client: sqlx.NewDb(db, "sqlmock"), config: &Config{}}, mock
}

// oracleChunkTestDestination is the fake destination TestOracleGetOrSplitChunks builds its pool on.
const oracleChunkTestDestination types.DestinationType = "oracle_chunk_test"

// oracleChunkTestWriter only passes the pool's destination check; chunking writes nothing.
type oracleChunkTestWriter struct {
	destination.Writer
}

func (oracleChunkTestWriter) Check(context.Context) error { return nil }

func TestOracleGetOrSplitChunks(t *testing.T) {
	stream := types.NewStream("ORDERS", "SALES", nil).Wrap(0)
	statsQuery := jdbc.OracleTableRowStatsQuery()
	emptyQuery := jdbc.OracleEmptyCheckQuery(stream)
	permissionDenied := errors.New("ORA-01031: insufficient privileges")
	// a chunk holds one parquet file: of blocks for rowid chunks, of rows for the fallbacks
	blocksPerChunk := int64(math.Ceil(float64(constants.EffectiveParquetSize) / 8192))
	rowsPerChunk := int64(math.Ceil(float64(constants.EffectiveParquetSize) / 300))
	// three chunks' worth of rows, by the table's statistics
	approxRows := 2*rowsPerChunk + 1
	statsRows := func(rows int64) *sqlmock.Rows {
		return sqlmock.NewRows([]string{"num_rows", "avg_row_len"}).AddRow(rows, 300)
	}
	tableHasRows := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(emptyQuery).WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	}
	rowIDTaskFails := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.OracleBlockSizeQuery()).WillReturnRows(sqlmock.NewRows([]string{"block_size"}).AddRow(8192))
		mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnError(permissionDenied)
	}
	walkTable := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.OracleMinMaxRowIDQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow("AAA", "AAZ"))
		mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAA", rowsPerChunk)).WillReturnRows(sqlmock.NewRows([]string{"rowid", "row_count"}).AddRow("AAM", rowsPerChunk))
		mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAM", rowsPerChunk)).WillReturnRows(sqlmock.NewRows([]string{"rowid", "row_count"}).AddRow("AAZ", 7))
	}
	walkedChunks := []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: "AAM"}, {Min: "AAM", Max: nil}}

	testCases := []struct {
		name       string
		expect     func(mock sqlmock.Sqlmock)
		wantChunks []types.Chunk
		wantToSync int64
		wantErr    string
	}{
		{
			name: "DBMS_PARALLEL_EXECUTE chunks become rowid ranges that cover the table, and the task is dropped",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnRows(statsRows(1000))
				tableHasRows(mock)
				mock.ExpectQuery(jdbc.OracleBlockSizeQuery()).WillReturnRows(sqlmock.NewRows([]string{"block_size"}).AddRow(8192))
				mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(jdbc.OracleChunkCreationQuery(stream, blocksPerChunk, oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery(jdbc.OracleChunkRetrievalQuery(oracleTestTask)).WillReturnRows(sqlmock.NewRows([]string{"chunk_id", "start_rowid", "end_rowid"}).
					AddRow(1, "AAA", "AAB").
					AddRow(2, "AAC", "AAD"))
				mock.ExpectExec(jdbc.OracleChunkTaskCleanerQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
			},
			wantChunks: []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: "AAC"}, {Min: "AAC", Max: nil}},
			wantToSync: 1000,
		},
		{
			name: "an empty table has no chunks",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnRows(statsRows(0))
				mock.ExpectQuery(emptyQuery).WillReturnRows(sqlmock.NewRows([]string{"1"}))
			},
			wantChunks: []types.Chunk{},
		},
		{
			name: "a failed emptiness check fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnRows(statsRows(10))
				mock.ExpectQuery(emptyQuery).WillReturnError(permissionDenied)
			},
			wantToSync: 10,
			wantErr:    "failed to check for rows",
		},
		{
			name: "without rights to DBMS_PARALLEL_EXECUTE, sampled rowids set the boundaries",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnRows(statsRows(approxRows))
				tableHasRows(mock)
				rowIDTaskFails(mock)
				mock.ExpectQuery(jdbc.SampleBlockBoundaryQuery(stream, utils.ComputeSamplePercent(approxRows, 3))).WillReturnRows(sqlmock.NewRows([]string{"rowid"}).
					AddRow("AAA").AddRow("AAB").AddRow("AAC").AddRow("AAD").AddRow("AAE").AddRow("AAF"))
			},
			wantChunks: []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: "AAC"}, {Min: "AAC", Max: "AAE"}, {Min: "AAE", Max: nil}},
			wantToSync: approxRows,
		},
		{
			name: "a sample too small for the chunk count falls back to walking the table",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnRows(statsRows(approxRows))
				tableHasRows(mock)
				rowIDTaskFails(mock)
				mock.ExpectQuery(jdbc.SampleBlockBoundaryQuery(stream, utils.ComputeSamplePercent(approxRows, 3))).WillReturnRows(sqlmock.NewRows([]string{"rowid"}).AddRow("AAA"))
				walkTable(mock)
			},
			wantChunks: walkedChunks,
			wantToSync: approxRows,
		},
		{
			name: "without table statistics the table is walked in parquet-sized row ranges",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnError(sql.ErrNoRows)
				tableHasRows(mock)
				rowIDTaskFails(mock)
				walkTable(mock)
			},
			wantChunks: walkedChunks,
		},
		{
			name: "a walk whose full chunk ends at the max rowid stops there, open-ended",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnError(sql.ErrNoRows)
				tableHasRows(mock)
				rowIDTaskFails(mock)
				mock.ExpectQuery(jdbc.OracleMinMaxRowIDQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow("AAA", "AAZ"))
				mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAA", rowsPerChunk)).WillReturnRows(sqlmock.NewRows([]string{"rowid", "row_count"}).AddRow("AAZ", rowsPerChunk))
			},
			wantChunks: []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: nil}},
		},
		{
			name: "a failed chunk creation drops the task and falls back",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnError(sql.ErrNoRows)
				tableHasRows(mock)
				mock.ExpectQuery(jdbc.OracleBlockSizeQuery()).WillReturnError(permissionDenied)
				mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(jdbc.OracleChunkCreationQuery(stream, blocksPerChunk, oracleTestTask)).WillReturnError(permissionDenied)
				mock.ExpectExec(jdbc.OracleChunkTaskCleanerQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
				walkTable(mock)
			},
			wantChunks: walkedChunks,
		},
		{
			name: "a failed table walk fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(statsQuery).WithArgs("SALES", "ORDERS").WillReturnError(sql.ErrNoRows)
				tableHasRows(mock)
				rowIDTaskFails(mock)
				mock.ExpectQuery(jdbc.OracleMinMaxRowIDQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow("AAA", "AAZ"))
				mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAA", rowsPerChunk)).WillReturnError(permissionDenied)
			},
			wantErr: "failed to get next row id",
		},
	}

	destination.RegisteredWriters[oracleChunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return oracleChunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, oracleChunkTestDestination) })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockOracle(t)
			tc.expect(mock)
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: oracleChunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := driver.GetOrSplitChunks(t.Context(), pool, stream)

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

func TestOracleChunkIterator(t *testing.T) {
	ist := time.FixedZone("IST", 5*60*60+30*60)
	fullRefresh := types.NewStream("ORDERS", "SALES", nil).Wrap(0)
	incremental := types.NewStream("ORDERS", "SALES", nil)
	incremental.UpsertField("ID", types.Int64, false, false)
	incremental.UpsertField("UPDATED", types.Int64, true, false)
	incremental.SyncMode = types.INCREMENTAL
	incremental.CursorField = "UPDATED"
	chunk := types.Chunk{Min: "AAA", Max: "AAC"}
	savedCursor := map[string]any{"UPDATED": int64(10)}
	readErr := errors.New("ORA-03113: end-of-file on communication channel")
	orderColumns := func() *sqlmock.Rows {
		return sqlmock.NewRowsWithColumnDefinition(
			sqlmock.NewColumn("ID").OfType("NUMBER", int64(0)).WithPrecisionAndScale(10, 0),
			sqlmock.NewColumn("CREATED").OfType("DATE", time.Time{}),
			sqlmock.NewColumn("NOTE").OfType("VARCHAR2", ""),
		)
	}

	testCases := []struct {
		name   string
		stream *types.ConfiguredStream
		chunk  types.Chunk
		// cursors are the cursors saved when the backfill started
		cursors     map[string]any
		expect      func(mock sqlmock.Sqlmock)
		wantRecords []map[string]any
		wantErr     string
	}{
		{
			name:   "a full refresh chunk reads its rowid range and keeps DATE values' wall clock",
			stream: fullRefresh,
			chunk:  chunk,
			expect: func(mock sqlmock.Sqlmock) {
				query, err := jdbc.OracleChunkScanQuery(fullRefresh, chunk, "")
				require.NoError(t, err)
				mock.ExpectBegin()
				mock.ExpectQuery(query).WillReturnRows(orderColumns().
					AddRow(int64(1), time.Date(2024, 1, 2, 3, 4, 5, 0, ist), "first").
					AddRow(int64(2), nil, "second"))
				mock.ExpectRollback()
			},
			wantRecords: []map[string]any{
				{"ID": int64(1), "CREATED": time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC), "NOTE": "first"},
				{"ID": int64(2), "CREATED": nil, "NOTE": "second"},
			},
		},
		{
			name:    "an incremental chunk reads only rows at or below the cursor saved before the backfill",
			stream:  incremental.Wrap(0),
			chunk:   types.Chunk{Min: "AAC", Max: nil},
			cursors: savedCursor,
			expect: func(mock sqlmock.Sqlmock) {
				threshold, args, err := jdbc.ThresholdFilter(t.Context(), jdbc.DriverOptions{
					Driver: constants.Oracle,
					Stream: incremental.Wrap(0),
					State:  oracleOrdersState(savedCursor),
					Client: oracleCursorTypeClient(t, "NUMBER"),
				})
				require.NoError(t, err)
				query, err := jdbc.OracleChunkScanQuery(fullRefresh, types.Chunk{Min: "AAC", Max: nil}, threshold)
				require.NoError(t, err)
				mock.ExpectQuery(jdbc.OracleColumnDataTypeQuery("SALES", "ORDERS", "UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectBegin()
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnRows(orderColumns().AddRow(int64(3), nil, "third"))
				mock.ExpectRollback()
			},
			wantRecords: []map[string]any{
				{"ID": int64(3), "CREATED": nil, "NOTE": "third"},
			},
		},
		{
			name:   "a chunk without bounds is refused",
			stream: fullRefresh,
			chunk:  types.Chunk{},
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectRollback()
			},
			wantErr: "failed to build chunk scan query",
		},
		{
			name:   "a failed transaction start fails the chunk",
			stream: fullRefresh,
			chunk:  chunk,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin().WillReturnError(readErr)
			},
			wantErr: "failed to begin transaction",
		},
		{
			name:   "a read error mid-chunk fails the chunk",
			stream: fullRefresh,
			chunk:  chunk,
			expect: func(mock sqlmock.Sqlmock) {
				query, err := jdbc.OracleChunkScanQuery(fullRefresh, chunk, "")
				require.NoError(t, err)
				mock.ExpectBegin()
				mock.ExpectQuery(query).WillReturnRows(orderColumns().
					AddRow(int64(1), nil, "first").
					AddRow(int64(2), nil, "second").
					RowError(1, readErr))
				mock.ExpectRollback()
			},
			wantRecords: []map[string]any{
				{"ID": int64(1), "CREATED": nil, "NOTE": "first"},
			},
			wantErr: readErr.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockOracle(t)
			driver.state = oracleOrdersState(tc.cursors)
			tc.expect(mock)

			var records []map[string]any
			err := driver.ChunkIterator(t.Context(), tc.stream, tc.chunk, func(_ context.Context, record map[string]any, _ int64) error {
				records = append(records, record)
				return nil
			})

			assert.Equal(t, tc.wantRecords, records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
