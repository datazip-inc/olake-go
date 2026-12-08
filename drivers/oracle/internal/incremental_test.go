package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oracleOrdersState is a state holding the given saved cursors for SALES.ORDERS.
func oracleOrdersState(cursors map[string]any) *types.State {
	state := &types.State{Type: types.StreamType, RWMutex: &sync.RWMutex{}}
	if len(cursors) > 0 {
		streamState := &types.StreamState{Stream: "ORDERS", Namespace: "SALES"}
		for field, value := range cursors {
			streamState.State.Store(field, value)
		}
		state.Streams = []*types.StreamState{streamState}
	}
	return state
}

// oracleCursorTypeClient answers the column type lookup jdbc's builders make for an Oracle cursor,
// so a test can build the SQL the driver should send.
func oracleCursorTypeClient(t *testing.T, dataType string) *sqlx.DB {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(".*").WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow(dataType))
	return sqlx.NewDb(db, "sqlmock")
}

// oracleSQLMockArgs turns the arguments a jdbc builder returns into what sqlmock expects.
func oracleSQLMockArgs(args []any) []driver.Value {
	values := make([]driver.Value, 0, len(args))
	for _, arg := range args {
		values = append(values, arg)
	}
	return values
}

// oracleOrdersCursorStream is SALES.ORDERS synced incrementally on the given cursor columns.
func oracleOrdersCursorStream(cursorType types.DataType, cursorField string, cursorColumns ...string) *types.ConfiguredStream {
	stream := types.NewStream("ORDERS", "SALES", nil)
	stream.UpsertField("ID", types.Int64, false, false)
	for _, column := range cursorColumns {
		stream.UpsertField(column, cursorType, true, false)
	}
	stream.SyncMode = types.INCREMENTAL
	stream.CursorField = cursorField
	return stream.Wrap(0)
}

func TestOracleStreamIncrementalChanges(t *testing.T) {
	stream := oracleOrdersCursorStream(types.Int64, "UPDATED", "UPDATED")
	savedCursor := map[string]any{"UPDATED": int64(10)}
	typeLookup := jdbc.OracleColumnDataTypeQuery("SALES", "ORDERS", "UPDATED")
	readErr := errors.New("ORA-03113: end-of-file on communication channel")
	incrementalQuery := func(t *testing.T) (string, []any) {
		query, args, err := jdbc.BuildIncrementalQuery(t.Context(), jdbc.DriverOptions{
			Driver: constants.Oracle,
			Stream: stream,
			State:  oracleOrdersState(savedCursor),
			Client: oracleCursorTypeClient(t, "NUMBER"),
		})
		require.NoError(t, err)
		return query, args
	}
	changedRows := func() *sqlmock.Rows {
		return sqlmock.NewRowsWithColumnDefinition(
			sqlmock.NewColumn("ID").OfType("NUMBER", int64(0)).WithPrecisionAndScale(10, 0),
			sqlmock.NewColumn("UPDATED").OfType("NUMBER", int64(0)).WithPrecisionAndScale(18, 0),
		).AddRow(int64(1), int64(11)).AddRow(int64(2), int64(12))
	}

	testCases := []struct {
		name        string
		expect      func(t *testing.T, mock sqlmock.Sqlmock)
		failProcess bool
		wantRecords []map[string]any
		wantErr     string
	}{
		{
			name: "rows past the saved cursor are read",
			expect: func(t *testing.T, mock sqlmock.Sqlmock) {
				query, args := incrementalQuery(t)
				mock.ExpectQuery(typeLookup).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnRows(changedRows())
			},
			wantRecords: []map[string]any{
				{"ID": int64(1), "UPDATED": int64(11)},
				{"ID": int64(2), "UPDATED": int64(12)},
			},
		},
		{
			name: "a failed cursor type lookup fails before any read",
			expect: func(_ *testing.T, mock sqlmock.Sqlmock) {
				mock.ExpectQuery(typeLookup).WillReturnError(readErr)
			},
			wantErr: "failed to build incremental condition",
		},
		{
			name: "a failed query fails the read",
			expect: func(t *testing.T, mock sqlmock.Sqlmock) {
				query, args := incrementalQuery(t)
				mock.ExpectQuery(typeLookup).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnError(readErr)
			},
			wantErr: "failed to execute incremental query",
		},
		{
			name: "a failed write stops the read at that record",
			expect: func(t *testing.T, mock sqlmock.Sqlmock) {
				query, args := incrementalQuery(t)
				mock.ExpectQuery(typeLookup).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnRows(changedRows())
			},
			failProcess: true,
			wantRecords: []map[string]any{
				{"ID": int64(1), "UPDATED": int64(11)},
			},
			wantErr: "process error",
		},
		{
			name: "a read error mid-stream fails the read",
			expect: func(t *testing.T, mock sqlmock.Sqlmock) {
				query, args := incrementalQuery(t)
				mock.ExpectQuery(typeLookup).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnRows(changedRows().RowError(1, readErr))
			},
			wantRecords: []map[string]any{
				{"ID": int64(1), "UPDATED": int64(11)},
			},
			wantErr: readErr.Error(),
		},
		{
			name: "a value its column's type cannot hold fails the read",
			expect: func(t *testing.T, mock sqlmock.Sqlmock) {
				query, args := incrementalQuery(t)
				mock.ExpectQuery(typeLookup).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow("NUMBER"))
				mock.ExpectQuery(query).WithArgs(oracleSQLMockArgs(args)...).WillReturnRows(sqlmock.NewRowsWithColumnDefinition(
					sqlmock.NewColumn("ID").OfType("NUMBER", int64(0)).WithPrecisionAndScale(10, 0),
					sqlmock.NewColumn("UPDATED").OfType("NUMBER", int64(0)).WithPrecisionAndScale(18, 0),
				).AddRow(int64(1), "not a number"))
			},
			wantErr: "failed to scan record",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockOracle(t)
			driver.state = oracleOrdersState(savedCursor)
			tc.expect(t, mock)

			var records []map[string]any
			err := driver.StreamIncrementalChanges(t.Context(), stream, func(_ context.Context, record map[string]any, _ int64) error {
				records = append(records, record)
				if tc.failProcess {
					return errors.New("writer closed")
				}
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

func TestOracleFetchMaxCursorValues(t *testing.T) {
	ist := time.FixedZone("IST", 5*60*60+30*60)
	// go-ora reads a max without the column's converter, so it carries the session's zone
	readMax := time.Date(2024, 1, 2, 3, 4, 5, 6000, ist)
	wallClockUTC := time.Date(2024, 1, 2, 3, 4, 5, 6000, time.UTC)
	table := jdbc.QuoteTable("SALES", "ORDERS", constants.Oracle)
	maxOf := func(columns ...string) string {
		quoted := make([]any, 0, len(columns))
		for _, column := range columns {
			quoted = append(quoted, jdbc.QuoteIdentifier(column, constants.Oracle))
		}
		if len(columns) == 1 {
			return fmt.Sprintf("SELECT MAX(%s) FROM %s", append(quoted, table)...)
		}
		return fmt.Sprintf("SELECT MAX(%s), MAX(%s) FROM %s", append(quoted, table)...)
	}
	typeOf := func(mock sqlmock.Sqlmock, column, dataType string) {
		mock.ExpectQuery(jdbc.OracleColumnDataTypeQuery("SALES", "ORDERS", column)).WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow(dataType))
	}
	lookupErr := errors.New("ORA-00942: table or view does not exist")

	testCases := []struct {
		name          string
		stream        *types.ConfiguredStream
		expect        func(mock sqlmock.Sqlmock)
		wantPrimary   any
		wantSecondary any
		wantErr       string
	}{
		{
			name:   "a TIMESTAMP max keeps its wall clock, as UTC",
			stream: oracleOrdersCursorStream(types.TimestampMicro, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(readMax))
				typeOf(mock, "UPDATED", "TIMESTAMP(6)")
			},
			wantPrimary: wallClockUTC,
		},
		{
			name:   "a TIMESTAMP WITH TIME ZONE max becomes the same instant in UTC",
			stream: oracleOrdersCursorStream(types.TimestampMicro, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(readMax))
				typeOf(mock, "UPDATED", "TIMESTAMP(6) WITH TIME ZONE")
			},
			wantPrimary: readMax.UTC(),
		},
		{
			name:   "a TIMESTAMP WITH LOCAL TIME ZONE max becomes the same instant in UTC",
			stream: oracleOrdersCursorStream(types.TimestampMicro, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(readMax))
				typeOf(mock, "UPDATED", "TIMESTAMP(6) WITH LOCAL TIME ZONE")
			},
			wantPrimary: readMax.UTC(),
		},
		{
			name:   "both cursors of a DATE pair keep their wall clock",
			stream: oracleOrdersCursorStream(types.TimestampMicro, "UPDATED:CREATED", "UPDATED", "CREATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED", "CREATED")).WillReturnRows(sqlmock.NewRows([]string{"max_updated", "max_created"}).AddRow(readMax, readMax))
				typeOf(mock, "UPDATED", "DATE")
				typeOf(mock, "CREATED", "DATE")
			},
			wantPrimary:   wallClockUTC,
			wantSecondary: wallClockUTC,
		},
		{
			name:   "a numeric max needs no type lookup",
			stream: oracleOrdersCursorStream(types.Int64, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(int64(42)))
			},
			wantPrimary: int64(42),
		},
		{
			name:   "a failed type lookup keeps the max as read",
			stream: oracleOrdersCursorStream(types.TimestampMicro, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(readMax))
				mock.ExpectQuery(jdbc.OracleColumnDataTypeQuery("SALES", "ORDERS", "UPDATED")).WillReturnError(lookupErr)
			},
			wantPrimary: readMax,
		},
		{
			name:   "a failed max query fails",
			stream: oracleOrdersCursorStream(types.Int64, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(maxOf("UPDATED")).WillReturnError(lookupErr)
			},
			wantErr: lookupErr.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockOracle(t)
			tc.expect(mock)

			primary, secondary, err := driver.FetchMaxCursorValues(t.Context(), tc.stream)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantPrimary, primary)
			assert.Equal(t, tc.wantSecondary, secondary)
		})
	}
}
