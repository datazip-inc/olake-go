package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// db2SQLMockArgs turns query arguments into what sqlmock expects.
func db2SQLMockArgs(args []any) []driver.Value {
	values := make([]driver.Value, 0, len(args))
	for _, arg := range args {
		values = append(values, arg)
	}
	return values
}

func TestDB2StreamIncrementalChanges(t *testing.T) {
	orders := []string{
		`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL PRIMARY KEY, UPDATED INTEGER, CREATED INTEGER, UPDATED_AT TIMESTAMP)`,
		`INSERT INTO "%[1]s".ORDERS VALUES
			(1, 10, 1, '2023-12-31-23.59.59.999999'), (2, 30, 2, '2024-01-01-10.00.00.000000'),
			(3, NULL, 5, '2024-01-01-10.00.00.000001'), (4, NULL, 1, NULL)`,
	}
	// order is a row as the read hands it over: INTEGER counts 4 bytes, TIMESTAMP 10, NULL nothing
	order := func(id int32, updated, created, updatedAt any) db2ReadRow {
		bytes := int64(4)
		for _, value := range []any{updated, created} {
			if value != nil {
				bytes += 4
			}
		}
		if updatedAt != nil {
			bytes += 10
		}
		return db2ReadRow{
			Record: map[string]any{"ID": id, "UPDATED": updated, "CREATED": created, "UPDATED_AT": updatedAt},
			Bytes:  bytes,
		}
	}
	errStop := errors.New("destination refused the record")

	testCases := []struct {
		name        string
		cursorField string
		// cursor is the state the last sync saved
		cursor   map[string]any
		stopWith error
		wantRows []db2ReadRow
		wantErr  string
	}{
		{
			name:        "only rows past the saved cursor are read",
			cursorField: "UPDATED",
			cursor:      map[string]any{"UPDATED": 20},
			wantRows: []db2ReadRow{
				order(2, int32(30), int32(2), time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)),
			},
		},
		{
			name:        "rows without a primary cursor are read past the secondary one",
			cursorField: "UPDATED:CREATED",
			cursor:      map[string]any{"UPDATED": 20, "CREATED": 3},
			wantRows: []db2ReadRow{
				order(2, int32(30), int32(2), time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)),
				order(3, nil, int32(5), time.Date(2024, 1, 1, 10, 0, 0, 1000, time.UTC)),
			},
		},
		{
			name:        "a timestamp cursor compares to the microsecond",
			cursorField: "UPDATED_AT",
			cursor:      map[string]any{"UPDATED_AT": "2024-01-01T10:00:00Z"},
			wantRows: []db2ReadRow{
				order(3, nil, int32(5), time.Date(2024, 1, 1, 10, 0, 0, 1000, time.UTC)),
			},
		},
		{
			name:        "a record the handler refuses stops the read with its error",
			cursorField: "UPDATED",
			cursor:      map[string]any{"UPDATED": 0},
			stopWith:    errStop,
			wantErr:     errStop.Error(),
		},
		{
			name:        "a cursor the schema lacks fails to build the query",
			cursorField: "MISSING",
			cursor:      map[string]any{"MISSING": 20},
			wantErr:     "failed to build incremental query",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, schema := testDB2(t)
			execInSchema(t, driver, schema, orders...)
			discovered, err := driver.ProduceSchema(t.Context(), types.StreamID{Namespace: schema, Name: "ORDERS"})
			require.NoError(t, err)
			discovered.SyncMode = types.INCREMENTAL
			discovered.CursorField = tc.cursorField
			driver.SetupState(db2CursorState(schema, "ORDERS", tc.cursor))

			var rows []db2ReadRow
			err = driver.StreamIncrementalChanges(t.Context(), discovered.Wrap(0), func(_ context.Context, record map[string]any, bytes int64) error {
				if tc.stopWith != nil {
					return tc.stopWith
				}
				rows = append(rows, db2ReadRow{Record: record, Bytes: bytes})
				return nil
			})

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantRows, rows)
		})
	}
}

func TestDB2FetchMaxCursorValues(t *testing.T) {
	cursorStream := func(cursorType types.DataType, cursorField string, cursorColumns ...string) *types.ConfiguredStream {
		stream := types.NewStream("ORDERS", "SALES", nil)
		for _, column := range cursorColumns {
			stream.UpsertField(column, cursorType, true, false)
		}
		stream.SyncMode = types.INCREMENTAL
		stream.CursorField = cursorField
		return stream.Wrap(0)
	}
	table := jdbc.QuoteTable("SALES", "ORDERS", constants.DB2)
	updated := jdbc.QuoteIdentifier("UPDATED", constants.DB2)
	created := jdbc.QuoteIdentifier("CREATED", constants.DB2)
	maxQueryErr := errors.New("SQL0204N: SALES.ORDERS is an undefined name")

	testCases := []struct {
		name          string
		stream        *types.ConfiguredStream
		expect        func(mock sqlmock.Sqlmock)
		wantPrimary   any
		wantSecondary any
		wantErr       string
	}{
		{
			name:   "a numeric max is returned as read",
			stream: cursorStream(types.Int64, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(fmt.Sprintf("SELECT MAX(%s) FROM %s", updated, table)).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(int64(42)))
			},
			wantPrimary: int64(42),
		},
		{
			name:   "both cursors' maxima are read in one query, text read as bytes becomes a string",
			stream: cursorStream(types.String, "UPDATED:CREATED", "UPDATED", "CREATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(fmt.Sprintf("SELECT MAX(%s), MAX(%s) FROM %s", updated, created, table)).
					WillReturnRows(sqlmock.NewRows([]string{"max_updated", "max_created"}).AddRow([]byte("2024-02-01"), []byte("2024-01-01")))
			},
			wantPrimary:   "2024-02-01",
			wantSecondary: "2024-01-01",
		},
		{
			name:   "a failed max query fails",
			stream: cursorStream(types.Int64, "UPDATED", "UPDATED"),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(fmt.Sprintf("SELECT MAX(%s) FROM %s", updated, table)).WillReturnError(maxQueryErr)
			},
			wantErr: maxQueryErr.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockDB2(t)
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
