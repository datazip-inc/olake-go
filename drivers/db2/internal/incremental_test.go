package driver

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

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
