package driver

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB2GetStreamNames(t *testing.T) {
	listingErr := errors.New("SQL30081N: a communication error has been detected")
	tables := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"table_schema", "table_name"}).
			AddRow("SALES", "ORDERS").
			AddRow("HR", "EMPLOYEES")
	}

	testCases := []struct {
		name        string
		expect      func(mock sqlmock.Sqlmock)
		wantStreams []types.StreamID
		wantErr     string
	}{
		{
			name: "every table becomes a stream in its schema's namespace",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2DiscoveryQuery()).WillReturnRows(tables())
			},
			wantStreams: []types.StreamID{
				{Namespace: "SALES", Name: "ORDERS"},
				{Namespace: "HR", Name: "EMPLOYEES"},
			},
		},
		{
			name: "a failed listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2DiscoveryQuery()).WillReturnError(listingErr)
			},
			wantErr: "failed to list tables",
		},
		{
			name: "a read error mid-listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2DiscoveryQuery()).WillReturnRows(tables().RowError(1, listingErr))
			},
			wantErr: "error iterating over table rows",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockDB2(t)
			tc.expect(mock)

			streams, err := driver.GetStreamNames(t.Context())

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantStreams, streams)
		})
	}
}

func TestDB2ProduceSchema(t *testing.T) {
	streamID := types.StreamID{Namespace: "SALES", Name: "ORDERS"}
	columnFields := []string{"colname", "typename", "length", "scale", "nulls", "pk_column"}
	columnsErr := errors.New("SQL30081N: a communication error has been detected")
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	testCases := []struct {
		name   string
		ctx    context.Context
		expect func(mock sqlmock.Sqlmock)
		// wantFields adds the columns the stream should have, each with its OLake type
		wantFields      func(want *types.Stream)
		wantPrimaryKeys []string
		wantErr         string
		wantCause       error
	}{
		{
			name: "columns map to OLake types, DECIMAL keeps its precision and scale, unknown types become strings",
			ctx:  t.Context(),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2TableSchemaAndPrimaryKeysQuery()).WithArgs("SALES", "ORDERS").WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "INTEGER", 4, 0, "N", "ID").
					AddRow("AMOUNT", "DECIMAL", 10, 2, "Y", nil).
					AddRow("NOTE", "VARCHAR", 100, 0, "Y", nil).
					AddRow("SHAPE", "ST_GEOMETRY", nil, nil, "N", nil))
			},
			wantFields: func(want *types.Stream) {
				want.UpsertField("ID", types.Int32, false, false)
				want.UpsertField("AMOUNT", types.NumericOf(10, 2), true, false)
				want.UpsertField("NOTE", types.String, true, false)
				want.UpsertField("SHAPE", types.String, false, false)
			},
			wantPrimaryKeys: []string{"ID"},
		},
		{
			// a connection lost mid-read must fail the schema, not return the columns read so far
			name: "a row error while reading columns fails the schema",
			ctx:  t.Context(),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2TableSchemaAndPrimaryKeysQuery()).WithArgs("SALES", "ORDERS").WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "INTEGER", 4, 0, "N", "ID").
					AddRow("NOTE", "VARCHAR", 100, 0, "Y", nil).
					RowError(1, columnsErr))
			},
			wantErr:   "failed to process table[SALES.ORDERS]",
			wantCause: columnsErr,
		},
		{
			name: "a failed column query fails the schema",
			ctx:  t.Context(),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2TableSchemaAndPrimaryKeysQuery()).WithArgs("SALES", "ORDERS").WillReturnError(columnsErr)
			},
			wantErr:   "failed to query column metadata",
			wantCause: columnsErr,
		},
		{
			name:      "a canceled discover reports the cancellation",
			ctx:       canceled,
			expect:    func(sqlmock.Sqlmock) {},
			wantErr:   "failed to produce schema",
			wantCause: context.Canceled,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockDB2(t)
			tc.expect(mock)

			stream, err := driver.ProduceSchema(tc.ctx, streamID)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorIs(t, err, tc.wantCause)
				assert.Nil(t, stream)
				return
			}
			require.NoError(t, err)
			want := types.NewStream(streamID.Name, streamID.Namespace, &driver.config.Database)
			tc.wantFields(want)
			wantSchema, err := json.Marshal(want.Schema)
			require.NoError(t, err)
			schema, err := json.Marshal(stream.Schema)
			require.NoError(t, err)
			assert.JSONEq(t, string(wantSchema), string(schema))
			assert.ElementsMatch(t, tc.wantPrimaryKeys, stream.SourceDefinedPrimaryKey.Array())
			assert.ElementsMatch(t, []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL}, stream.SupportedSyncModes.Array(), "db2 has no CDC")
			assert.Equal(t, want.DestinationDatabase, stream.DestinationDatabase, "the configured database names the destination")
		})
	}
}
