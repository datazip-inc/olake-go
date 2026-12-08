package driver

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/mssql/internal/mssqltest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMSSQLProduceSchema(t *testing.T) {
	testCases := []struct {
		name       string
		statements []string
		table      string
		// cdc captures the table's changes and selects CDC in the config
		cdc      bool
		canceled bool
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns      map[string][]types.DataType
		wantPrimaryKey   []string
		wantCursorFields []string
		wantSyncModes    []types.SyncMode
		wantErr          string
	}{
		{
			name: "maps each column type and keeps nullable columns nullable",
			statements: []string{
				`CREATE TABLE dbo.accounts (
					id int PRIMARY KEY,
					visits bigint NOT NULL,
					tiny tinyint,
					name nvarchar(50),
					active bit,
					score float,
					ratio real,
					balance decimal(10,2),
					price money,
					fee smallmoney,
					created datetime,
					updated datetime2,
					zoned datetimeoffset,
					born date,
					alarm time,
					guid uniqueidentifier,
					blob varbinary(10),
					doc xml
				)`,
			},
			table: "accounts",
			wantColumns: map[string][]types.DataType{
				"id":      {types.Int32},
				"visits":  {types.Int64},
				"tiny":    {types.Int32, types.Null},
				"name":    {types.String, types.Null},
				"active":  {types.Bool, types.Null},
				"score":   {types.Float64, types.Null},
				"ratio":   {types.Float32, types.Null},
				"balance": {types.Decimal.Of(10, 2), types.Null},
				// money and smallmoney are fixed DECIMAL(19,4) and DECIMAL(10,4)
				"price":   {types.Decimal.Of(19, 4), types.Null},
				"fee":     {types.Decimal.Of(10, 4), types.Null},
				"created": {types.Timestamp, types.Null},
				"updated": {types.TimestampMicro, types.Null},
				"zoned":   {types.TimestampMicro, types.Null},
				"born":    {types.Timestamp, types.Null},
				"alarm":   {types.String, types.Null},
				"guid":    {types.String, types.Null},
				"blob":    {types.String, types.Null},
				"doc":     {types.String, types.Null},
			},
			wantPrimaryKey: []string{"id"},
			wantCursorFields: []string{
				"id",
				"visits",
				"tiny",
				"name",
				"active",
				"score",
				"ratio",
				"balance",
				"price",
				"fee",
				"created",
				"updated",
				"zoned",
				"born",
				"alarm",
				"guid",
				"blob",
				"doc",
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "lists every column of a composite primary key",
			statements: []string{
				`CREATE TABLE dbo.lines (order_id int, line int, note nvarchar(20), CONSTRAINT pk_lines PRIMARY KEY (order_id, line))`,
			},
			table: "lines",
			wantColumns: map[string][]types.DataType{
				"order_id": {types.Int32},
				"line":     {types.Int32},
				"note":     {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"order_id", "line"},
			wantCursorFields: []string{"order_id", "line", "note"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the lsn columns and the cdc sync modes",
			statements: []string{
				`CREATE TABLE dbo.events (id bigint PRIMARY KEY)`,
			},
			table: "events",
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"id":        {types.Int64},
				CDCStartLSN: {types.String, types.Null},
				CDCSeqVal:   {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"id"},
			wantCursorFields: []string{"id"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name: "a canceled discover fails",
			statements: []string{
				`CREATE TABLE dbo.events (id bigint PRIMARY KEY)`,
			},
			table:    "events",
			canceled: true,
			wantErr:  "failed to produce schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			for _, statement := range tc.statements {
				require.NoError(t, mssqltest.Exec(t.Context(), config.Database, statement))
			}
			if tc.cdc {
				require.NoError(t, mssqltest.EnableCDC(t.Context(), config.Database, tc.table))
				config.UpdateMethod = map[string]any{"type": "CDC"}
			}
			m := &MSSQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := m.ProduceSchema(ctx, types.StreamID{Namespace: "dbo", Name: tc.table})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, tc.wantPrimaryKey, stream.SourceDefinedPrimaryKey.Array())
			require.ElementsMatch(t, tc.wantCursorFields, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, tc.wantSyncModes, stream.SupportedSyncModes.Array())
		})
	}
}
