package driver

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/drivers/postgres/internal/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestPostgresGetStreamNames(t *testing.T) {
	testCases := []struct {
		name   string
		tables []string
		want   []types.StreamID
	}{
		{
			name: "lists the tables of the configured database",
			tables: []string{
				`CREATE TABLE users (id int PRIMARY KEY)`,
				`CREATE TABLE orders (id int PRIMARY KEY)`,
			},
			want: []types.StreamID{
				{Namespace: "public", Name: "users"},
				{Namespace: "public", Name: "orders"},
			},
		},
		{
			name: "a database without tables has no streams",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{config: testConfig(testhandler.New(t))}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			for _, table := range tc.tables {
				_, err := p.client.ExecContext(t.Context(), table)
				require.NoError(t, err)
			}

			got, err := p.GetStreamNames(t.Context())
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestPostgresProduceSchema(t *testing.T) {
	testCases := []struct {
		name       string
		statements []string
		table      string
		cdc        bool
		canceled   bool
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
				`CREATE TYPE mood AS ENUM ('calm', 'busy')`,
				`CREATE TABLE accounts (
					id int PRIMARY KEY,
					visits bigint NOT NULL,
					name text,
					active boolean,
					score double precision,
					ratio real,
					balance numeric(10,2),
					amount numeric,
					rounded numeric(5,-2),
					created_at timestamp,
					born date,
					payload jsonb,
					tags text[],
					state mood
				)`,
			},
			table: "accounts",
			wantColumns: map[string][]types.DataType{
				"id":      {types.Int32},
				"visits":  {types.Int64},
				"name":    {types.String, types.Null},
				"active":  {types.Bool, types.Null},
				"score":   {types.Float64, types.Null},
				"ratio":   {types.Float32, types.Null},
				"balance": {types.Decimal.Of(10, 2), types.Null},
				"amount":  {types.Float64, types.Null},
				// A negative scale rounds left of the point, so the values are whole numbers of 5+2 digits.
				"rounded":    {types.Decimal.Of(7, 0), types.Null},
				"created_at": {types.Timestamp, types.Null},
				"born":       {types.Timestamp, types.Null},
				"payload":    {types.String, types.Null},
				"tags":       {types.Array, types.Null},
				"state":      {types.String, types.Null},
			},
			wantPrimaryKey: []string{"id"},
			wantCursorFields: []string{
				"id",
				"visits",
				"name",
				"active",
				"score",
				"ratio",
				"balance",
				"amount",
				"rounded",
				"created_at",
				"born",
				"payload",
				"tags",
				"state",
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "lists every column of a composite primary key",
			statements: []string{
				`CREATE TABLE lines (tenant int, line int, note text, PRIMARY KEY (line, tenant))`,
			},
			table: "lines",
			wantColumns: map[string][]types.DataType{
				"tenant": {types.Int32},
				"line":   {types.Int32},
				"note":   {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"line", "tenant"},
			wantCursorFields: []string{"tenant", "line", "note"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the lsn column and the cdc sync modes",
			statements: []string{
				`CREATE TABLE events (id bigint PRIMARY KEY)`,
			},
			table: "events",
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"id":         {types.Int64},
				waljs.CDCLSN: {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"id"},
			wantCursorFields: []string{"id"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name:  "a table that does not exist has no columns",
			table: "ghost",
		},
		{
			name: "a canceled discover fails",
			statements: []string{
				`CREATE TABLE events (id bigint PRIMARY KEY)`,
			},
			table:    "events",
			canceled: true,
			wantErr:  "failed to produce schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{config: testConfig(testhandler.New(t))}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			p.CDCSupport = tc.cdc
			for _, statement := range tc.statements {
				_, err := p.client.ExecContext(t.Context(), statement)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := p.ProduceSchema(ctx, types.StreamID{Namespace: "public", Name: tc.table})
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

func TestPostgresSetup(t *testing.T) {
	testCases := []struct {
		name string
		// plugin is the output plugin of the replication slot the CDC config names.
		plugin      string
		wantErr     string
		wantCurrent string
	}{
		{
			name:        "accepts a pgoutput slot",
			plugin:      "pgoutput",
			wantCurrent: "exists",
		},
		{
			name:        "refuses a slot of another output plugin",
			plugin:      "test_decoding",
			wantErr:     "required CDC prerequisites not met: replication_slot",
			wantCurrent: "only pgoutput slots are supported, recreate the slot with pgoutput instead of test_decoding",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			// The slot is named after the test's database, so cleanup drops it with the database.
			require.NoError(t, postgrestest.Exec(t.Context(), config.Database,
				`CREATE TABLE users (id int PRIMARY KEY)`,
				`CREATE PUBLICATION olake_publication FOR TABLE users`,
				`SELECT pg_create_logical_replication_slot('`+config.Database+`', '`+tc.plugin+`')`))
			config.UpdateMethod = map[string]any{"replication_slot": config.Database, "publication": "olake_publication"}
			p := &Postgres{config: config}
			t.Cleanup(p.CloseConnection)

			err := p.Setup(t.Context())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			results := p.Prerequisites()
			i := slices.IndexFunc(results, func(r types.PrerequisiteResult) bool { return r.Name == "replication_slot" })
			require.NotEqual(t, -1, i, "Setup records the replication_slot check")
			assert.Equal(t, tc.wantCurrent, results[i].CurrentValue)
		})
	}
}
