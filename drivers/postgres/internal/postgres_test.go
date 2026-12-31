package driver

import (
	"bytes"
	"context"
	"encoding/hex"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/drivers/postgres/internal/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/datazip-inc/olake/utils/typeutils"
)

func TestPostgresGetStreamNames(t *testing.T) {
	testCases := []struct {
		name   string
		tables []string
		// schemas limits discovery to these schemas.
		schemas  []string
		canceled bool
		want     []types.StreamID
		wantErr  string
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
		{
			name: "lists only the tables of the configured schemas",
			tables: []string{
				`CREATE SCHEMA sales`,
				`CREATE TABLE sales.orders (id int PRIMARY KEY)`,
				`CREATE TABLE users (id int PRIMARY KEY)`,
			},
			schemas: []string{"sales"},
			want: []types.StreamID{
				{Namespace: "sales", Name: "orders"},
			},
		},
		{
			name:     "fails when the server cannot be asked",
			canceled: true,
			wantErr:  "failed to retrieve table names",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			config.Schemas = tc.schemas
			p := &Postgres{config: config}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			for _, table := range tc.tables {
				_, err := p.client.ExecContext(t.Context(), table)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got, err := p.GetStreamNames(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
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
					state mood,
					photo bytea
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
				"photo":      {types.Binary, types.Null},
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
				"state", "photo",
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
		// slot creates this test's replication slot and a publication of its users table.
		slot bool
		// configure changes the config that reaches this test's own database.
		configure func(config *Config)
		wantCDC   bool
		// wantInitialWaitTime is the CDC wait, in seconds, Setup settles on.
		wantInitialWaitTime int
		wantErr             string
	}{
		{
			name:      "connects for standard replication without cdc",
			configure: func(*Config) {},
		},
		{
			name: "an ssh bastion tunnels the connection",
			configure: func(config *Config) {
				config.SSHConfig = sshtest.Bastion(t)
				config.Host = sshtest.PrivateIP
			},
		},
		{
			// Nothing listens on port 1, so the bastion refuses the connection.
			name: "fails when the ssh bastion refuses the connection",
			configure: func(config *Config) {
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
			},
			wantErr: "failed to setup SSH connection",
		},
		{
			name: "a cdc wait below the minimum falls back to the default",
			slot: true,
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"replication_slot": config.Database, "publication": "olake_publication", "initial_wait_time": 1}
			},
			wantCDC:             true,
			wantInitialWaitTime: defaultCDCInitialWaitTime,
		},
		{
			name: "fails on a cdc config it cannot read",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"replication_slot": config.Database, "initial_wait_time": "soon"}
			},
			wantErr: "CDC.InitialWaitTime",
		},
		{
			name: "selecting cdc on a replication slot that does not exist fails",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"replication_slot": config.Database}
			},
			wantErr: "required CDC prerequisites not met",
		},
		{
			name: "fails on a config without a host",
			configure: func(config *Config) {
				config.Host = ""
			},
			wantErr: "failed to validate config",
		},
		{
			name: "fails on a server CA it cannot parse",
			configure: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeVerifyCA, ServerCA: "not a certificate"}
			},
			wantErr: "failed to build tls config",
		},
		{
			name: "fails to reach a server without tls when tls is required",
			configure: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
			},
			wantErr: "failed to ping database",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			if tc.slot {
				// Named after the test's database, so cleanup drops the slot with it.
				require.NoError(t, postgrestest.Exec(t.Context(), config.Database,
					`CREATE TABLE users (id int PRIMARY KEY)`,
					`CREATE PUBLICATION olake_publication FOR TABLE users`,
					`SELECT pg_create_logical_replication_slot('`+config.Database+`', 'pgoutput')`))
			}
			tc.configure(config)
			p := &Postgres{config: config}
			t.Cleanup(p.CloseConnection)

			err := p.Setup(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantCDC, p.CDCSupported())
			require.Equal(t, tc.wantInitialWaitTime, p.cdcConfig.InitialWaitTime)
		})
	}
}

func TestPostgresStateType(t *testing.T) {
	testCases := []struct {
		name string
		want types.StateType
	}{
		{
			name: "keeps one global state for the change stream of every table",
			want: types.GlobalType,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Postgres{}).StateType())
		})
	}
}

func TestPostgresGetConfigRef(t *testing.T) {
	testCases := []struct {
		name string
		want *Config
	}{
		{
			name: "hands out the empty config the driver reads its settings from",
			want: &Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{config: &Config{Host: "stale"}}
			got := p.GetConfigRef()
			require.Equal(t, tc.want, got)
			require.Same(t, p.config, got)
		})
	}
}

func TestPostgresSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "describes the fields of the config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Postgres{}).Spec())
		})
	}
}

func TestPostgresMaxConnections(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "opens as many connections as max_threads allows",
			config: &Config{
				MaxThreads: 4,
			},
			want: 4,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Postgres{config: tc.config}).MaxConnections())
		})
	}
}

func TestPostgresMaxRetries(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "retries as often as retry_count allows",
			config: &Config{
				RetryCount: 2,
			},
			want: 2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Postgres{config: tc.config}).MaxRetries())
		})
	}
}

func TestPostgresDataTypeConverter(t *testing.T) {
	large := bytes.Repeat([]byte{0x00, 0xff, 'a', '\\'}, 1<<18)
	testCases := []struct {
		name string
		// stateVersion is the state the sync loads, 0 being a sync that starts without one.
		stateVersion int
		columnType   string
		value        any
		want         any
		wantErr      string
	}{
		// The full load and the incremental sync scan a bytea as bytes.
		{name: "scanned bytes", columnType: "BYTEA", value: []byte{0x89, 'P', 'N', 'G', 0xff}, want: []byte{0x89, 'P', 'N', 'G', 0xff}},
		{name: "scanned empty bytes", columnType: "BYTEA", value: []byte{}, want: []byte{}},
		{name: "scanned bytes that spell the hex form", columnType: "BYTEA", value: []byte(`\x61`), want: []byte(`\x61`)},
		// Change sync gets a bytea in the text form the server's bytea_output selects.
		{name: "hex text", columnType: "bytea", value: `\x89504e47ff`, want: []byte{0x89, 'P', 'N', 'G', 0xff}},
		{name: "empty hex text", columnType: "bytea", value: `\x`, want: []byte{}},
		{name: "large hex text", columnType: "bytea", value: `\x` + hex.EncodeToString(large), want: large},
		{name: "escape text", columnType: "bytea", value: `\211PNG\377\000`, want: []byte{0x89, 'P', 'N', 'G', 0xff, 0x00}},
		{name: "escape text of a backslash before an x", columnType: "bytea", value: `\\x61`, want: []byte(`\x61`)},
		{name: "empty escape text", columnType: "bytea", value: "", want: []byte{}},
		{name: "odd hex text", columnType: "bytea", value: `\x895`, wantErr: "failed to decode bytea hex text"},
		{name: "escape text cut short", columnType: "bytea", value: `ab\37`, wantErr: "invalid bytea escape sequence at byte 2"},
		{name: "null", columnType: "bytea", value: nil, wantErr: typeutils.ErrNullValue.Error()},
		{name: "text column that spells the hex form", columnType: "text", value: `\x6162`, want: `\x6162`},
		{name: "bytea array", columnType: "bytea[]", value: `{"\\x6162"}`, want: []any{`{"\\x6162"}`}},
		// State saved before version 12 keeps the text its destination column was created for.
		{name: "scanned bytes with version 11 state", stateVersion: 11, columnType: "BYTEA", value: []byte{0x89, 0xff}, want: "\x89\xff"},
		{name: "hex text with version 11 state", stateVersion: 11, columnType: "bytea", value: `\x89504e47ff`, want: `\x89504e47ff`},
		{name: "hex text with version 7 state", stateVersion: 7, columnType: "bytea", value: `\x89504e47ff`, want: `\x89504e47ff`},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.stateVersion != 0 {
				loaded := constants.LoadedStateVersion
				constants.LoadedStateVersion = tc.stateVersion
				t.Cleanup(func() { constants.LoadedStateVersion = loaded })
			}

			got, err := (&Postgres{}).dataTypeConverter(tc.value, tc.columnType)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
