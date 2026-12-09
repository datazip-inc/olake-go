package driver

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/drivers/oracle/internal/oracletest"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOracleProduceSchema(t *testing.T) {
	streamID := types.StreamID{Namespace: "SALES", Name: "ORDERS"}
	columnsQuery := jdbc.OracleTableDetailsQuery(streamID.Namespace, streamID.Name)
	primaryKeyQuery := jdbc.OraclePrimaryKeyColummsQuery(streamID.Namespace, streamID.Name)
	columnFields := []string{"column_name", "data_type", "nullable", "data_precision", "data_scale"}
	connectionLost := errors.New("ORA-03113: end-of-file on communication channel")

	testCases := []struct {
		name   string
		expect func(mock sqlmock.Sqlmock)
		// wantSchema is the stream's type schema as the catalog writes it
		wantSchema      string
		wantPrimaryKeys []string
		wantErr         string
		wantCause       error
	}{
		{
			name: "columns and primary keys build the stream",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "NUMBER", "N", 10, 0).
					AddRow("NOTE", "VARCHAR2", "Y", nil, nil))
				mock.ExpectQuery(primaryKeyQuery).WillReturnRows(sqlmock.NewRows([]string{"column_name"}).AddRow("ID"))
			},
			wantSchema: `{"properties": {
				"ID": {"type": ["integer"], "destination_column_name": "id"},
				"NOTE": {"type": ["null", "string"], "destination_column_name": "note"}
			}}`,
			wantPrimaryKeys: []string{"ID"},
		},
		{
			// a connection lost mid-read must fail the schema, not return the columns read so far
			name: "a row error while reading columns fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "NUMBER", "N", 10, 0).
					AddRow("NOTE", "VARCHAR2", "Y", nil, nil).
					RowError(1, connectionLost))
			},
			wantErr:   "failed to iterate column information",
			wantCause: connectionLost,
		},
		{
			name: "each Oracle column type maps to its OLake type, and an unknown one to string",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("CREATED", "TIMESTAMP(6) WITH TIME ZONE", "N", nil, 6).
					AddRow("WAIT", "INTERVAL DAY(2) TO SECOND(6)", "Y", nil, 6).
					AddRow("QTY", "NUMBER", "N", 9, 0).
					AddRow("PRICE", "NUMBER", "N", 10, 2).
					AddRow("RATIO", "NUMBER", "Y", nil, nil).
					AddRow("SHAPE", "SDO_GEOMETRY", "Y", nil, nil))
				mock.ExpectQuery(primaryKeyQuery).WillReturnRows(sqlmock.NewRows([]string{"column_name"}))
			},
			wantSchema: `{"properties": {
				"CREATED": {"type": ["timestamp_micro"], "destination_column_name": "created"},
				"WAIT": {"type": ["null", "string"], "destination_column_name": "wait"},
				"QTY": {"type": ["integer_small"], "destination_column_name": "qty"},
				"PRICE": {"type": ["decimal(10,2)"], "destination_column_name": "price"},
				"RATIO": {"type": ["null", "number"], "destination_column_name": "ratio"},
				"SHAPE": {"type": ["null", "string"], "destination_column_name": "shape"}
			}}`,
		},
		{
			name: "a failed column query fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnError(connectionLost)
			},
			wantErr:   "failed to query column information",
			wantCause: connectionLost,
		},
		{
			name: "a column without a name fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).AddRow(nil, "NUMBER", "N", 10, 0))
			},
			wantErr: "failed to scan column",
		},
		{
			name: "a failed primary key query fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).AddRow("ID", "NUMBER", "N", 10, 0))
				mock.ExpectQuery(primaryKeyQuery).WillReturnError(connectionLost)
			},
			wantErr:   "failed to query primary key information",
			wantCause: connectionLost,
		},
		{
			name: "a primary key column without a name fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).AddRow("ID", "NUMBER", "N", 10, 0))
				mock.ExpectQuery(primaryKeyQuery).WillReturnRows(sqlmock.NewRows([]string{"column_name"}).AddRow(nil))
			},
			wantErr: "failed to scan primary key column",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			tc.expect(mock)

			stream, err := (&Oracle{client: sqlx.NewDb(db, "sqlmock")}).ProduceSchema(t.Context(), streamID)
			require.NoError(t, mock.ExpectationsWereMet())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantCause != nil {
					require.ErrorIs(t, err, tc.wantCause)
				}
				assert.Nil(t, stream)
				return
			}
			require.NoError(t, err)
			schema, err := json.Marshal(stream.Schema)
			require.NoError(t, err)
			assert.JSONEq(t, tc.wantSchema, string(schema))
			assert.ElementsMatch(t, tc.wantPrimaryKeys, stream.SourceDefinedPrimaryKey.Array())
		})
	}
}

func TestOracleGetStreamNames(t *testing.T) {
	listingErr := errors.New("ORA-03113: end-of-file on communication channel")
	tables := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"owner", "table_name"}).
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
			name: "every table becomes a stream in its owner's namespace",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.OracleTableDiscoveryQuery()).WillReturnRows(tables())
			},
			wantStreams: []types.StreamID{
				{Namespace: "SALES", Name: "ORDERS"},
				{Namespace: "HR", Name: "EMPLOYEES"},
			},
		},
		{
			name: "a failed listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.OracleTableDiscoveryQuery()).WillReturnError(listingErr)
			},
			wantErr: "failed to query tables",
		},
		{
			name: "a read error mid-listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.OracleTableDiscoveryQuery()).WillReturnRows(tables().RowError(1, listingErr))
			},
			wantErr: "error iterating tables",
		},
		{
			name: "a table without an owner fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.OracleTableDiscoveryQuery()).WillReturnRows(sqlmock.NewRows([]string{"owner", "table_name"}).AddRow(nil, "ORDERS"))
			},
			wantErr: "failed to scan table",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, mock := newStrictMockOracle(t)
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

func TestOracleSetup(t *testing.T) {
	bastion := sshtest.Bastion(t)

	testCases := []struct {
		name string
		// config builds the case's config; testConfig reaches the shared server as the test's own user
		config func(h *testhandler.Handler) *Config
		// wantSession holds USERENV attributes the connected session reports
		wantSession map[string]string
		wantErr     string
	}{
		{
			name: "an invalid config fails before any connection",
			config: func(*testhandler.Handler) *Config {
				return &Config{
					Username:    "olake",
					ServiceName: "ORCLPDB1",
					Port:        1521,
				}
			},
			wantErr: "failed to validate config",
		},
		{
			name:   "a service name connects the user to that database",
			config: testConfig,
			wantSession: map[string]string{
				"CON_NAME": oracletest.ServiceName,
			},
		},
		{
			name: "a sid connects to the instance it names",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.Username, config.ServiceName, config.SID = "SYSTEM", "", "FREE"
				return config
			},
			wantSession: map[string]string{
				"CON_NAME": "CDB$ROOT",
			},
		},
		{
			name: "jdbc url params reach the driver",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.JDBCURLParams = map[string]string{"PROGRAM": "olake_param"}
				return config
			},
			wantSession: map[string]string{
				"CON_NAME":            oracletest.ServiceName,
				"CLIENT_PROGRAM_NAME": "olake_param",
			},
		},
		{
			name: "an ssh bastion tunnels the connection",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = bastion
				return config
			},
			wantSession: map[string]string{
				"CON_NAME": oracletest.ServiceName,
			},
		},
		{
			name: "a tunnel to a port the server does not listen on fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = bastion
				config.Port = 1
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "a wrong password fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.Password = "not-" + config.Password
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "ssl against a listener without it fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "an unreachable ssh bastion fails before connecting",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
				return config
			},
			wantErr: "failed to setup SSH connection",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config(testhandler.New(t))
			driver := &Oracle{config: config}
			t.Cleanup(func() { _ = driver.Close() })

			err := driver.Setup(t.Context())

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, driver.client)
				return
			}
			require.NoError(t, err)
			var user string
			require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT SYS_CONTEXT('USERENV', 'SESSION_USER') FROM dual").Scan(&user))
			assert.Equal(t, config.Username, user)
			for attribute, want := range tc.wantSession {
				var got string
				require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT SYS_CONTEXT('USERENV', :1) FROM dual", attribute).Scan(&got))
				assert.Equal(t, want, got, attribute)
			}
		})
	}
}
