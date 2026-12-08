package driver

import (
	"testing"

	"github.com/datazip-inc/olake/drivers/oracle/internal/oracletest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/require"
)

// testConfig connects as this test's own user, whose schema cleanup drops with the user.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		Host:        testhandler.Host,
		Port:        oracletest.Source.Service().Port,
		Username:    h.Database(oracletest.Source),
		Password:    oracletest.Password,
		ServiceName: oracletest.ServiceName,
	}
}

// testOracleTable is a driver set up as this test's own user, and the stream it discovers for the table
// the statements create; they run as that user, so unqualified names land in its schema.
func testOracleTable(t *testing.T, statements []string, table string) (*Oracle, *types.ConfiguredStream) {
	t.Helper()
	h := testhandler.New(t)
	driver := &Oracle{config: testConfig(h)}
	require.NoError(t, driver.Setup(t.Context()))
	t.Cleanup(func() { _ = driver.Close() })
	for _, statement := range statements {
		_, err := driver.client.ExecContext(t.Context(), statement)
		require.NoError(t, err, statement)
	}
	stream, err := driver.ProduceSchema(t.Context(), types.StreamID{Namespace: h.Database(oracletest.Source), Name: table})
	require.NoError(t, err)
	return driver, stream.Wrap(0)
}
