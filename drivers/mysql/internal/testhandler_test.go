package driver

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/mysql/internal/mysqltest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// testConfig reaches this test's own database, which cleanup drops.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		Host:     testhandler.Host,
		Port:     mysqltest.Source.Service().Port,
		Database: h.Database(mysqltest.Source),
		Username: "root",
		Password: mysqltest.RootPassword,
	}
}

// standardSource connects a source without CDC to this test's own database, once statements have run in it.
func standardSource(t *testing.T, statements ...string) *MySQL {
	t.Helper()
	m := &MySQL{config: testConfig(testhandler.New(t))}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close() })
	for _, statement := range statements {
		_, err := m.client.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	return m
}
