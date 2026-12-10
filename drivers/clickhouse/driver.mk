# ClickHouse fragment for the root Makefile.

NON_CDC_DRIVERS += clickhouse

WAIT_RETRIES.clickhouse := 30
WAIT_SLEEP.clickhouse := 5

PROBE.clickhouse = docker exec clickhouse-test clickhouse-client --user olake --password olake_test --query "SELECT 1"