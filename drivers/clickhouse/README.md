# ClickHouse Source Connector

The OLake ClickHouse source connector enables data replication from ClickHouse to Apache Iceberg using the native ClickHouse Go driver.

## Features

- Native ClickHouse connectivity
- Automatic table and schema discovery
- Full-refresh synchronization
- Cursor-based incremental synchronization
- Integer and timestamp cursor support
- Parallel partitioned reads
- State persistence and recovery
- ClickHouse datatype conversion
- Custom row filtering
- TLS/SSL connectivity
- Distributed table discovery and reads

## Configuration

```json
{
  "host": "127.0.0.1",
  "port": 19000,
  "database": "testdb",
  "username": "olake",
  "password": "olake_test",
  "max_threads": 3,
  "retry_count": 3,
  "ssl": {
    "mode": "disable"
  }
}
```

The credentials and port above are intended for local development only.

## Configuration Parameters

| Parameter | Description |
|---|---|
| host | ClickHouse server hostname |
| port | Native ClickHouse TCP port |
| database | Source database |
| username | Database username |
| password | Database password |
| max_threads | Maximum concurrent connections |
| retry_count | Maximum retry count |
| ssl | TLS configuration |

## Supported Sync Modes

- Full Refresh
- Incremental

Incremental synchronization requires a suitable integer or timestamp cursor. Cursor values should advance monotonically to avoid missing records.

Native change data capture (CDC) is not supported.

## TLS Support

The connector supports the following SSL modes:

- `disable`
- `require`
- `verify-ca`
- `verify-full`

For production environments, `verify-full` is recommended because it verifies both the certificate chain and server hostname.

## Local Development

Start the ClickHouse test environment from the repository root:

```bash
docker compose -f drivers/clickhouse/docker-compose.yml up -d
```

Run connector tests:

```bash
cd drivers/clickhouse
GOTOOLCHAIN=go1.26.11 go test -race ./... -count=1
```

## Docker Build

From the repository root:

```bash
GOTOOLCHAIN=go1.26.11 make docker.clickhouse.build
```

## Integration Testing

Start the destination services:

```bash
make olake.destination.all.up
```

Run the ClickHouse integration tests:

```bash
cd tests/clickhouse
GOTOOLCHAIN=go1.26.11 go test ./... -count=1 -timeout 20m
```

## Current Limitations

- Native CDC is not supported.
- Secondary incremental cursors are not supported.
- Distributed table reads have been tested against a single-node cluster. Multi-shard deployments require further validation.
- The connector uses the native Go driver rather than Java JDBC.
- Complex datatypes such as arrays, maps, and tuples are serialized as JSON strings.
- Late-arriving records with cursor values at or below the saved cursor may not be captured.
- Mutual TLS requires further integration testing.
- Live TLS tests require a separately configured TLS-enabled test server and are opt-in.
- Standalone full-refresh and multiple-table end-to-end synchronization require further validation.

## Future Improvements

- Multi-shard distributed cluster validation
- Expanded datatype coverage
- Secondary cursor support
- Additional integration test coverage
