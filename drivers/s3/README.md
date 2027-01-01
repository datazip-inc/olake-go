# Olake S3 Source Driver
Production-ready S3 source connector for Olake that ingests data directly from AWS S3 or S3-compatible storage (MinIO, LocalStack, etc.).

## Highlights
- **Multi-format**: CSV (plain or `.gz`), JSON (JSONL/array/object), Parquet, and XML with schema inference.
- **Incremental sync**: Tracks `_last_modified_time` per stream and processes only newer files.
- **Parallel processing**: Chunked downloads and configurable `max_threads` keep throughput high.
- **Stateful**: Stream-level state keeps cursor information so you can resume syncs reliably.

## Configuration
### Required fields
| Field | Type | Description |
| --- | --- | --- |
| `bucket_name` | string | Target S3 bucket name |
| `region` | string | AWS region (e.g., `us-east-1`); optional when `endpoint` is set |
| `file_format` | string | `csv`, `json`, `parquet`, or `xml` |

### Optional fields
| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `access_key_id` | string | - | Static AWS access key (pair with `secret_access_key`) |
| `secret_access_key` | string | - | Static AWS secret key (pair with `access_key_id`) |
| `path_prefix` | string | `""` | Prefix under which files are grouped into streams, one stream per first-level folder |
| `endpoint` | string | AWS S3 | Override S3 endpoint (MinIO/LocalStack) |
| `max_threads` | integer | 3 | Concurrent file download/parsing workers |
| `retry_count` | integer | 3 | Retries for transient failures |
| `compression` | string | `none` | Compression of the files: `none` or `gzip` |
| `file_pattern` | string | `""` | Regular expression that file keys must match to be read |

**Authentication note**: Omitting credentials lets the driver fall back to the AWS default credential chain (environment variables, IAM roles, instance profiles, etc.). If you provide one static credential, include the other as well.

### CSV-specific tuning
Use the nested `csv` block to customize parsing.
The defaults below apply only when the whole `csv` block is missing, so a `csv` block must set every field.
In a partial block, a missing `delimiter` crashes the driver and a missing `has_header` means `false`.
| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `delimiter` | string | `","` | Field delimiter |
| `has_header` | boolean | `true` | Whether the first row is a header |
| `skip_rows` | integer | 0 | Rows to skip before parsing |
| `quote_character` | string | `"` | Quote character for fields |

### JSON-specific tuning
Use the `json` block to override parsing of JSON files.
| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `line_delimited` | boolean | `true` | When true, treat each line as a separate record; set to false for JSON arrays or single objects |

**Large integer identifiers.** The JSON reader decodes numbers as `float64`.
For example, `9007199254740992` and `9007199254740993` decode to the same value.
For a new feed, export identifiers that require exact digits as JSON strings
such as `{"id":"9007199254740993"}` before any floating-point conversion.
For an existing stream, check schema compatibility before changing the field type.

### Parquet-specific tuning
Use the `parquet` block to control how Parquet files are read.
| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `streaming_enabled` | boolean | `true` | Read files with range requests instead of loading each whole file into memory |

### XML-specific tuning
Use the `xml` block to control how records are split.
| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `row_identifier` | string | `""` | Local element name for one row. Used when stream normalization is ON, when OFF or empty whole document is one record |

## Commands
Run the driver binaries through the repository root `build.sh` helper:
```
./build.sh driver-s3 discover --config /path/to/source.json
./build.sh driver-s3 sync --config /path/to/source.json --available-streams /path/to/available_streams.json --selected-streams /path/to/selected_streams.json --destination /path/to/destination.json --state /path/to/state.json
```
- `discover` writes `available_streams.json` (each folder as a stream with its inferred columns) and `selected_streams.json` (the streams to sync and their settings) next to the source file, plus the same catalog as a legacy `streams.json`.
- `sync` processes files in ~2 GB chunks, injects `_last_modified_time` as the cursor, and pushes records to the destination.
- The `state.json` file records `_last_modified_time` per stream so subsequent runs only process changed files.

## Example configuration snippets
Use these as a starting point; substitute your bucket, path, and authentication values.
### JSON stream example
```json
{
  "bucket_name": "your-bucket",
  "region": "us-east-1",
  "path_prefix": "data/json/",
  "file_format": "json",
  "json": { "line_delimited": true },
  "compression": "gzip",
  "max_threads": 5,
  "retry_count": 3
}
```
### CSV stream example
```json
{
  "bucket_name": "your-bucket",
  "region": "us-east-1",
  "path_prefix": "data/csv/",
  "file_format": "csv",
  "csv": { "delimiter": ",", "has_header": true, "skip_rows": 0, "quote_character": "\"" },
  "max_threads": 5,
  "retry_count": 3
}
```
### Parquet stream example
```json
{
  "bucket_name": "your-bucket",
  "region": "us-east-1",
  "path_prefix": "data/parquet/",
  "file_format": "parquet",
  "compression": "none",
  "max_threads": 5,
  "retry_count": 3
}
```
### XML stream example
```json
{
  "bucket_name": "your-bucket",
  "region": "us-east-1",
  "path_prefix": "data/xml/",
  "file_format": "xml",
  "xml": { "row_identifier": "order" },
  "compression": "none",
  "max_threads": 5,
  "retry_count": 3
}
```

## Catalog guidance (streams)
- `selected_streams.json` selects which folders (streams) to sync; each entry maps to a stream name under your prefix (e.g., `users`). Edit this file to pick streams and set `sync_mode`, `cursor_field`, `normalization`, `partition_regex` or `append_mode`.
- Each `streams[]` entry in `available_streams.json` includes the inferred schema, the supported sync modes (`full_refresh`, `incremental`) and the cursor field (`_last_modified_time`). Discover selects `incremental` on `_last_modified_time` by default.
- `_last_modified_time` is added to every stream so you can configure incremental syncs per folder.
- S3 streams default to `append_mode: true`, and to `normalization: true` for CSV and Parquet.

Example `selected_streams.json`:
```json
{
  "selected_streams": {
    "s3": [
      { "stream_name": "users", "partition_regex": "", "sync_mode": "incremental", "cursor_field": "_last_modified_time" },
      { "stream_name": "orders", "partition_regex": "", "sync_mode": "full_refresh" }
    ]
  }
}
```

Example `available_streams.json` (shortened):
```json
{
  "streams": [
    {
      "stream": {
        "name": "users",
        "namespace": "s3",
        "supported_sync_modes": ["full_refresh", "incremental"],
        "available_cursor_fields": ["_last_modified_time"],
        "cursor_field": "_last_modified_time",
        "sync_mode": "incremental"
      }
    }
  ]
}
```

## State guidance
The `state.json` structure mirrors the catalog streams and records the latest `_last_modified_time` per stream.
```json
{
  "type": "STREAM",
  "streams": [
    { "stream": "users", "state": { "_last_modified_time": "2025-01-01T00:00:00Z", "chunks": [] } }
  ]
}
```
Use this file when re-running syncs to resume from the last `_last_modified_time` per stream.

## Integration tests
The S3 suites live in `tests/s3/` (discover, sync, filter, partition, normalization off, decimal, clear destination and compatibility). Each runs one variant per source format (CSV, JSON, Parquet and XML, plus variants such as semicolon CSV, JSON arrays and non-streaming Parquet), and the sync suites write to both the Iceberg and Parquet destinations, verifying rows and datatypes. S3 exposes no CDC, so it has no 2PC suite (`NON_CDC_DRIVERS` in `drivers/s3/driver.mk`).

Each stream is seeded with a plain file and, for CSV and JSON, a gzipped one: the driver detects compression from each file's own extension, so one stream mixes both. Incremental sync then re-reads only files newer than the `_last_modified_time` cursor.

The source reads from the MinIO of the destination stack (`destination/iceberg/local-test/docker-compose.yml`, `localhost:9000`), so there is a single instance. The formats share the `olake-s3-test` source bucket, isolated by per-suite path prefixes.

`tests/s3/testdata/<format>/` holds the committed `source.template.json` plus the expected discover output as templates: `available_streams.template.json` and `selected_streams.template.json`, and `streams.template.json` for the streams v1 suites. The destination configs are shared in `tests/testdata/`.

```sh
# every s3 suite: starts MinIO and the destination stack, builds the Iceberg JAR, then runs (from repo root)
make test.integration.s3

# or one suite against an already-up stack
make test.discover.s3
make test.sync.s3
```

Find more at [S3 Docs](https://olake.io/docs/category/s3)
