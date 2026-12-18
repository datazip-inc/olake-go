---
name: olake-sync-pipeline
description: Set up an OLake Go end-to-end sync: source config, destination config, Streams v2 discover, sync modes (full_refresh, incremental, cdc, strict_cdc), and clear-destination.
---

# OLake Go sync pipeline

Walkthrough for a first (or next) CLI pipeline. Product docs: https://olake.io/docs/getting-started/creating-first-pipeline/ and https://olake.io/docs/install/docker-cli/

## 1. Source config (`source.json`)

Shape depends on the driver. Specs live in `drivers/<driver>/resources/spec.json`. Postgres example (see `drivers/postgres/README.md`):

```json
{
  "host": "localhost",
  "port": 5432,
  "database": "postgres",
  "username": "postgres",
  "password": "secret",
  "ssl": { "mode": "disable" },
  "update_method": {
    "replication_slot": "olake_slot",
    "initial_wait_time": 120,
    "publication": "olake_publication"
  },
  "max_threads": 3,
  "retry_count": 3
}
```

CDC on Postgres needs logical replication (`wal_level=logical`), a slot, and a publication. Other drivers have their own CDC prerequisites — run `check --config` and read `Prerequisites` in the connection status message.

Supported sources: `postgres`, `mysql`, `mongodb`, `oracle`, `mssql`, `db2`, `kafka`, `s3`.

## 2. Destination config (`destination.json`)

Use `"type": "ICEBERG"` or `"type": "PARQUET"`. Full field lists: `destination/iceberg/resources/spec.json` and `destination/parquet/resources/spec.json`. See the `olake-destinations` skill for catalog types and examples.

Minimal local Iceberg JDBC + MinIO (matches `destination/iceberg/local-test`):

```json
{
  "type": "ICEBERG",
  "writer": {
    "catalog_type": "jdbc",
    "jdbc_url": "jdbc:postgresql://localhost:5432/iceberg",
    "jdbc_username": "iceberg",
    "jdbc_password": "password",
    "iceberg_s3_path": "s3a://warehouse",
    "s3_endpoint": "http://localhost:9000",
    "s3_use_ssl": false,
    "s3_path_style": true,
    "aws_access_key": "admin",
    "aws_secret_key": "password",
    "aws_region": "us-east-1"
  }
}
```

## 3. Discover streams (Streams v2)

Prefer Streams v2 (OLake Go ≥ 1.0.0):

```bash
# Docker
docker run --pull=always -v "$PWD/config:/mnt/config" \
  olakego/source-postgres:latest discover \
  --config /mnt/config/source.json

# From this repo
bash build.sh driver-postgres discover --config ./config/source.json
```

Discover writes:

- `available_streams.json` — full catalog from the source (treat as read-only)
- `selected_streams.json` — what will sync (edit this)
- `streams.json` — legacy combined catalog (still produced; prefer v2 flags for sync)

Re-discover while keeping edits:

```bash
... discover \
  --config /mnt/config/source.json \
  --available-streams /mnt/config/available_streams.json \
  --selected-streams /mnt/config/selected_streams.json
```

Optional: `--target-query-engines spark,trino` so `available_update_types` only lists Iceberg delete formats those engines can read.

## 4. Configure selected streams

In `selected_streams.json` (and matching stream entries), set:

| Field | Notes |
| --- | --- |
| `sync_mode` | `full_refresh`, `incremental`, `cdc`, or `strict_cdc` (driver-dependent; see `supported_sync_modes` on each stream) |
| `cursor_field` | Required for `incremental`. Form `PRIMARY` or `PRIMARY:FALLBACK` when the primary can be null |
| `partition_regex` | Optional Iceberg/Parquet partitioning from column values |
| `chunk_column` | Optional column for full-load chunking |
| `normalization` | Level-1 flattening when true |
| `append_mode` | When true, skip Iceberg delete-file writes for that stream |
| `filter` | Row filter expression on the source |
| `update_type` | Iceberg only: `eq`, `pos`, or `dv` (must be in `available_update_types`) |
| `destination_database` / `destination_table` | Optional overrides |

`strict_cdc` = CDC without initial backfill (Postgres and other CDC-capable drivers that advertise it).

Remove streams you do not want from `selected_streams` before syncing.

## 5. Sync

```bash
docker run --pull=always -v "$PWD/config:/mnt/config" \
  olakego/source-postgres:latest sync \
  --config /mnt/config/source.json \
  --destination /mnt/config/destination.json \
  --available-streams /mnt/config/available_streams.json \
  --selected-streams /mnt/config/selected_streams.json \
  --state /mnt/config/state.json
```

Or with a legacy single catalog:

```bash
... sync --config ... --destination ... --streams /mnt/config/streams.json --state ...
```

`--streams` cannot be combined with the Streams v2 pair.

## 6. Clear destination / state

```bash
... clear-destination \
  --destination /mnt/config/destination.json \
  --available-streams /mnt/config/available_streams.json \
  --selected-streams /mnt/config/selected_streams.json \
  --state /mnt/config/state.json
```

Clears state for selected streams and drops their destination tables/data.

## Agent checklist

1. Validate with `check` before discover/sync.
2. Edit only `selected_streams.json`; do not hand-edit `available_streams.json`.
3. Match `sync_mode` / `cursor_field` / `update_type` to what discover advertised.
4. Point operators at https://olake.io/docs for UI/Helm installs; this skill is CLI-focused.
