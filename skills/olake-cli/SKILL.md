---
name: olake-cli
description: Use OLake Go CLI commands (spec, check, discover, sync, clear-destination), flags, Docker images, and local build.sh runs for database, Kafka, and S3 connectors.
---

# OLake Go CLI

OLake Go is an EL tool that replicates from Postgres, MySQL, MongoDB, Oracle, MSSQL, DB2, Kafka, and S3 into **Apache Iceberg** or **plain Parquet**. Each source is a separate binary / Docker image. Docs: https://olake.io/docs

## Commands

Every driver binary exposes the same Cobra commands (see `protocol/`):

| Command | Purpose |
| --- | --- |
| `spec` | Print JSON Schema (+ UI schema) for the source, or for a destination with `--destination-type` |
| `check` | Validate source (`--config`) or destination (`--destination`) connectivity |
| `discover` | List streams/tables and write catalog / Streams v2 files |
| `sync` | Extract from source and write to destination |
| `clear-destination` | Drop destination data and clear state for selected streams |

Useful root flags (from `protocol/root.go`):

- `--config` — source config JSON (required for most source commands)
- `--destination` — destination writer JSON (`ICEBERG` or `PARQUET`)
- `--available-streams` + `--selected-streams` — Streams v2 pair (preferred; must be passed together)
- `--streams` / `--catalog` — legacy single catalog file (deprecated; prefer Streams v2)
- `--state` — sync state file
- `--destination-database-prefix` — prefix for destination database names
- `--destination-buffer-size` — writer batch size (default `10000`)
- `--max-discover-threads` — discover parallelism (default `50`)
- `--discover-schema` — during sync, re-discover and validate modes/PKs/cursors
- `--timeout` — override timeouts in seconds (`-1` keeps defaults)
- `--no-save` — skip writing artifacts to disk
- `--encryption-key` — decrypt encrypted configs (KMS ARN, UUID, or custom string)
- `--target-query-engines` — e.g. `spark,trino,duckdb` (narrows Iceberg `available_update_types` on discover)
- `--available-query-engines` — with `spec`, print the static query-engine catalog and exit
- `--convert-streams` — with `discover --streams`, convert a legacy streams file to Streams v2 without connecting

## Run via Docker (recommended for operators)

Images: `olakego/source-<driver>:latest` where `<driver>` is one of `postgres`, `mysql`, `oracle`, `mongodb`, `mssql`, `kafka`, `db2`, `s3`.

```bash
docker run --pull=always \
  -v "$PWD/config:/mnt/config" \
  olakego/source-postgres:latest \
  discover \
  --config /mnt/config/source.json
```

```bash
docker run --pull=always \
  -v "$PWD/config:/mnt/config" \
  olakego/source-postgres:latest \
  sync \
  --config /mnt/config/source.json \
  --destination /mnt/config/destination.json \
  --available-streams /mnt/config/available_streams.json \
  --selected-streams /mnt/config/selected_streams.json \
  --state /mnt/config/state.json
```

Full CLI reference: https://olake.io/docs/install/docker-cli/

## Run from this repo (developers)

```bash
# Build + run a driver (auto-builds Iceberg JAR when --destination is Iceberg)
bash build.sh driver-postgres discover --config /path/to/source.json --no-save

bash build.sh driver-postgres sync \
  --config /path/to/source.json \
  --destination /path/to/destination.json \
  --available-streams /path/to/available_streams.json \
  --selected-streams /path/to/selected_streams.json
```

Host binaries land at `drivers/<name>/olake` via `make dev.<name>.build`. Iceberg writer JAR: `make iceberg.jar` (delete a stale root `olake-iceberg-java-writer.jar` first if present).

## `spec` and `check` examples

```bash
# Source schema
./olake spec

# Destination schema (run from a driver binary; type selects destination/resources/spec.json)
./olake spec --destination-type iceberg
./olake spec --destination-type parquet

# Query engines and delete formats they can read
./olake spec --available-query-engines

./olake check --config source.json
./olake check --destination destination.json
```

## Guidance for agents

1. Prefer Streams v2 (`--available-streams` + `--selected-streams`) over `--streams`.
2. Always `check` configs before a long `sync`.
3. Do not invent config keys — load them from `drivers/<name>/resources/spec.json` or `destination/{iceberg,parquet}/resources/spec.json`, or from `spec`.
4. For Iceberg delete formats and query engines, use the `olake-destinations` skill.
5. For end-to-end config + first sync, use the `olake-sync-pipeline` skill.
