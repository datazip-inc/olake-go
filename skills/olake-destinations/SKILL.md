---
name: olake-destinations
description: Configure OLake Go Iceberg and Parquet destinations, catalog types, arrow_writes, delete formats (eq/pos/dv), query engines, and the Java Iceberg writer JAR.
---

# OLake Go destinations

Destinations implement `destination.Writer`. Config top-level `"type"` is `ICEBERG` or `PARQUET`. Canonical schemas: `destination/iceberg/resources/spec.json`, `destination/parquet/resources/spec.json`. Docs: https://olake.io/docs/core/configs/writer

## Parquet (`"type": "PARQUET"`)

Writes plain Parquet files (no Iceberg catalog, no Java writer).

S3-compatible example:

```json
{
  "type": "PARQUET",
  "writer": {
    "storage_type": "S3",
    "s3_bucket": "warehouse",
    "s3_region": "us-east-1",
    "s3_path": "/olake",
    "s3_access_key": "admin",
    "s3_secret_key": "password",
    "s3_endpoint": "http://localhost:9000",
    "max_file_size_mb": 512
  }
}
```

Also supports Azure (`storage_type: "Azure"`). Upsert-oriented stream fields (`append_mode`, `dedup_keys`, `update_type`) do not change Parquet writes.

## Iceberg (`"type": "ICEBERG"`)

Go talks to a Java writer over gRPC (`destination/iceberg/olake-iceberg-java-writer/`).

### Write modes

- **Legacy (default):** Go flattens records → gRPC `RecordIngestService` → Java writes Iceberg files.
- **Arrow:** set `"arrow_writes": true` — Go builds Arrow/Parquet batches → gRPC `ArrowIngestService` → Java registers files in the catalog.

### Catalog types (`catalog_type`)

From the Iceberg spec enum: `glue`, `jdbc`, `hive`, `rest`, `lakekeeper`, `nessie`, `s3tables`, `unity`, `polaris`, `biglake`, `horizon` (default in schema: `glue`).

Required for all catalogs: `catalog_type`, `iceberg_s3_path`.

JDBC + MinIO (local test stack under `destination/iceberg/local-test/`):

```json
{
  "type": "ICEBERG",
  "writer": {
    "catalog_type": "jdbc",
    "catalog_name": "olake_iceberg",
    "jdbc_url": "jdbc:postgresql://localhost:5432/iceberg",
    "jdbc_username": "iceberg",
    "jdbc_password": "password",
    "iceberg_s3_path": "s3a://warehouse",
    "s3_endpoint": "http://localhost:9000",
    "s3_use_ssl": false,
    "s3_path_style": true,
    "aws_access_key": "admin",
    "aws_secret_key": "password",
    "aws_region": "us-east-1",
    "arrow_writes": false
  }
}
```

Common S3 fields: `s3_endpoint`, `s3_path_style`, `s3_use_ssl`, `aws_access_key`, `aws_secret_key`, `aws_region`. Path-style is required for most non-AWS S3 APIs (MinIO, etc.).

Per-catalog fields (JDBC URL/user/pass, Glue region, REST URI, Nessie URI, Unity/Polaris/BigLake/Horizon auth, …) are defined as `dependencies` on `catalog_type` in the spec — always read that file or run `olake spec --destination-type iceberg` instead of guessing keys.

### Delete / update formats (`update_type`)

Iceberg streams pick how deletes are represented (`types/delete_mode.go`):

| Value | Meaning |
| --- | --- |
| `eq` | Equality deletes (identifier fields; cheapest bootstrap) |
| `pos` | Positional deletes (needs table index) |
| `dv` | Iceberg v3 deletion vectors (needs table index + format v3) |

Discover fills `available_update_types` from the catalog and optional `--target-query-engines`. List engines with:

```bash
./olake spec --available-query-engines
```

Some catalogs restrict formats (e.g. Unity → deletion vectors only; Nessie drops DVs). Query engines further intersect what readers can apply. Set `update_type` on each selected stream to a value in that stream's `available_update_types`.

### Java writer JAR (local builds)

Detection order used by `build.sh` / the Go binary:

1. Project root `olake-iceberg-java-writer.jar` (if present, **wins** — can be stale)
2. Maven target: `destination/iceberg/olake-iceberg-java-writer/target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar`

Rebuild after Java changes:

```bash
rm -f olake-iceberg-java-writer.jar
make iceberg.jar
# or: cd destination/iceberg/olake-iceberg-java-writer && mvn clean package -DskipTests
```

Local destination stack: `make olake.destination.all.start` (MinIO, catalog Postgres, Spark, …).

## Agent rules

1. Never invent catalog fields — use `spec` or `resources/spec.json`.
2. Parquet needs no JAR; Iceberg local runs need a current JAR.
3. For sync mode / streams wiring, use `olake-sync-pipeline`. For CLI flags, use `olake-cli`.
