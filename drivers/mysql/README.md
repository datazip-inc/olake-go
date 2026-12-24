# MySql Driver
The MySql Driver enables data synchronization from MySql to your desired destination. It supports **Full Refresh**, **Incremental**, **CDC (Change Data Capture)** and **Strict CDC** modes.

---

## Supported Modes
1. **Full Refresh**
   Fetches the complete dataset from MySql.
2. **CDC (Change Data Capture)**
   Tracks and syncs incremental changes from MySql in real time.
3. **Strict CDC (Change Data Capture)**
   Tracks only new changes from the current position in the MySQL binlog, without performing an initial backfill.
4. **Incremental**
   Syncs only new or modified records which have cursor value greater than or equal to the saved position.

---

## Setup and Configuration
To run the MySql Driver, configure the following files with your specific credentials and settings:

- **`config.json`**: MySql connection details.
- **`available_streams.json`** and **`selected_streams.json`**: the streams found in the source, and the ones to sync with their settings (generated using the *Discover* command).
- **`write.json`**: Configuration for the destination where the data will be written.

Place these files in your project directory before running the commands.

### Config File
Add MySql credentials in following format in `config.json` file. [More details.](https://olake.io/docs/connectors/mysql/config)
   ```json
  {
    "hosts": "mysql-host",
    "username": "mysql-user",
    "password": "mysql-password",
    "database": "mysql-database",
    "port": 3306,
    "update_method": {
      "initial_wait_time": 10
     },
    "jdbc_url_params": {
      "timeout": "10s"
    },
    "ssl": {
      "mode": "disable"
    },
    "max_threads":10,
    "backoff_retry_count": 2,
    "ssh_config":{
         "host": "ssh_host",
         "port": 22,
         "username": "ssh_user",
         "private_key": "-----BEGIN OPENSSH PRIVATE KEY-----\nssh_passkey\n-----END OPENSSH PRIVATE KEY-----"
    }
  }
```


## Commands

### Discover Command

The *Discover* command reads the tables in the source and writes two files next to the config file:
- `available_streams.json`: every stream found, with its schema, `supported_sync_modes`, `source_defined_primary_key`, `available_cursor_fields` and `default_stream_properties`.
- `selected_streams.json`: the streams to sync, grouped by namespace, with the settings of each stream. A first discover selects every stream.

It also writes the same catalog as a single `streams.json`, the legacy format read by the deprecated `--streams` flag.
To rediscover without losing your selection and settings, pass the existing files with `--available-streams` and `--selected-streams`: discover updates them in place and leaves streams that are new since the last discover unselected.

#### Usage
To run the Discover command, use the following syntax
   ```bash
   ./build.sh driver-mysql discover --config /mysql/examples/config.json
   ```

#### Example Response (Formatted)
After executing the Discover command, the two files look like this (shortened).

`selected_streams.json`:
```json
{
  "selected_streams": {
    "mydatabase": [
      {
        "partition_regex": "",
        "stream_name": "table_1",
        "sync_mode": "cdc"
      }
    ]
  }
}
```

`available_streams.json`:
```json
{
  "streams": [
    {
      "stream": {
        "name": "table_1",
        "namespace": "mydatabase",
        "type_schema": { "properties": { ... } },
        "supported_sync_modes": ["full_refresh", "incremental", "cdc", "strict_cdc"],
        "source_defined_primary_key": ["id"],
        "available_cursor_fields": ["id", "updated_at"],
        "sync_mode": "cdc",
        "default_stream_properties": { "normalization": true, "append_mode": false, "update_type": "eq" },
        ...
      }
    }
  ]
}
```

#### Configure Streams
Before running the Sync command, edit `selected_streams.json` and leave `available_streams.json` as discover wrote it.
A setting in a `selected_streams.json` entry takes priority over the same field in `available_streams.json`, and an omitted `normalization`, `append_mode` or `update_type` follows the stream's `default_stream_properties`.
Follow these steps:
- Remove Unnecessary Streams:<br>
   Remove the entries of the streams you do not want to sync. Only the streams listed in `selected_streams.json` are synced.
- Add Partition based on Column Value
   Modify partition_regex field to partition destination data based on column value
- Add `chunk_column` (a column with no `NULL` values, such as the primary key, on which full load chunks are split)

- Modify Each Stream:<br>
   For each stream you want to sync:<br>
   - Set `sync_mode` to one of the stream's `supported_sync_modes` (`full_refresh`, `incremental`, `cdc`, `strict_cdc`):
      ```json
      "sync_mode": "cdc"
      ```
   - To enable `append_mode`, explicitly set it to `true` in the selected stream configuration.
      ```json
         "selected_streams": {
            "mydatabase": [
                  {
                     "partition_regex": "",
                     "stream_name": "table_1",
                     "sync_mode": "cdc",
                     "normalization": true,
                     "append_mode": true,
                     "chunk_column": "id"
                  }
            ]
         }
      ```
   - Add `filter_config` to sync only the rows that match your conditions. It filters the full load and later CDC and incremental changes.
     It needs `"normalization": true` and takes one or two conditions, joined by `logical_operator` (`and` or `or`).
     The operators are `=`, `!=`, `>`, `>=`, `<` and `<=`. Write numbers and booleans without quotes, and strings and timestamps in quotes.
      ```json
         "selected_streams": {
            "mydatabase": [
                  {
                     "partition_regex": "",
                     "stream_name": "table_1",
                     "sync_mode": "cdc",
                     "normalization": true,
                     "filter_config": {
                        "logical_operator": "and",
                        "conditions": [
                           { "column": "id", "operator": ">", "value": 1 },
                           { "column": "created_at", "operator": "<=", "value": "2025-05-27T11:43:40Z" }
                        ]
                     }
                  }
            ]
         }
      ```

   - Add `cursor_field` from set of `available_cursor_fields` in case of incremental sync. This column will be used to track which rows from the table must be synced. If the primary cursor field is expected to contain `null` values, a fallback cursor field can be specified after the primary cursor field using a colon separator. The system will use the fallback cursor when the primary cursor is `null`.
        > **Note**: For incremental sync to work correctly, the primary cursor field (and fallback cursor field if defined) must contain at least one non-null value. Defined cursor fields cannot be entirely null.
      ```json
         "sync_mode": "incremental",
         "cursor_field": "UPDATED_AT:CREATED_AT" // UPDATED_AT is the primary cursor field, CREATED_AT is the fallback cursor field (which can be skipped if the primary cursor is not expected to contain null values)
      ```

- Final Streams Example
<br> `normalization` determines that level 1 flattening is required. <br>
<br> The `append_mode` flag determines whether records can be written to the iceberg delete file. If set to true, no records will be written to the delete file. Know more about delete file: [Iceberg MOR and COW](https://olake.io/iceberg/mor-vs-cow)<br>
<br> `update_type` picks how Iceberg marks replaced rows: `eq` (equality deletes), `pos` (positional deletes) or `dv` (deletion vectors), from the stream's `available_update_types`.<br>
<br> `chunk_column` names the column on which a full load is split into chunks that are read in parallel.<br>
   The column must have no `NULL` values, because a full load can miss rows when it does.<br>
   `selected_streams.json`:
   ```json
   {
      "selected_streams": {
         "mydatabase": [
               {
                  "partition_regex": "",
                  "stream_name": "table_1",
                  "sync_mode": "cdc",
                  "normalization": true,
                  "append_mode": false,
                  "chunk_column": ""
               }
         ]
      }
   }
   ```

### Writer File
The Writer file defines the configuration for the destination where data needs to be added.<br>
Example (For Local):
   ```
   {
      "type": "PARQUET",
      "writer": {
         "local_path": "./examples/reader"
      }
   }
   ```
Example (For S3):
   ```
   {
      "type": "PARQUET",
      "writer": {
         "s3_bucket": "olake",
         "s3_region": "",
         "s3_access_key": "",
         "s3_secret_key": "",
         "s3_path": ""
      }
   }
   ```

Example (For AWS S3 + Glue Configuration)
  ```
  {
      "type": "ICEBERG",
      "writer": {
        "catalog_type": "glue",
        "iceberg_s3_path": "s3://{bucket_name}/{path_prefix}/",
        "aws_region": "ap-south-1",
        "aws_access_key": "XXX",
        "aws_secret_key": "XXX",
        "iceberg_db": "olake_iceberg"
      }
  }
  ```

Example (Local Test Configuration (JDBC + Minio))
  ```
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
      "aws_secret_key": "password"
    }
  }
  ```

Find more about writer docs [here.](https://olake.io/docs/category/destinations-writers)

### Sync Command
The *Sync* command fetches data from MySql and ingests it into the destination.

> Note: For sync command to run properly and without errors or stale statistics, it's recommended to run ANALYZE TABLE to update the table statistics in INFORMATION_SCHEMA.TABLES. `ANALYZE TABLE <table_namespace>.<table_name>;`

```bash
./build.sh driver-mysql sync --config /mysql/examples/config.json --available-streams /mysql/examples/available_streams.json --selected-streams /mysql/examples/selected_streams.json --destination /mysql/examples/write.json
```

To run sync with state
```bash
./build.sh driver-mysql sync --config /mysql/examples/config.json --available-streams /mysql/examples/available_streams.json --selected-streams /mysql/examples/selected_streams.json --destination /mysql/examples/write.json --state /mysql/examples/state.json
```


### State File
The State file is generated by the CLI command at the completion of a batch or the end of a sync. This file can be used to save the sync progress and later resume from a specific checkpoint.

#### CDC resume and server changes

When MySQL has `gtid_mode=ON`, new CDC pipelines save completed transaction IDs
(`gtid_set`) and resume by GTID. A replacement server must preserve those GTIDs
and retain the required binary logs, including replicated transactions. Missing
or purged history causes an error; OLake does not reset to the latest position.

Existing file/offset pipelines migrate during a successful sync against the
**original source server**, while its required binlogs are still available.
Before a planned switchover, confirm that the saved checkpoint contains
`gtid_set`; any pending file-position recovery completes first. OLake rebuilds
the matching GTID set from completed binlog transactions. Keep the generated
state and destination metadata intact; do not add the server's current GTID set
to an older state manually.
After migration, resume with a GTID-aware driver; older versions interpret only
the file/offset fields.

If anonymous transactions block migration's scan of already processed history,
OLake tries the saved file position once on the original server. A successful
file sync saves a file checkpoint; the next run retries migration. MySQL cannot
stream pending anonymous transactions with `gtid_mode=ON`. In that case, have
your DBA stop anonymous writes and sync through a GTID-only binlog on the
original server in `ON_PERMISSIVE` before enabling `ON` again. Rotating logs
alone does not advance the saved checkpoint. OLake never falls back from a
committed GTID boundary.

Older checkpoints have no server identity, so OLake cannot determine whether
their endpoint already switched before migration. An unchanged source is a
prerequisite for those checkpoints. When an owner is recorded (`server_uuid`),
OLake rejects file-position reads on a different server. With GTIDs disabled,
pipelines continue using file positions and cannot resume across server changes.

This GTID path supports ordinary MySQL GTIDs. MariaDB GTIDs, tagged GTIDs,
anonymous transactions still needing CDC, XA transactions and compressed
transaction payloads are not supported by this path.

#### State File Format
You can save the state in a `state.json` file using the following format:
```json
{
    "type": "GLOBAL",
    "global": {
        "server_id": 7000,
        "state": {
            "position": {
                "Name": "mysql-bin.000040",
                "Pos": 7688
            }
        },
        "streams": [
            "mydatabase.table_1",
            "mydatabase.table_2"
        ]
    },
    "streams": [
        {
            "stream": "table_1",
            "namespace": "mydatabase",
            "sync_mode": "",
            "state": {
                "chunks": []
            }
        },
        {
            "stream": "table_2",
            "namespace": "mydatabase",
            "sync_mode": "",
            "state": {
                "chunks": []
            }
        }
    ]
}
```

Find more at [MySql Docs](https://olake.io/docs/category/mysql)