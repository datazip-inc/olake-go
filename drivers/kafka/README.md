# Kafka Driver
The Kafka Driver enables data synchronization from Kafka to your desired destination. It supports **Strict CDC** mode.

---

## Supported Modes
1. **Strict CDC**
   Tracks and syncs new messages from Kafka topics using a consumer group, from the group's committed offsets.
---

## Setup and Configuration
To run the Kafka Driver, configure the following files with your specific credentials and settings:

- **`source.json`**: Kafka connection details.
- **`available_streams.json`** and **`selected_streams.json`**: the streams found in the source, and the ones to sync with their settings (generated using the *Discover* command).
- **`destination.json`**: Configuration for the destination where the data will be written.

Place these files in your project directory before running the commands.

### Source File
Add Kafka credentials in following format in `source.json` file. To check more about config [visit docs](https://olake.io/docs/connectors/kafka)
   ```json
    {
        "bootstrap_servers": "localhost:9092, localhost:9093",
        "protocol": {
            "security_protocol": "PLAINTEXT"
        },
        "consumer_group_id": "test-consumer",
        "max_threads": 3
    }
```
- There are 4 security protocols:<br>
    - `PLAINTEXT`
        - Kafka cluster without any authentication and encryption.
    - `SSL`
        - Kafka cluster with TLS encryption (no SASL authentication).
        - Supports external certificates for custom CA or mTLS.
        - All certificate fields are optional (useful for AWS MSK where broker certificates are managed).
        ```json
        "protocol": {
            "security_protocol": "SSL",
            "tls_skip_verify": false,
            "ssl": {
                "server_ca": "-----BEGIN CERTIFICATE-----\nMII...\n-----END CERTIFICATE-----",
                "client_cert": "-----BEGIN CERTIFICATE-----\nMII...\n-----END CERTIFICATE-----",
                "client_key": "-----BEGIN PRIVATE KEY-----\nMII...\n-----END PRIVATE KEY-----",
            }
        }
        ```
        - For AWS MSK (no custom certificates needed):
        ```json
        "protocol": {
            "security_protocol": "SSL"
        }
        ```
    - `SASL_PLAINTEXT`
        - Kafka cluster with Simple Authentication and Security Layer i.e. authentication but no encription.
        - Requires SASL mechanism and SASL JAAS Configuration string. Supported are: 
            - PLAIN
            ```json
            "protocol": {
                "security_protocol": "SASL_PLAINTEXT",
                "sasl_mechanism": "PLAIN",
                "sasl_jaas_config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"TEST-USER\" password=\"TEST-PASS\";"
            },
            ```
            - SCRAM-SHA-512
            ```json
            "protocol": {
                "security_protocol": "SASL_PLAINTEXT",
                "sasl_mechanism": "SCRAM-SHA-512",
                "sasl_jaas_config": "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"TEST-USER\" password=\"TEST-PASS\";"
            },
            ```
    - `SASL_SSL`
        - Kafka cluster with Simple Authentication and Security Layer i.e. authentication and encryption using Secure Sockets Layer.
        - Supports external certificates for custom CA or TLS/SSL (optional).
        - Requires SASL mechanism and SASL JAAS Configuration string. Supported are: 
            - PLAIN
            ```json
            "protocol": {
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "PLAIN",
                "sasl_jaas_config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"TEST-USER\" password=\"TEST-PASS\";"
            },
            ```
            - SCRAM-SHA-512
            ```json
            "protocol": {
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "SCRAM-SHA-512",
                "sasl_jaas_config": "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"TEST-PASS\" password=\"TEST-PASS\";"
            },
            ```
            - With external certificates (TLS/SSL):
            ```json
            "protocol": {
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "PLAIN",
                "sasl_jaas_config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"TEST-USER\" password=\"TEST-PASS\";",
                "tls_skip_verify": false,
                "ssl": {
                    "server_ca": "-----BEGIN CERTIFICATE-----\nMII...\n-----END CERTIFICATE-----",
                    "client_cert": "-----BEGIN CERTIFICATE-----\nMII...\n-----END CERTIFICATE-----",
                    "client_key": "-----BEGIN PRIVATE KEY-----\nMII...\n-----END PRIVATE KEY-----"
                }
            },
            ```

## Commands
### Discover Command
The *Discover* command reads the topics and writes two files next to the source file:
- `available_streams.json`: every topic found, with the schema inferred from its messages.
- `selected_streams.json`: the topics to sync with their settings. A first discover selects every topic.

It also writes the same catalog as a single `streams.json`, the legacy format read by the deprecated `--streams` flag.
Set `topic_pattern` in the source file to discover only the topics whose names match that regular expression.

Set `client_rack` in the source file to read from the closest replica instead of the partition leader, which avoids cross-AZ transfer cost. It must match the `broker.rack` of the brokers in the same location (on Amazon MSK, the AZ ID, such as `use1-az1`), and the brokers need `replica.selector.class` set to `org.apache.kafka.common.replica.RackAwareReplicaSelector`. With no matching replica, OLake reads from the leader. The sync log names the rack each partition is read from: `INFO` when the rack is `client_rack`, `WARN` when it is not. It cannot tell which AZ OLake itself runs in.

On Amazon MSK:
1. Set `replica.selector.class` in a custom MSK configuration and apply it to the cluster. MSK sets `broker.rack` itself.
2. Set `client_rack` to the AZ ID (`use1-az1`), not the AZ name (`us-east-1a`).
3. Run OLake in that AZ. `client_rack` is a fixed value, so a pod that starts in another AZ still reads across AZs. On Amazon EKS with the OLake Helm chart, pin the job to the AZ:
   ```yaml
   global:
     jobProfiles:
       123: # job ID
         nodeSelector:
           topology.k8s.aws/zone-id: use1-az1
   ```
   The job cannot start while that AZ has no available node.

#### Usage
To run the Discover command, use the following syntax
   ```bash
   ./build.sh driver-kafka discover --config /kafka/examples/source.json
   ```

#### Example Response (Formatted)
After executing the Discover command, the two files look like this (shortened).

`selected_streams.json`:
```json
{
  "selected_streams": {
    "topics": [
      {
        "partition_regex": "",
        "stream_name": "Test-Topic1",
        "sync_mode": "strict_cdc"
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
        "name": "Test-Topic1",
        "namespace": "topics",
        "type_schema": { "properties": { ... } },
        "supported_sync_modes": ["strict_cdc"],
        "sync_mode": "strict_cdc",
        "default_stream_properties": { "normalization": false, "append_mode": true, "update_type": "pos" },
        ...
      }
    }
  ]
}
```

#### Configure Streams
Before running the Sync command, edit `selected_streams.json` and leave `available_streams.json` as discover wrote it.
An omitted `normalization`, `append_mode` or `update_type` follows the stream's `default_stream_properties`. Follow these steps:
- Remove Unnecessary Streams:<br>
   Remove the entries of the topics you do not want to sync. Only the topics listed in `selected_streams.json` are synced.

- Modify Each Stream:<br>
   For each stream you want to sync:<br>
   - Keep `sync_mode` as `strict_cdc`, the only mode Kafka supports:
      ```json
      "sync_mode": "strict_cdc"
      ```
   - `append_mode` is `true` by default for the Kafka driver. Set it to `false`, with `dedup_keys` naming the message fields that identify a record, to upsert instead of append when the destination supports upserts (such as Iceberg). Parquet always appends, even when `append_mode` is `false` and `dedup_keys` are set.

- Final Streams Example
<br> `normalization` determines that level 1 flattening is required. <br>
<br> The `append_mode` flag determines whether records can be written to the iceberg delete file. If set to true, no records will be written to the delete file. Know more about delete file: [Iceberg MOR and COW](https://olake.io/iceberg/mor-vs-cow) <br>
   `selected_streams.json`:
   ```json
   {
      "selected_streams": {
         "topics": [
               {
                  "partition_regex": "",
                  "stream_name": "Test-Topic1",
                  "sync_mode": "strict_cdc",
                  "normalization": false,
                  "append_mode": true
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

For Detailed overview check [here.](https://olake.io/docs/category/destinations-writers)

### Sync Command
The *Sync* command fetches data from Kafka and ingests it into the destination.
Supported Sync Mode: **strict_cdc**.
- Changes are streamed from the consumer group's committed offsets in the Kafka topics.
- To perform a **full load**, use a new consumer group ID that has never been used for the selected topics. This ensures that all data from the beginning of the topic is synced.
- If a `consumer_group_id` is provided in the configuration, it will be used for the sync process. Otherwise, OLake will automatically create a consumer group and manage the sync progress using it.
- The `threads_equal_total_partitions` mode, when enabled, ensures that the number of Kafka readers matches the total number of partitions in the topic. This configuration also ensures that the number of writers matches the number of readers, optimizing the sync process for parallelism and performance. In this, `max_threads` provided will be ignored.
- Readers that join with static group membership and a longer session timeout (used by OLake's managed offering, 30 minutes) need the broker's `group.max.session.timeout.ms` to allow it. Apache Kafka's default (30 minutes) does; some brokers, such as Redpanda, default lower and refuse the join.

```bash
./build.sh driver-kafka sync --config /Kafka/examples/source.json --available-streams /Kafka/examples/available_streams.json --selected-streams /Kafka/examples/selected_streams.json --destination /Kafka/examples/destination.json
```

To run sync with state
```bash
./build.sh driver-kafka sync --config /Kafka/examples/source.json --available-streams /Kafka/examples/available_streams.json --selected-streams /Kafka/examples/selected_streams.json --destination /Kafka/examples/destination.json --state /Kafka/examples/state.json
```


### State File
The State file is generated by the CLI command at the completion of a batch or the end of a sync. This file can be used to save the sync progress and later resume from a specific checkpoint.
#### State File Format
You can save the state in a `state.json` file using the following format:
```json
{
    "type": "STREAM",
    "global": {
        "state": {
            "consumer_group_id": "olake-consumer-group-{ulid}"
        },
        "streams": [
            "topics.Test-Topic1",
            "topics.Test-Topic2"
        ]
    }
}
```

Find more at [Olake Docs](https://olake.io/docs)