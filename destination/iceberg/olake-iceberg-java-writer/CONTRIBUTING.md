# Contributing to Olake Iceberg Java Writer

Following instructions specifically apply to contributing to Iceberg writer code in this folder.

## 1. Architecture

The data flow in this project is as follows:

```
Golang Code  --gRPC-->  Java (This Project)  --Write to Iceberg-->  S3 + Iceberg Catalog
```

The Java component serves as a bridge between the Go code in Olake and Apache Iceberg. When changes are made to schemas or data, the Go code sends these through gRPC to the Java writer, which then manages the storage in Apache Iceberg tables.

## 2. Prerequisites

Before you begin development on the Java component, ensure you have:

- JDK 17 or higher
- Maven 3.6.3 or higher
- An IDE with Java support (VSCode with Java extensions recommended)
- Docker & Docker compose (for local testing)

## 3. Setting up the Olake Project

The Java writer is started by the Go code, so you need a working OLake build to test it.
Make sure `bash build.sh driver-<name> sync ...` runs a sync from the repo root before you change Java code.

## 4. Development Environment Setup for Java project

### Setup

In this mode, you run the Go code, which starts the Java process, and then attach a debugger to the Java process.

1. Open the Java code as a project in a separate IDE window.
2. One sync starts one Java process (port 50051) for all its streams. Select a single stream in `selected_streams.json` when you want breakpoints to hit for one table only.
   For a full-refresh stream, sync starts a JVM to drop the destination table and shuts it down before starting a second JVM for writes. Both wait for a debugger, so attach again after the drop JVM exits to debug the writing JVM.

#### Debugging Steps

1. Set the debug switch in the shell that runs the sync:
   ```bash
   export OLAKE_DEBUG_MODE=1
   ```
   The Go code then starts the JVM with `-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5005`.
   Every command that starts the writer uses debug mode, so a destination `check` (and `clear-destination`) also waits for a debugger. Unset the variable before running those.

2. Create a launch profile in your Java project, for example in VS Code:
   ```json
   {
       "type": "java",
       "name": "Attach Java (port 5005)",
       "request": "attach",
       "hostName": "localhost",
       "port": 5005,
       "projectName": "olake-iceberg-java-writer"
   }
   ```

3. Start the sync. The Java process waits for a debugger to attach before it runs.

4. Set breakpoints in your Java code where needed.

5. Run the "Attach Java" configuration to connect to the waiting Java process.

6. Once the debugger is attached, the Java process continues and hits your breakpoints.

#### After Making Changes to Java code

Delete the old root JAR, then rebuild, both from the repo root:
```bash
rm -f olake-iceberg-java-writer.jar
make iceberg.jar
```
It runs `mvn clean package` (or Maven in Docker when `mvn` is not installed) and copies the JAR to the repo root `olake-iceberg-java-writer.jar`.
The Go code uses that root copy before `target/`, so a plain `mvn package` leaves an older root JAR in use.
`make iceberg.jar` does nothing when the `target/` JAR is already up to date, so it does not replace that old root JAR. Deleting it first makes the Go code use the `target/` JAR.
`bash build.sh driver-<name> sync ...` runs `make iceberg.jar` for you when the destination config is Iceberg.

The gRPC contract is `src/main/resources/record_ingest.proto` here and `destination/iceberg/proto/records_ingest.proto` on the Go side.
The generated code of both sides is committed. Change both `.proto` files together and regenerate both sides.

## 5. Testing

Unit tests:
```bash
mvn -f destination/iceberg/olake-iceberg-java-writer/pom.xml test
```

End to end with a sync:

1. Start the local Iceberg stack from the repo root:
   ```shell
   make olake.destination.all.start
   ```

2. Configure the JDBC catalog in your destination config:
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
       "aws_secret_key": "password"
     }
   }
   ```

3. Run the sync.

### Verifying Data

To verify the data was properly stored:
```shell
# Connect to the spark-iceberg container
docker exec -it spark-iceberg bash

# Start spark-sql (rerun it if error occurs)
spark-sql

# Query in format select * from catalog_name.iceberg_db_name.table_name
select * from olake_iceberg.olake_iceberg.<table_name>;
```
## 6. Getting Help
For any questions or issues specifically related to the Iceberg Java Writer, you can:
1. Check `destination/iceberg/README.md` for writer settings and catalogs
2. Join the [Olake Slack channel](https://join.slack.com/t/getolake/shared_invite/zt-2usyz3i6r-8I8c9MtfcQUINQbR7vNtCQ) for community support
3. Submit an issue on the [GitHub repository](https://github.com/datazip-inc/olake-go/issues)