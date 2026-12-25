# Known behaviour: common code (types, writers, protocol, JDBC, Iceberg, Parquet, utils)

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-TYPES-0001 – Decimals wider than 38 digits become doubles

- **By design:** `NumericOf` maps a source decimal to `decimal(p,s)` only when Iceberg can hold it. Iceberg and Spark store at most 38 digits, so a wider decimal is written as a double. On an older state version every decimal stays a double, so an existing destination column keeps its type.
- **Where:** `types/decimal.go:12` (`MaxDecimalPrecision = 38`) and `:26` (`NumericOf`).
- **Example:** a `NUMERIC(38,10)` column is written as `decimal(38,10)`. A `NUMERIC(50,10)` column is written as a double.
- **When it IS a genuine bug:** a decimal of 38 digits or fewer is written as a double on a state version that supports decimals.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4455962272

## OKB-TYPES-0002 – A decimal above 18 digits keeps its DECIMAL annotation in Parquet

- **By design:** a decimal above 18 digits is stored as a fixed-length byte array. The DECIMAL(P,S) annotation is part of the type that `signedDecimal` embeds, so the column is still a decimal for a reader.
- **Where:** `types/decimal.go:50-51`.
- **Example:** a `decimal(20,4)` column in a Parquet file is read by Spark as `decimal(20,4)`.
- **When it IS a genuine bug:** a query engine reads such a column as raw bytes.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4549789167

## OKB-TYPES-0003 – `fixed_binary` reads `params[0]` without a bounds check

- **By design:** the `fixed_binary` type always has exactly one positive width (`validFixedBinary`). MySQL discover is the only producer and writes one width per column, so the constructor always receives one parameter.
- **Where:** `types/fixed_binary.go:20`, check in `types/fixed_binary.go:15-16`.
- **Example:** a MySQL `BINARY(16)` column becomes `fixed_binary(16)`. The constructor receives the one parameter `16`.
- **When it IS a genuine bug:** a second driver starts to produce `fixed_binary`, or a panic at this line is seen in a real sync.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1137#discussion_r4284061625

## OKB-PARQUET-0001 – A changed `BINARY(n)` width fails the sync until discover is run again

- **By design:** a width change is a schema change. Iceberg has no promotion from `fixed[n]` to `binary`, and both Iceberg writers reject the change in the same way. After an `ALTER` on the source, the user runs discover again.
- **Where:** `destination/parquet/parquet.go:257-264` (`checkFixedWidths`).
- **Example:** a column is changed from `BINARY(16)` to `BINARY(32)`. The sync fails with `holds exactly 16 bytes, got 32` until discover is run again.
- **When it IS a genuine bug:** the sync still fails after discover was run again with the new width.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1137#discussion_r4311868964

## OKB-ICEBERG-0001 – Decimal truncate width is applied at the column's scale

- **By design:** the Iceberg spec applies the truncate width W at the scale of the column. Iceberg Java's `TruncateDecimal` floors the unscaled value by the width in the same way.
- **Where:** `destination/iceberg/arrow-writer/transforms.go:245` (`truncateTransform`).
- **Example:** with W = 50 and scale 2, the value 10.65 gives the partition value 10.50.
- **When it IS a genuine bug:** a partition value differs from what Iceberg Java computes for the same input.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4455962132

## OKB-ICEBERG-0002 – `fixed[n]` partition values are sent as `ByteBuffer`

- **By design:** Iceberg's `PartitionData.set` copies any `ByteBuffer` into a `byte[]` (Iceberg 1.10.2). Sending a `ByteBuffer` is therefore correct.
- **Where:** `destination/iceberg/olake-iceberg-java-writer/src/main/java/io/olake/iceberg/tableoperator/IcebergTableOperator.java:658`.
- **Example:** an identity partition on a `fixed[16]` column commits. The test `TestMySQLBinarySync/partition` covers this path.
- **When it IS a genuine bug:** a commit with a `fixed[n]` identity partition fails or writes a wrong partition value.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1137#discussion_r4284744278

## OKB-ICEBERG-0003 – A stored value equal to the unavailable-value placeholder is kept

- **By design:** a real source value that equals the placeholder `__olake_unavailable_value__` is written back as that same string. The destination still holds the source value. Only the count of unresolved values is off.
- **Where:** `constants/constants.go:98`.
- **Example:** a Postgres text column holds the literal text `__olake_unavailable_value__`. The destination row holds the same text.
- **When it IS a genuine bug:** the destination ends with a value different from the source value.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1264#discussion_r4503519556

## OKB-WRITER-0001 – The flush loop relies on the resolver filling at least one record

- **By design:** the flush loop has no guard for a resolver that returns 0. It does not need one. The only resolver always fills the first record: its early return is guarded by `idx > 0`. It returns 0 only together with an error, and the loop stops on an error. The loop never passes an empty batch.
- **Where:** loop in `destination/writers.go:293-311`, contract in `destination/interface.go:40`, guard in `destination/iceberg/unavailable_values.go:75`. The test `TestRecoverUnavailableValuesPrefixStaysWithinLimit` asserts a positive result.
- **Example:** 40 records with a limit of 300 bytes are recovered a few records at a time. Every call returns 1 or more. A first record that alone is larger than the limit is returned alone.
- **When it IS a genuine bug:** a second resolver is added that can return 0 without an error, or a real sync hangs in this loop.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1264#discussion_r4503519562

## OKB-PROTOCOL-0001 – `clear-destination` also fails on a stream with an invalid update type or write mode

- **By design:** `clear-destination` validates the selected streams with the same function as sync. A stream with an invalid update type or write mode fails the command.
- **Where:** `protocol/sync.go:249-254`, called from `protocol/clear.go:44`.
- **Example:** three streams are selected and one has an update type the destination does not support. `clear-destination` fails with `has an invalid update type`.
- **When it IS a genuine bug:** `clear-destination` fails for a catalog in which every selected stream is valid.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1264#discussion_r4565939822

## OKB-INCREMENTAL-0001 – The 2PC recovery branch keeps the cursor as stored

- **By design:** the recovery branch copies the cursor from the 2PC metadata and returns before any row is read. The value only goes through `FormatCursorValue`, which returns strings unchanged. State and 2PC metadata keep the same value, and the next sync decodes it.
- **Where:** `drivers/abstract/incremental.go:133`.
- **Example:** a binary cursor is stored as a hex string in the metadata. After a recovery the state holds the same hex string. The next sync decodes it to bytes.
- **When it IS a genuine bug:** after a recovery, the next incremental sync skips or repeats rows on a binary cursor column.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1183#discussion_r4243066650

## OKB-INCREMENTAL-0002 – Incremental sync needs a cursor column that only grows

- **By design:** incremental sync reads rows with a cursor value above the saved cursor. The cursor column must be one that grows with every new or changed row, such as `updated_at`.
- **Example:** the saved cursor is `updated_at = 2026-01-10`. A new row with `updated_at = 2026-01-05` is not read.
- **When it IS a genuine bug:** a row with a cursor value higher than the saved cursor is skipped.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/691

## OKB-JDBC-0001 – The binary filter literal `X'..'` is written without a driver check

- **By design:** a `[]byte` filter value is written as a MySQL hex literal. Only MySQL discover maps a column to binary, so no other driver reaches this branch.
- **Where:** `pkg/jdbc/jdbc.go:1440-1448`.
- **Example:** a filter on a MySQL `BINARY(2)` column with the bytes `0a 1b` produces the SQL literal `X'0a1b'`.
- **When it IS a genuine bug:** another driver maps a column to `types.Binary` and a filter on it fails.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1137#discussion_r4312649996

## OKB-UTILS-0001 – `binary.Append` returns two values

- **By design:** `binary.Append` returns `([]byte, error)` since Go 1.23. The repository builds with a newer Go version.
- **Where:** `utils/typeutils/reformat.go:202`.
- **Example:** `b, err := binary.Append(nil, binary.NativeEndian, v)` compiles.
- **When it IS a genuine bug:** the build fails on the Go version in `go.mod`.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1079#discussion_r4294927631

## OKB-UTILS-0002 – S3 mode downloads config files into the temp folder

- **By design:** files given as `s3://` paths are downloaded into `os.TempDir()` of the process. Each job runs in a fresh container, and the config and destination steps run in separate pods. No other job or user shares that folder.
- **Where:** `utils/s3_utils.go:73`.
- **Example:** a job started with `--config s3://bucket/job/config.json` downloads the file into the temp folder of its own container.
- **When it IS a genuine bug:** two OLake processes share one filesystem by design of a supported deployment.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1061#discussion_r4193312561

## OKB-UTILS-0003 – `*_path` certificate fields are ignored unless `cert_source` is "path"

- **By design:** `cert_source` chooses where certificates come from. With "inline" (the default) the PEM content fields are used. With "path" the files at `server_ca_path`, `client_cert_path` and `client_key_path` are read.
- **Where:** `utils/ssl.go:42-43` (field comment) and `utils/ssl.go:69` (`LoadCertFiles`).
- **Example:** with `cert_source` not set and `server_ca_path: /certs/ca.pem`, the file is not read. With `cert_source: "path"` it is read.
- **When it IS a genuine bug:** `cert_source` is "path" and the files are not loaded.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1296#discussion_r4398638905

## OKB-ICEBERG-0004 – A Nessie catalog needs the `/iceberg` endpoint, not `/api/v2`

- **By design:** OLake speaks the Iceberg REST API. `/api/v2` is Nessie's own Git-style API, not the Iceberg REST API.
- **Example:** `http://nessie:19120/iceberg` works. `http://nessie:19120/api/v2` does not.
- **When it IS a genuine bug:** the `/iceberg` endpoint is configured and writes still return 404.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/620
