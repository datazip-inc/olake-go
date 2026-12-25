# Known behaviour index

Behaviour that is not a bug but by design. One line per item. Open the file for the reason, an example, and when it IS a genuine bug.

## docs/known-behaviour/common.md
- OKB-TYPES-0001 – Decimals wider than 38 digits become doubles
- OKB-TYPES-0002 – A decimal above 18 digits keeps its DECIMAL annotation in Parquet
- OKB-TYPES-0003 – `fixed_binary` reads `params[0]` without a bounds check
- OKB-PARQUET-0001 – A changed `BINARY(n)` width fails the sync until discover is run again
- OKB-ICEBERG-0001 – Decimal truncate width is applied at the column's scale
- OKB-ICEBERG-0002 – `fixed[n]` partition values are sent as `ByteBuffer`
- OKB-ICEBERG-0003 – A stored value equal to the unavailable-value placeholder is kept
- OKB-WRITER-0001 – The flush loop relies on the resolver filling at least one record
- OKB-PROTOCOL-0001 – `clear-destination` also fails on a stream with an invalid update type or write mode
- OKB-INCREMENTAL-0001 – The 2PC recovery branch keeps the cursor as stored
- OKB-INCREMENTAL-0002 – Incremental sync needs a cursor column that only grows
- OKB-JDBC-0001 – The binary filter literal `X'..'` is written without a driver check
- OKB-UTILS-0001 – `binary.Append` returns two values
- OKB-UTILS-0002 – S3 mode downloads config files into the temp folder
- OKB-UTILS-0003 – `*_path` certificate fields are ignored unless `cert_source` is "path"
- OKB-ICEBERG-0004 – A Nessie catalog needs the `/iceberg` endpoint, not `/api/v2`

## docs/known-behaviour/kafka.md
- OKB-KAFKA-0001 – Wire-format messages are read as JSON when `schema_registry` is not set
- OKB-KAFKA-0002 – A rebalance stops the sync gracefully and commits only what was processed
- OKB-KAFKA-0003 – The exit mode is shared by all readers and is not reset after a rebalance

## docs/known-behaviour/postgres.md
- OKB-POSTGRES-0001 – `preserve_toast_values` works with pgoutput only, not with wal2json
- OKB-POSTGRES-0002 – `money` columns stay strings; the shared MONEY-to-decimal rule does not apply
- OKB-POSTGRES-0003 – The check `name == "NUMERIC"` is correct; pgx reports upper-case type names
- OKB-POSTGRES-0004 – In pgoutput, the old tuple lines up with the relation by position

## docs/known-behaviour/oracle.md
- OKB-ORACLE-0001 – `NUMBER(p,s)` as `decimal(p,s)` is exact; go-ora returns text, not float64
- OKB-ORACLE-0002 – A bare `NUMBER` does not fall into the int32 case
- OKB-ORACLE-0003 – Scale -1 is not reached on the read path; the float marker arrives as 255

## docs/known-behaviour/mysql.md
- OKB-MYSQL-0001 – Scanning `mysql.rds_configuration.value` into `sql.NullFloat64` works
- OKB-MYSQL-0002 – Cancelling a sync does not stop a query that is already running

## docs/known-behaviour/mongodb.md
- OKB-MONGODB-0001 – The CDC prerequisite check needs change-stream access on the whole database
- OKB-MONGODB-0002 – A resumed backfill keeps the chunks stored in state and does not split again

## docs/known-behaviour/mssql.md
- OKB-MSSQL-0001 – The prerequisite check requires the CDC capture job, although sync can run without it

