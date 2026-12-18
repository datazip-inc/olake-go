# Known behaviour: Postgres driver

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-POSTGRES-0001 – `preserve_toast_values` works with pgoutput only, not with wal2json

- **By design:** wal2json is deprecated in OLake. The wal2json replicator does not handle `preserve_toast_values`. Only the pgoutput replicator does.
- **Where:** `drivers/postgres/internal/waljs/replicator.go:129`.
- **Example:** a wal2json slot with `preserve_toast_values: true` does not recover an unchanged TOAST value (a large column value that Postgres leaves out of a change event). A pgoutput slot does.
- **When it IS a genuine bug:** unchanged TOAST values are lost with the pgoutput plugin while `preserve_toast_values` is true.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1264#discussion_r4258718667

## OKB-POSTGRES-0002 – `money` columns stay strings; the shared MONEY-to-decimal rule does not apply

- **By design:** `money` is mapped to string. pgx v5.9.2 registers no money type and reports the type name of a money column as the OID "790", not "MONEY". The shared JDBC rule for MONEY therefore never runs for Postgres, and schema and values agree.
- **Where:** `drivers/postgres/internal/datatype_conversion.go:67`.
- **Example:** a `money` column is discovered as string and written as string.
- **When it IS a genuine bug:** a Postgres `money` column arrives in the destination as a decimal or with a changed value.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4455962212

## OKB-POSTGRES-0003 – The check `name == "NUMERIC"` is correct; pgx reports upper-case type names

- **By design:** the standard library adapter of pgx v5.9.2 upper-cases the type name (`strings.ToUpper(dt.Name)`). A numeric column reports `NUMERIC`, so the upper-case comparison matches.
- **Where:** `drivers/postgres/internal/datatype_conversion.go:112`.
- **Example:** a `numeric(18,4)` column reports `NUMERIC` and is written as `decimal(18,4)`.
- **When it IS a genuine bug:** a `numeric(p,s)` column is written as a double or a string on a state version that supports decimals.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4549190915

## OKB-POSTGRES-0004 – In pgoutput, the old tuple lines up with the relation by position

- **By design:** Postgres builds the key-only ('K') old tuple with every column of the table and sets the non-key columns to NULL. The old tuple therefore has the same column positions as the relation, and reading it by the same index is correct. Checked on Postgres 15.
- **Where:** `drivers/postgres/internal/waljs/pgoutput.go:179-180`.
- **Example:** a table has the columns `id`, `name`, `payload` with `id` as key. The 'K' old tuple has three entries: the `id` value, NULL, NULL.
- **When it IS a genuine bug:** a real UPDATE writes a value from one column into another column.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1264#discussion_r4503519572
