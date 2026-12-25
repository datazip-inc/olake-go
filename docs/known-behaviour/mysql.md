# Known behaviour: MySQL driver

The behaviour below is not a bug. It is by design or a known limit. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-MYSQL-0001 – Scanning `mysql.rds_configuration.value` into `sql.NullFloat64` works

- **By design:** the column is text, and `database/sql` converts a string or `[]byte` value into a float destination itself (`convertAssign` uses `strconv.ParseFloat`).
- **Where:** `drivers/mysql/internal/prerequisites.go:116`.
- **Example:** the value `[]byte("168")` scans into `sql.NullFloat64` as `{168 true}`.
- **When it IS a genuine bug:** the value is not a number and the error is hidden instead of logged.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1234#discussion_r4258892420

## OKB-MYSQL-0002 – Cancelling a sync does not stop a query that is already running

- **Known limit:** a MySQL query that is already running is not ended at once by a cancel. It stops when the current scan operation completes.
- **Example:** a sync is cancelled while a chunk query runs. That query runs to the end of its scan. No new chunk is started.
- **When it IS a genuine bug:** the sync keeps reading new chunks after the cancel.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/955
