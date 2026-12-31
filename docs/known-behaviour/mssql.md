# Known behaviour: MSSQL driver

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-MSSQL-0001 – The prerequisite check requires the CDC capture job, although sync can run without it

- **By design:** in CDC mode the check `cdc_capture_job` is required. A sync can start without access to `msdb`, but this check is the only place that catches a missing capture job. Without a capture job the change tables are never filled and the sync reads nothing, with no error. The check is skipped on a read replica.
- **Where:** `drivers/mssql/internal/prerequisites.go:43`.
- **Example:** a CDC config has no capture job, or no `SELECT` on `msdb.dbo.cdc_jobs`. The test connection fails on `cdc_capture_job`.
- **When it IS a genuine bug:** the check fails while the capture job exists and `SELECT` on `msdb.dbo.cdc_jobs` is granted.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1234#discussion_r4255342074
