---
name: mariadb-cdc-timestamp-fraction
kind: limitation
affects: ">=1.0.0"
fixed_in: ""
description: Load when a MariaDB CDC sync writes `_cdc_timestamp` values whose microseconds differ from the source transaction time.
---

MariaDB's GTID event has no commit timestamp. OLake builds `_cdc_timestamp` from the source binlog header's whole second plus a microsecond fraction read from the clock at ingest, so the fraction is ingest resolution, not the source transaction's commit time.

Every row of one transaction shares the same `_cdc_timestamp`, the source's whole second is preserved (including when replaying a backlog), and values stay ordered across transactions within a second. Only the sub-second fraction is not from the source.

How to confirm: the source is MariaDB and the stream is synced in CDC mode.

Fix: none; MariaDB does not log a sub-second commit time.

PR: https://github.com/datazip-inc/olake-go/pull/1413
