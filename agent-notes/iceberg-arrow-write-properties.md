---
name: iceberg-arrow-write-properties
kind: limitation
affects: ">=1.3.2"
fixed_in: ""
description: Load when Iceberg write_properties or a table's write.parquet.* properties, such as the compression codec or row group size, have no effect.
---

With `arrow_writes: true`, OLake ignores `write_properties` and the table's own `write.parquet.*` properties. Its page and row group limits do not apply either.

How to confirm: the destination config has `arrow_writes: true`.

Fix: turn `arrow_writes` off if you need these settings. Only new files change.

With `arrow_writes` off, `write_properties` wins over the table's own properties, and those win over OLake's defaults.

PR: https://github.com/datazip-inc/olake-go/pull/1638
