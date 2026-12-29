---
name: mssql-hierarchyid
kind: by-design
affects: ">=1.0.0"
fixed_in: ""
description: Load when a SQL Server hierarchyid column appears as hexadecimal text in the destination.
---

OLake writes SQL Server `hierarchyid` values as hexadecimal strings. For example, `/1/` arrives as `58`.
Run `SELECT node.ToString() FROM dbo.nodes` in SQL Server to see paths as text.

Snapshot chunking can use a single `hierarchyid` primary key or configured chunk column and compares the bounds in SQL Server's native hierarchy order. Composite chunk keys containing `hierarchyid` and incremental `hierarchyid` cursors are outside this support.

See [issue #779](https://github.com/datazip-inc/olake-go/issues/779).
