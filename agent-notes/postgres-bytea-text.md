---
name: postgres-bytea-text
kind: limitation
affects: ">=1.0.0"
fixed_in: ""
description: Load when a Postgres bytea column lands as text such as \x89504e47ff, or a sync fails with "string field contains invalid UTF-8".
---

Before state version 12, OLake typed `bytea` as a string. Full load wrote the raw bytes and CDC wrote the text form of Postgres.
From state version 12, `bytea` is a binary column and both paths write the same bytes.
A sync that continues from an older state file keeps the string column, so its table does not change type half way.
CDC still writes the text form for a domain over `bytea`, and for `bytea[]`.

How to confirm: `version` in the state file is below 12.

Fix: run discover again, then sync without the old state file into a new or cleared table.
