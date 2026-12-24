---
name: telemetry-five-second-wait
kind: limitation
affects: ">=0.1.2"
fixed_in: ""
description: Load when you time or benchmark OLake, or when a sync or discover logs "wait 5 seconds cleanup in progress".
---

`sync` and `discover` wait 5 seconds at the end, so that their usage events can go out.
`Seconds Elapsed` and `Speed` in `stats.json` include the wait, so a short sync looks much slower than it is: on v1.3.2, a 1,000-row sync reported 5.4 seconds, 5 of them this wait.

How to confirm: the log has `Sync completed, wait 5 seconds cleanup in progress...` or `Discover completed, wait 5 seconds cleanup in progress...`.

Fix: subtract 5 seconds from each timed run, and work out the speed from the result.
Leave telemetry on: turning it off is the user's decision, for a benchmark too.

PR: https://github.com/datazip-inc/olake-go/pull/290
