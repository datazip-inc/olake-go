---
name: s3-json-array-validation
kind: by-design
affects: ">1.3.2"
fixed_in: ""
description: Load when an S3 JSON array sync reports a missing closing bracket or unexpected data after the array.
---

Discovery samples records to infer a schema, so it can succeed before sync detects a malformed end to the file. Check that the source object contains one complete JSON array followed only by whitespace. If the object is incomplete or contains multiple values, correct it before retrying the sync.

Issue: https://github.com/datazip-inc/olake-go/issues/1662
