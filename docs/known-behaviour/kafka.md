# Known behaviour: Kafka driver

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-KAFKA-0001 – Wire-format messages are read as JSON when `schema_registry` is not set

- **By design:** a message alone does not say whether it is JSON or Avro, because JSON has no fixed schema. Without a schema registry, `messageToDecode` strips the 5-byte Confluent header and reads the rest as JSON.
- **Where:** `drivers/kafka/internal/cdc.go:479` (`messageToDecode`), check at line 483.
- **Example:** a message starts with the magic byte and a 4-byte schema ID, and the config has no `schema_registry`. The 5 bytes are removed and the rest is parsed as JSON. To decode Avro, set `schema_registry`.
- **When it IS a genuine bug:** a message decodes without error into wrong values; the same happens with `schema_registry` configured; the behaviour changed after an upgrade.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/1239

## OKB-KAFKA-0002 – A rebalance stops the sync gracefully and commits only what was processed

- **By design:** on a consumer group rebalance the sync stops gracefully. The committed offset is the last record that was processed, not the end offset of the partition. The next sync resumes from the committed offset, so later records are still read.
- **Where:** `pkg/kafka/reader.go:316` (stores `gracefulExit`), `pkg/kafka/reader.go:359` (warning), `drivers/kafka/internal/cdc.go:350` (processing stops).
- **Example:** a partition ends at offset 500. A rebalance happens after record 99 was processed. The commit covers records up to 99. The next sync reads from record 100.
- **When it IS a genuine bug:** an offset is committed that is past the last record written to the destination; the next sync does not resume from the committed offset.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/1240

## OKB-KAFKA-0003 – The exit mode is shared by all readers and is not reset after a rebalance

- **By design:** after a rebalance the partition assignments of all readers may no longer be valid. Every reader must stop, or records could be processed twice. The sync is then retried, and static membership prevents another rebalance during the retry.
- **Where:** `pkg/kafka/types.go:41` (`exitMode`), checked at `drivers/kafka/internal/cdc.go:350`.
- **Example:** three readers run. One sees a rebalance. All three stop before their next poll or record.
- **When it IS a genuine bug:** a reader keeps consuming after the exit mode is set; the exit mode is set without a rebalance or a lost partition.
- **Evidence:** https://github.com/datazip-inc/olake-go/issues/1241
