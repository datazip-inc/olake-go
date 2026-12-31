# Known behaviour: MongoDB driver

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-MONGODB-0001 – The CDC prerequisite check needs change-stream access on the whole database

- **By design:** in CDC mode OLake requires change-stream access on the database (`find` and `changeStream`, for example the `read` role) and checks it at test connection. The test connection does not know which collections will be selected. A check on one collection could pass and the sync could then fail on another collection. The check fails early with a clear requirement instead.
- **Where:** `drivers/mongodb/internal/prerequisites.go:43-44` (database-level `Watch`), required at `:28`. The CDC reader uses `collection.Watch` (`drivers/mongodb/internal/cdc.go:116` and `:244`).
- **Example:** a user has a role limited to the collection `orders`. The test connection fails on `change_streams`, although a watch on `orders` alone would work.
- **When it IS a genuine bug:** the check fails for a user that has `find` and `changeStream` on the database; the check passes and CDC then fails with "not authorized" on a collection of that database.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1234#discussion_r4255342030

## OKB-MONGODB-0002 – A resumed backfill keeps the chunks stored in state and does not split again

- **By design:** a backfill splits a collection into chunks only when the state holds none. A resumed sync reuses the stored chunks. OLake does not force a new split after an upgrade, because a new split of a partly finished state reads the finished chunks again (duplicates and a large re-read). For a stream whose stored chunks are incomplete, a full resync is the fix.
- **Where:** `drivers/abstract/backfill.go:19` (stored chunks are read first) and `:22` (`GetOrSplitChunks` only when there are none).
- **Example:** an older version stored chunks that cover only the ObjectID range of a collection with mixed `_id` types. After an upgrade, a resumed sync still reads only those chunks. A full resync reads every document.
- **When it IS a genuine bug:** a backfill that starts with no chunks in state on the current version leaves out documents of a collection with mixed `_id` types; documents are still missing after a full resync.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1412#discussion_r4629380235
