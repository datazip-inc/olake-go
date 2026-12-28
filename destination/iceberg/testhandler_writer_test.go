package iceberg

import (
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
)

// TestIcebergWriteTypes writes one row to a table with a column, and a partition field, of each
// type, and reads both back.
func TestIcebergWriteTypes(t *testing.T) {
	const price = "-1234567890123456789012345678.0123456789"
	exactPrice, _ := new(big.Rat).SetString(price)
	testCases := []struct {
		name string
		// columns are the Iceberg types of the table's columns besides the olake ones.
		columns   map[string]string
		partition []destination.PartitionField
		values    map[string]any
		// want is the row as it reads back, and wantPartition the values its file is partitioned by.
		want          map[string]any
		wantPartition map[string]any
		wantFolder    string
	}{
		{
			// Not partitioned by digest: Iceberg's Java library stores a fixed partition value in a form only it can read.
			name: "every column type, partitioned by each and the sync day",
			columns: map[string]string{
				"flag": "boolean", "small": "int", "big": "long", "ratio": "float", "share": "double", "price": "decimal(38, 10)",
				"seen": "timestamptz", "wall": "timestamp", "born": "date", "label": "string", "blob": "binary", "digest": "fixed[4]",
				"missing": "long",
			},
			partition: slices.Concat(
				partitionBy("identity", "flag", "small", "big", "ratio", "share", "price", "seen", "wall", "born", "label", "blob", "missing"),
				partitionBy("day", constants.OlakeTimestamp)),
			values: map[string]any{
				"flag": true, "small": int32(7), "big": int64(42), "ratio": float32(1.5), "share": 2.5, "price": price,
				"seen": time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC), "wall": time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
				"born": time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), "label": "abc",
				"blob": []byte{0xff, 0x00, 0x80}, "digest": []byte{0xff, 0x00, 0x80, 0x41},
			},
			want: map[string]any{
				"flag": true, "small": 7.0, "big": 42.0, "ratio": 1.5, "share": 2.5, "price": price,
				"seen": "2024-01-02T03:04:05.123456Z", "wall": "2024-01-02T03:04:05.123456", "born": "1969-12-31", "label": "abc",
				"blob": "/wCA", "digest": "/wCAQQ==", "missing": nil,
			},
			wantPartition: map[string]any{
				"flag": true, "small": int32(7), "big": int64(42), "ratio": float32(1.5), "share": 2.5, "price": exactPrice,
				"seen": time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC), "wall": time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
				"born": time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), "label": "abc", "blob": []byte{0xff, 0x00, 0x80}, "missing": nil,
				"_olake_timestamp_day": time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC),
			},
			wantFolder: "flag=true/small=7/big=42/ratio=1.5/share=2.5/",
		},
		{
			// The values are the ones Iceberg's Java library computes for this row.
			name: "the bucket, truncated value and time unit that Iceberg's Java library computes",
			columns: map[string]string{
				"small": "int", "big": "long", "price": "decimal(9, 2)", "label": "string", "blob": "binary", "digest": "fixed[4]",
				"born": "timestamptz", "joined": "timestamptz", "seen": "timestamptz",
			},
			partition: slices.Concat(
				partitionBy("bucket[16]", "small", "big", "price", "label", "blob", "digest", "born"),
				partitionBy("truncate[10]", "small", "big", "price"),
				partitionBy("truncate[2]", "label", "blob"),
				partitionBy("year", "born"), partitionBy("month", "joined"), partitionBy("hour", "seen")),
			values: map[string]any{
				"small": int32(-7), "big": int64(-7), "price": "-14.25", "label": "日本語",
				"blob": []byte{0xff, 0x00, 0x80}, "digest": []byte{0xff, 0x00, 0x80, 0x41},
				"born":   time.Date(1960, 2, 29, 1, 30, 0, 123456000, time.UTC),
				"joined": time.Date(1969, 11, 30, 23, 59, 59, 999999000, time.UTC),
				"seen":   time.Date(2024, 1, 2, 3, 59, 59, 999999000, time.UTC),
			},
			want: map[string]any{
				"small": -7.0, "big": -7.0, "price": "-14.25", "label": "日本語", "blob": "/wCA", "digest": "/wCAQQ==",
				"born": "1960-02-29T01:30:00.123456Z", "joined": "1969-11-30T23:59:59.999999Z", "seen": "2024-01-02T03:59:59.999999Z",
			},
			wantPartition: map[string]any{
				"small_bucket": int32(5), "big_bucket": int32(5), "price_bucket": int32(14), "label_bucket": int32(7),
				"blob_bucket": int32(5), "digest_bucket": int32(7), "born_bucket": int32(13),
				"small_trunc": int32(-10), "big_trunc": int64(-10), "price_trunc": big.NewRat(-143, 10), "label_trunc": "日本",
				"blob_trunc": []byte{0xff, 0x00}, "born_year": int32(-10), "joined_month": int32(-2), "seen_hour": int32(473379),
			},
			wantFolder: "small_bucket=5/big_bucket=5/price_bucket=14/label_bucket=7/blob_bucket=5/digest_bucket=7/born_bucket=13/" +
				"small_trunc=-10/big_trunc=-10/price_trunc=-14.30/label_trunc=%E6%97%A5%E6%9C%AC/blob_trunc=%2FwA%3D/" +
				"born_year=1960/joined_month=1969-11/seen_hour=2024-01-02-03/",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			columns := make([]arrow.Field, 0, len(tc.columns))
			for name, icebergType := range tc.columns {
				columns = append(columns, arrow.Field{Name: name, Type: iceType(t, icebergType), Nullable: true})
			}
			shared := newSharedTable(t, types.UpdateTypeEquality, columns...)
			shared.settings.Partition = tc.partition
			table := shared.open(t)
			values := map[string]any{constants.OlakeID: "1", constants.OpType: "r",
				constants.OlakeTimestamp: time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC)}
			want := map[string]any{constants.OlakeID: "1", constants.OpType: "r", constants.OlakeTimestamp: "2024-03-05T07:08:09Z", constants.CdcTimestamp: nil}
			for name := range tc.columns {
				values[name], want[name] = tc.values[name], tc.want[name]
			}
			cells := make([][]any, 0, table.Schema().NumFields())
			for _, field := range table.Schema().Fields() {
				cells = append(cells, []any{values[field.Name]})
			}

			writer, _ := shared.writer(t, table, "chunk", true)
			require.NoError(t, writer.Write(t.Context(), buildRecord(t, memory.DefaultAllocator, table.Schema(), cells...)))
			require.NoError(t, writer.Commit(t.Context(), nil))

			files := shared.Files(t)
			require.Equal(t, []map[string]any{want}, files.Live)
			require.Len(t, files.Partitions, 1)
			for path, partition := range files.Partitions {
				require.Equal(t, tc.wantPartition, partition)
				require.Contains(t, path, "/users/data/"+tc.wantFolder)
			}
		})
	}
}

// TestIcebergPartitionTimeEdges: the day and hour partitions of instants before 1970 and at both
// ends of the range.
func TestIcebergPartitionTimeEdges(t *testing.T) {
	t.Parallel()
	const secondsPerHour, secondsPerDay = 3600, 24 * 3600
	instants := []time.Time{
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1900, 3, 1, 5, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2000, 2, 29, 23, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
	}
	// The day and the hours since 1970 of each instant's partition, and the folder of its file.
	type partition struct {
		day    time.Time
		hour   int32
		folder string
	}
	want := map[string]partition{}
	rows := make([]testRow, len(instants))
	for i, at := range instants {
		id := fmt.Sprintf("k%d", i)
		rows[i] = testRow{constants.OlakeID: id, "born": at, "seen": at}
		day, hour := at.Truncate(secondsPerDay*time.Second), at.Truncate(secondsPerHour*time.Second)
		want[id] = partition{day: day, hour: int32(hour.Unix() / secondsPerHour), // #nosec G115 -- year 9999 fits
			folder: "born_day=" + day.Format("2006-01-02") + "/seen_hour=" + hour.Format("2006-01-02-15") + "/"}
	}
	require.Equal(t, int32(-1), want["k2"].hour, "the hour before 1970")
	require.Equal(t, want["k2"], want["k3"], "both sit in the hour before 1970")

	shared := newSharedTable(t, types.UpdateTypeEquality, tsCol("born"), tsCol("seen"))
	shared.settings.Partition = slices.Concat(partitionBy("day", "born"), partitionBy("hour", "seen"))
	shared.backfill(t, shared.open(t), "chunk", rows...)

	files := shared.Files(t)
	require.Len(t, files.Data, len(instants)-1, "one file per partition")
	require.Len(t, files.Locations, len(instants))
	for id, location := range files.Locations {
		require.Equal(t, map[string]any{"born_day": want[id].day, "seen_hour": want[id].hour}, files.Partitions[location.FilePath], id)
		require.Contains(t, location.FilePath, "/data/"+want[id].folder)
	}
}

// TestIcebergUpsert runs a stream's syncs in each update type: a backfill, a CDC unit whose inserts
// may repeat the backfill's rows, and one after it.
func TestIcebergUpsert(t *testing.T) {
	for _, mode := range updateTypes {
		for name, partition := range map[string][]destination.PartitionField{"": nil, ", partitioned": partitionBy("identity", "s")} {
			t.Run(string(mode)+name, func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, mode, intCol("n"), strCol("s"))
				shared.settings.Partition = partition
				table := shared.open(t)
				row := func(id, op string, n int) testRow { // a key stays in its partition
					return testRow{constants.OlakeID: id, constants.OpType: op, "n": n, "s": map[bool]string{true: "x", false: "y"}[id < "c"]}
				}
				shared.backfill(t, table, "chunk", row("a", "r", 1), row("b", "r", 2), row("c", "r", 3))
				require.Equal(t, []string{"a:r:1", "b:r:2", "c:r:3"}, shared.liveRows(t, "n"))

				writer, state := shared.writer(t, table, "cdc-1", false)
				require.Equal(t, new(true), state.DedupInserts, "right after a backfill an insert may repeat its row")
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(),
					row("a", "c", 10), // the backfill read this insert already
					row("b", "u", 20),
					row("c", "d", 3),
					row("d", "c", 4),
					row("e", "u", 5), // an update of a row the table never had
					row("f", "u", 6),
					row("f", "u", 7), // the key again in one record
				)))
				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "1")))
				want := []string{"a:c:10", "b:u:20", "c:d:3", "d:c:4", "e:u:5", "f:u:7"}
				require.Equal(t, want, shared.liveRows(t, "n"))

				writer, state = shared.writer(t, table, "cdc-2", false)
				require.Equal(t, new(false), state.DedupInserts)
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("h", "c", 8), row("g", "c", 9), row("b", "u", 21))))
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("h", "d", 8))))
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("h", "c", 80)))) // inserted again in one unit
				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "2")))
				want = []string{"a:c:10", "b:u:21", "c:d:3", "d:c:4", "e:u:5", "f:u:7", "g:c:9", "h:c:80"}
				files := shared.Files(t)
				require.Equal(t, want, rowTexts(files.Live, constants.OlakeID, constants.OpType, "n"))

				for location, stored := range files.Rows {
					if partition != nil {
						require.Equal(t, map[string]any{"s": stored["s"]}, files.Partitions[location.FilePath])
					}
				}
				vectors := slices.ContainsFunc(shared.StoredData(t), func(path string) bool { return strings.HasSuffix(path, ".puffin") })
				require.Equal(t, mode == types.UpdateTypeDeletionVector, vectors, "deletion vectors only in their mode")
				require.Equal(t, mode == types.UpdateTypeEquality, len(files.DeletedIDs) > 0, "equality deletes only in their mode")
				require.NotEmpty(t, files.DeletedRows)
				if mode != types.UpdateTypeEquality {
					shared.requireIndexed(t, table)
				}
			})
		}
	}

	// A Kafka stream sends every record as an update: the first of a key is stored as an insert.
	for _, mode := range []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		for _, asInsert := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, an update of a new row stored as an insert: %t", mode, asInsert), func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, mode, intCol("n"))
				shared.settings.UnmatchedUpdateAsInsert = asInsert
				shared.change(t, shared.open(t), "cdc", nil,
					testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 1},
					testRow{constants.OlakeID: "b", constants.OpType: "u", "n": 2},
					testRow{constants.OlakeID: "b", constants.OpType: "u", "n": 3})
				want := []string{"a:u:1", "b:u:3"}
				if asInsert {
					want[0] = "a:c:1"
				}
				require.Equal(t, want, shared.liveRows(t, "n"))
			})
		}
	}
}

// TestIcebergChangesInOneSync changes rows several times in one unit of an equality stream: a row's
// first change deletes by key what earlier syncs committed, and a later one deletes by position the
// copy this unit wrote. Each case runs with its changes in one record, in a record each, and in a
// data file each.
func TestIcebergChangesInOneSync(t *testing.T) {
	testCases := []struct {
		name string
		// changes are "op:id", in order. afterBackfill runs them right after the backfill.
		changes       []string
		afterBackfill bool
		append        bool
		// wantByKey are the ids deleted by key, and wantByPosition the changes whose row is deleted by position.
		wantByKey      []string
		wantByPosition []int
	}{
		{name: "inserts delete nothing", changes: []string{"c:1", "c:2"}},
		{name: "an insert repeated", changes: []string{"c:1", "c:1"}, wantByPosition: []int{0}},
		{name: "an insert, then an update", changes: []string{"c:1", "u:1"}, wantByPosition: []int{0}},
		{name: "an insert, then a delete", changes: []string{"c:1", "d:1"}, wantByPosition: []int{0}},
		{name: "an insert the backfill may have read", changes: []string{"c:1"}, afterBackfill: true, wantByKey: []string{"1"}},
		{name: "an insert the backfill may have read, then an update", changes: []string{"c:1", "u:1"}, afterBackfill: true, wantByKey: []string{"1"}, wantByPosition: []int{0}},
		{name: "an update and a delete", changes: []string{"u:1", "d:2"}, wantByKey: []string{"1", "2"}},
		{name: "a delete, then an insert again", changes: []string{"d:1", "c:1"}, wantByKey: []string{"1"}, wantByPosition: []int{0}},
		{name: "three updates", changes: []string{"u:1", "u:1", "u:1"}, wantByKey: []string{"1"}, wantByPosition: []int{0, 1}},
		{name: "changes of two rows in turn", changes: []string{"c:1", "c:2", "u:1", "d:2", "u:1"}, wantByPosition: []int{0, 1, 2}},
		{name: "append mode deletes nothing", changes: []string{"u:1", "u:1", "d:2"}, append: true},
	}
	for _, tc := range testCases {
		for _, layout := range []string{"one record", "a record each", "a data file each"} {
			t.Run(tc.name+", in "+layout, func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"))
				shared.settings.Append = tc.append
				table := shared.open(t)
				shared.backfill(t, table, "chunk", testRow{constants.OlakeID: "0", "n": -1})
				if !tc.afterBackfill {
					shared.change(t, table, "earlier", cdcState(false, "1"))
				}
				if layout == "a data file each" {
					table.properties.dataTargetSize = 1
				}

				writer, _ := shared.writer(t, table, "cdc", false)
				changes := make([]testRow, len(tc.changes)) // n is the change's place
				for i, change := range tc.changes {
					op, id, _ := strings.Cut(change, ":")
					changes[i] = testRow{constants.OlakeID: id, constants.OpType: op, "n": i}
				}
				perRecord := 1
				if layout == "one record" {
					perRecord = len(changes)
				}
				for rows := range slices.Chunk(changes, perRecord) {
					require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), rows...)))
				}
				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "2")))

				files := shared.Files(t)
				wantFiles := 2 // the backfill's and this unit's
				if layout == "a data file each" {
					wantFiles = 1 + len(changes)
				}
				require.Len(t, files.Data, wantFiles)
				require.ElementsMatch(t, tc.wantByKey, files.DeletedIDs)
				var deleted []int
				for _, location := range files.DeletedRows {
					require.Contains(t, files.Rows, location)
					deleted = append(deleted, int(files.Rows[location]["n"].(float64)))
				}
				require.ElementsMatch(t, tc.wantByPosition, deleted)
				want := []string{"0:r:-1"}
				for i, change := range tc.changes {
					op, id, _ := strings.Cut(change, ":")
					if tc.append || !slices.Contains(tc.wantByPosition, i) {
						want = append(want, fmt.Sprintf("%s:%s:%d", id, op, i))
					}
				}
				require.ElementsMatch(t, want, rowTexts(files.Live, constants.OlakeID, constants.OpType, "n"))
			})
		}
	}
}

// TestIcebergParallelBackfill commits several chunks at once; a CDC unit then finds the rows of
// every chunk.
func TestIcebergParallelBackfill(t *testing.T) {
	const chunks, perChunk = 6, 50
	for _, mode := range updateTypes {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, mode, intCol("n"))
			table := shared.open(t)
			writeErrors := make([]error, chunks)
			records := make([]arrow.RecordBatch, chunks)
			updates := make([]testRow, chunks)
			var want, wantIDs []string
			for chunk := range chunks {
				rows := make([]testRow, perChunk)
				for i := range rows {
					id := fmt.Sprintf("k%d-%d", chunk, i)
					rows[i] = testRow{constants.OlakeID: id, "n": i}
					if i > 0 {
						want = append(want, fmt.Sprintf("%s:r:%d", id, i))
					}
				}
				records[chunk] = recordOf(t, table.Schema(), rows...)
				updates[chunk] = testRow{constants.OlakeID: fmt.Sprintf("k%d-0", chunk), constants.OpType: "u", "n": -1}
				want = append(want, fmt.Sprintf("k%d-0:u:-1", chunk))
				wantIDs = append(wantIDs, shared.unitID(fmt.Sprintf("chunk-%d", chunk)))
			}
			var running sync.WaitGroup
			for chunk := range chunks {
				running.Go(func() {
					writer, _, err := table.NewWriter(t.Context(), destination.WriterOptions{ID: wantIDs[chunk], Backfill: true})
					if err == nil {
						if err = writer.Write(t.Context(), records[chunk]); err == nil {
							err = writer.Commit(t.Context(), nil)
						}
						_ = writer.Abort(t.Context())
					}
					writeErrors[chunk] = err
				})
			}
			running.Wait()
			for _, err := range writeErrors {
				require.NoError(t, err)
			}
			state := shared.describe(t).state
			require.ElementsMatch(t, wantIDs, state.FullRefreshCommittedIDs)
			require.Equal(t, new(true), state.DedupInserts)
			if mode != types.UpdateTypeEquality {
				shared.requireIndexed(t, table)
			}

			shared.change(t, table, "cdc", cdcState(false, "1"), updates...)
			slices.Sort(want)
			require.Equal(t, want, shared.liveRows(t, "n"))
		})
	}
}

// TestIcebergTwoWriters commits a unit after another sync committed to the same table.
func TestIcebergTwoWriters(t *testing.T) {
	testCases := []struct {
		name  string
		modes []types.UpdateType
		// other is the change the other sync commits while this unit is open; this unit updates row a.
		other testRow
		// want are the live rows after both, and wantConflict whether this unit's commit is refused first.
		want         []string
		wantConflict bool
	}{
		{
			name:  "changes of different rows",
			modes: updateTypes,
			other: testRow{constants.OlakeID: "c", constants.OpType: "c", "n": 30},
			want:  []string{"a:u:10", "b:r:2", "c:c:30"},
		},
		{
			name:  "changes of the same row, by key: the later commit wins",
			modes: []types.UpdateType{types.UpdateTypeEquality},
			other: testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 30},
			want:  []string{"a:u:10", "b:r:2"},
		},
		{
			name:         "changes of the same row, by position: the later commit is refused and retried",
			modes:        []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector},
			other:        testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 30},
			want:         []string{"a:u:10", "b:r:2"},
			wantConflict: true,
		},
		{
			name:         "a row the other sync deleted, by position",
			modes:        []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector},
			other:        testRow{constants.OlakeID: "a", constants.OpType: "d", "n": 1},
			want:         []string{"a:u:10", "b:r:2"},
			wantConflict: true,
		},
	}
	for _, tc := range testCases {
		for _, mode := range tc.modes {
			t.Run(string(mode)+": "+tc.name, func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, mode, intCol("n"))
				table, other := shared.open(t), shared.openAsOther(t)
				shared.backfill(t, table, "chunk", testRow{constants.OlakeID: "a", "n": 1}, testRow{constants.OlakeID: "b", "n": 2})
				update := testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 10}
				writer, _ := shared.writer(t, table, "cdc", false)
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), update)))
				shared.change(t, other, "other", cdcState(false, "other"), tc.other)
				before, afterOther := shared.liveRows(t, "n"), shared.describe(t)

				err := writer.Commit(t.Context(), cdcState(false, "1"))
				if tc.wantConflict {
					require.ErrorContains(t, err, "failed to commit")
					require.NoError(t, writer.Abort(t.Context()))
					require.Equal(t, before, shared.liveRows(t, "n"), "the refused commit changed nothing")
					require.Equal(t, afterOther.snapshotID, shared.describe(t).snapshotID)
					require.Equal(t, `{"lsn":"other"}`, shared.describe(t).state.State)
					shared.change(t, table, "cdc-retry", cdcState(false, "1"), update)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, tc.want, shared.liveRows(t, "n"))
				require.Equal(t, `{"lsn":"1"}`, shared.describe(t).state.State)

				// The next unit has the other sync's rows in its index too.
				shared.writer(t, table, "next", false)
				if mode != types.UpdateTypeEquality {
					shared.requireIndexed(t, table)
				}
			})
		}
	}
}

// TestIcebergCommit commits, cancels and retries units, and checks the rows and the olake_2pc state
// each leaves.
func TestIcebergCommit(t *testing.T) {
	first := []testRow{{constants.OlakeID: "a", "n": 1}, {constants.OlakeID: "b", "n": 2}}
	update := testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 10}
	for _, mode := range updateTypes {
		t.Run(string(mode)+": state of a backfill, then of a change stream", func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, mode, intCol("n"))
			table := shared.open(t)
			require.Equal(t, &types.MetadataState{}, shared.describe(t).state)
			shared.backfill(t, table, "chunk", first...)
			require.Equal(t, &types.MetadataState{FullRefreshCommittedIDs: []string{shared.unitID("chunk")}, DedupInserts: new(true)}, shared.describe(t).state)
			shared.change(t, table, "cdc", &types.MetadataState{ID: "cdc", State: `{"lsn":"1"}`, DedupInserts: new(false)}, update)
			require.Equal(t, &types.MetadataState{ID: "cdc", State: `{"lsn":"1"}`, FullRefreshCommittedIDs: []string{shared.unitID("chunk")},
				DedupInserts: new(false)}, shared.describe(t).state)
			require.Equal(t, []string{"a:u:10", "b:r:2"}, shared.liveRows(t, "n"))
		})

		t.Run(string(mode)+": a canceled commit commits nothing, and its retry once", func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, mode, intCol("n"))
			table := shared.open(t)
			shared.backfill(t, table, "chunk", first...)
			before := shared.describe(t)
			writer, _ := shared.writer(t, table, "cdc", false)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), update)))
			ctx := canceledContext(t)
			require.ErrorContains(t, writer.Commit(ctx, cdcState(false, "1")), "context canceled")
			require.NoError(t, writer.Abort(ctx))
			require.NoError(t, writer.Abort(ctx), "a second abort does nothing")
			require.Equal(t, before.snapshotID, shared.describe(t).snapshotID)
			require.Equal(t, before.state, shared.describe(t).state)

			shared.change(t, table, "cdc-retry", cdcState(false, "1"), update)
			require.Equal(t, []string{"a:u:10", "b:r:2"}, shared.liveRows(t, "n"))
			require.Equal(t, `{"lsn":"1"}`, shared.describe(t).state.State)
		})

		t.Run(string(mode)+": a commit whose answer was lost is not repeated", func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, mode, intCol("n"))
			lossy := &lossyJava{javaClients: shared.destination.java.clients}
			shared.destination.java = &serverInstance{clients: lossy}
			table := shared.open(t)

			lossy.loseNextCommitAnswer()
			writer, _ := shared.writer(t, table, "chunk", true)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), first...)))
			require.ErrorContains(t, writer.Commit(t.Context(), nil), "answer was lost")
			require.NoError(t, writer.Abort(t.Context()))
			committed := shared.describe(t).snapshotID
			require.NotZero(t, committed)
			// The chunk runs again with its ID, which the lost commit stored.
			writer, state := shared.writer(t, table, "chunk", true)
			require.Equal(t, []string{shared.unitID("chunk")}, state.FullRefreshCommittedIDs)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), first...)))
			require.NoError(t, writer.Commit(t.Context(), nil))
			require.Equal(t, committed, shared.describe(t).snapshotID)
			require.Equal(t, []string{"a:r:1", "b:r:2"}, shared.liveRows(t, "n"))

			lossy.loseNextCommitAnswer()
			writer, _ = shared.writer(t, table, "cdc", false)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), update)))
			require.ErrorContains(t, writer.Commit(t.Context(), cdcState(false, "1")), "answer was lost")
			require.NoError(t, writer.Abort(t.Context()))
			// The next unit resumes after the lost commit, and deletes the copy it wrote.
			writer, state = shared.writer(t, table, "cdc-next", false)
			require.Equal(t, `{"lsn":"1"}`, state.State)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), testRow{constants.OlakeID: "a", constants.OpType: "u", "n": 11})))
			require.NoError(t, writer.Commit(t.Context(), cdcState(false, "2")))
			require.Equal(t, []string{"a:u:11", "b:r:2"}, shared.liveRows(t, "n"))
			if mode != types.UpdateTypeEquality {
				shared.requireIndexed(t, table)
			}
		})
	}

	t.Run("an aborted unit leaves no rows, though it uploaded files", func(t *testing.T) {
		t.Parallel()
		shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"))
		table := shared.open(t)
		shared.backfill(t, table, "chunk", first...)
		before, stored := shared.describe(t).snapshotID, len(shared.StoredData(t))
		table.properties.dataTargetSize = 1 // a file per record
		writer, _ := shared.writer(t, table, "cdc", false)
		for i := range 3 {
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), testRow{constants.OlakeID: fmt.Sprintf("k%d", i), constants.OpType: "c", "n": i})))
		}
		require.Len(t, shared.StoredData(t), stored+3)
		require.NoError(t, writer.Abort(t.Context()))
		require.Equal(t, before, shared.describe(t).snapshotID)
		require.Equal(t, []string{"a:r:1", "b:r:2"}, shared.liveRows(t, "n"))
	})
}

// TestIcebergRecoverUnavailableValues fills the values a source left out from the row's earlier copy.
func TestIcebergRecoverUnavailableValues(t *testing.T) {
	change := func(id, op string, payload any, unavailable ...string) types.RawRecord {
		return types.RawRecord{
			Data:               map[string]any{"payload": payload},
			OlakeColumns:       map[string]any{constants.OlakeID: id, constants.OpType: op},
			UnavailableColumns: unavailable,
		}
	}
	unsent := func(id, op string) types.RawRecord { return change(id, op, constants.UnavailableValue, "payload") }
	testCases := []struct {
		name string
		mode types.UpdateType
		raw  bool
		// committed are the rows of a backfill; units are the records of one CDC unit, a write each.
		committed []types.RawRecord
		writes    [][]types.RawRecord
		// want are the payloads the last write's records carry once recovered.
		want []any
	}{
		{
			name:      "from the committed row",
			committed: []types.RawRecord{change("1", "r", "stored 1"), change("2", "r", "stored 2")},
			writes:    [][]types.RawRecord{{unsent("1", "u"), change("2", "u", "sent 2")}},
			want:      []any{"stored 1", "sent 2"},
		},
		{
			name:      "from the JSON text of a stream that is not normalized",
			raw:       true,
			committed: []types.RawRecord{change("1", "r", "stored 1"), change("2", "r", "stored 2")},
			writes:    [][]types.RawRecord{{unsent("1", "u"), change("2", "u", "sent 2")}},
			want:      []any{json.RawMessage(`"stored 1"`), "sent 2"},
		},
		{
			name:   "from the row the unit wrote and has not committed",
			writes: [][]types.RawRecord{{change("2", "c", "written 2"), change("1", "c", "written 1")}, {unsent("1", "u")}},
			want:   []any{"written 1"},
		},
		{
			name:      "again from a row recovered before",
			committed: []types.RawRecord{change("1", "r", "stored 1")},
			writes:    [][]types.RawRecord{{unsent("1", "u")}, {unsent("1", "u")}},
			want:      []any{"stored 1"},
		},
		{
			name:      "a deleted row's value stays unavailable",
			committed: []types.RawRecord{change("1", "r", "stored 1")},
			writes:    [][]types.RawRecord{{change("1", "d", "stored 1")}, {unsent("1", "u")}},
			want:      []any{constants.UnavailableValue},
		},
		{
			name:      "the value of a row the table lacks stays unavailable",
			committed: []types.RawRecord{change("2", "r", "stored 2")},
			writes:    [][]types.RawRecord{{unsent("1", "u")}},
			want:      []any{constants.UnavailableValue},
		},
		{
			name:      "an equality stream has no index and keeps the record as it is",
			mode:      types.UpdateTypeEquality,
			committed: []types.RawRecord{change("1", "r", "stored 1")},
			writes:    [][]types.RawRecord{{unsent("1", "u")}},
			want:      []any{constants.UnavailableValue},
		},
	}
	for _, tc := range testCases {
		modes := []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector}
		if tc.mode != "" {
			modes = []types.UpdateType{tc.mode}
		}
		for _, mode := range modes {
			t.Run(string(mode)+": "+tc.name, func(t *testing.T) {
				t.Parallel()
				column := "payload"
				if tc.raw {
					column = constants.StringifiedData
				}
				shared := newSharedTable(t, mode, strCol(column))
				shared.settings.Raw = tc.raw
				table := shared.open(t)
				rowOf := func(record types.RawRecord) testRow {
					value := record.Data["payload"]
					if tc.raw {
						text, err := json.Marshal(record.Data)
						require.NoError(t, err)
						value = string(text)
					}
					return testRow{constants.OlakeID: record.OlakeColumns[constants.OlakeID], constants.OpType: record.OlakeColumns[constants.OpType], column: value}
				}
				if len(tc.committed) > 0 {
					rows := make([]testRow, 0, len(tc.committed))
					for _, record := range tc.committed {
						rows = append(rows, rowOf(record))
					}
					shared.backfill(t, table, "chunk", rows...)
				}

				writer, _ := shared.writer(t, table, "cdc", false)
				latest := map[string]testRow{}
				var got []any
				for _, records := range tc.writes {
					records = testCopyRecords(records)
					count, err := writer.RecoverUnavailableValues(t.Context(), records, 1<<20)
					require.NoError(t, err)
					require.Equal(t, len(records), count)
					rows := make([]testRow, 0, len(records))
					got = got[:0]
					for _, record := range records {
						rows = append(rows, rowOf(record))
						latest[record.OlakeColumns[constants.OlakeID].(string)] = rowOf(record)
						got = append(got, record.Data["payload"])
					}
					require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), rows...)))
				}
				require.Equal(t, tc.want, got)

				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "1")))
				live := map[string]any{}
				for _, stored := range shared.Files(t).Live {
					live[stored[constants.OlakeID].(string)] = stored[column]
				}
				for id, row := range latest {
					require.Equal(t, row[column], live[id], "row %s is stored with the recovered value", id)
				}
			})
		}
	}
}

// TestIcebergFlush uploads files a unit still writes to, so rows in them can be read: positions
// already handed out stay valid, and only the named files are uploaded.
func TestIcebergFlush(t *testing.T) {
	row := func(id, op, payload string) testRow {
		return testRow{constants.OlakeID: id, constants.OpType: op, "s": payload}
	}
	pathsOf := func(t *testing.T, writer *icebergWriter, ids ...string) []string {
		paths := make([]string, 0, len(ids))
		for _, id := range ids {
			location, found, err := writer.index.Lookup(id)
			require.NoError(t, err)
			require.True(t, found, "row %s is indexed", id)
			paths = append(paths, location.FilePath)
		}
		return paths
	}
	for _, mode := range []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		for _, tc := range []struct {
			name string
			read string // the row whose file is flushed between two writes
			// wantFiles are the unit's data files, and wantPositions where its rows end up.
			wantFiles     int
			wantPositions map[string]int64
		}{
			{"the open file is closed, and the next record starts another", "1", 2, map[string]int64{"1": 0, "2": 1, "3": 2, "4": 2}},
			{"a committed file leaves the open one as it is", "0", 1, map[string]int64{"1": 3, "2": 4, "3": 2, "4": 5}},
		} {
			t.Run(string(mode)+": "+tc.name, func(t *testing.T) {
				t.Parallel()
				shared := newSharedTable(t, mode, strCol("s"))
				table := shared.open(t)
				shared.backfill(t, table, "chunk", row("0", "r", "committed"))
				writer, _ := shared.writer(t, table, "cdc", false)
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("1", "c", "a"), row("2", "c", "b"), row("3", "c", "c"))))
				require.NoError(t, writer.dataFiles.Flush(t.Context(), pathsOf(t, writer, tc.read)))
				require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("1", "u", "a2"), row("2", "u", "b2"), row("4", "c", "d"))))
				require.NoError(t, writer.Commit(t.Context(), cdcState(false, "1")))

				files := shared.Files(t)
				require.Len(t, files.Data, 1+tc.wantFiles)
				for id, position := range tc.wantPositions {
					require.Equal(t, position, files.Locations[id].Position, "row %s", id)
				}
				var deleted []map[string]any
				for _, location := range files.DeletedRows {
					deleted = append(deleted, files.Rows[location])
				}
				require.Equal(t, []string{"1:a", "2:b"}, rowTexts(deleted, constants.OlakeID, "s"), "the copies rows 1 and 2 replaced")
				require.Equal(t, []string{"0:r:committed", "1:u:a2", "2:u:b2", "3:c:c", "4:c:d"}, shared.liveRows(t, "s"))
				shared.requireIndexed(t, table)
			})
		}
	}

	for _, tc := range []struct {
		name string
		read []string
		// wantUploaded are the rows whose files are uploaded besides the committed one.
		wantUploaded []string
	}{
		{"only the named partition's file is uploaded", []string{"1"}, []string{"1"}},
		{"every named file is uploaded", []string{"1", "2"}, []string{"1", "2"}},
		{"a committed file uploads nothing", []string{"0"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, types.UpdateTypePosition, strCol("s"))
			shared.settings.Partition = partitionBy("identity", "s")
			table := shared.open(t)
			shared.backfill(t, table, "chunk", row("0", "r", "committed"))
			writer, _ := shared.writer(t, table, "cdc", false)
			require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), row("1", "c", "a"), row("2", "c", "b"))))
			require.NoError(t, writer.dataFiles.Flush(t.Context(), pathsOf(t, writer, tc.read...)))
			require.ElementsMatch(t, pathsOf(t, writer, append([]string{"0"}, tc.wantUploaded...)...), shared.StoredData(t))
			require.NoError(t, writer.Commit(t.Context(), cdcState(false, "1")))
			require.Equal(t, []string{"0:r:committed", "1:c:a", "2:c:b"}, shared.liveRows(t, "s"))
		})
	}
}

// TestIcebergEvolveSchema changes a table's schema while units write to it.
func TestIcebergEvolveSchema(t *testing.T) {
	doubleCol := func(name string) arrow.Field {
		return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true}
	}
	floatCol := func(name string) arrow.Field {
		return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float32, Nullable: true}
	}
	testCases := []struct {
		name string
		// proposed are the batch's columns; the table has n int, f float and w long.
		proposed []arrow.Field
		// want are the changed columns' types.
		want    map[string]arrow.DataType
		wantErr bool
	}{
		{name: "adds a column", proposed: []arrow.Field{strCol("x")}, want: map[string]arrow.DataType{"x": arrow.BinaryTypes.String}},
		{name: "widens an int to a long", proposed: []arrow.Field{longCol("n")}, want: map[string]arrow.DataType{"n": arrow.PrimitiveTypes.Int64}},
		{name: "widens a float to a double", proposed: []arrow.Field{doubleCol("f")}, want: map[string]arrow.DataType{"f": arrow.PrimitiveTypes.Float64}},
		{name: "keeps the schema for a batch that has it"},
		{name: "keeps a long for an int", proposed: []arrow.Field{intCol("w")}},
		{name: "keeps a long for an int beside a new column", proposed: []arrow.Field{intCol("w"), strCol("x")}, want: map[string]arrow.DataType{"x": arrow.BinaryTypes.String}},
		{name: "refuses to turn an int into a string", proposed: []arrow.Field{strCol("n")}, wantErr: true},
		{name: "refuses it beside a new column, and adds none", proposed: []arrow.Field{strCol("n"), strCol("x")}, wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"), floatCol("f"), longCol("w"))
			table := shared.open(t)
			before := table.Schema()
			writer, _ := shared.writer(t, table, "chunk", true)

			evolved, err := writer.EvolveSchema(t.Context(), withFields(before, tc.proposed...))
			if tc.wantErr {
				require.Error(t, err)
				evolved = table.Schema()
			} else {
				require.NoError(t, err)
			}
			require.Same(t, table.Schema(), evolved, "every unit of the table builds with it")
			require.True(t, shared.open(t).Schema().Equal(evolved), "the catalog has it")
			if len(tc.want) == 0 {
				require.Same(t, before, evolved)
			}
			for _, field := range evolved.Fields() {
				want, changed := tc.want[field.Name]
				if !changed {
					want = fieldOf(t, before, field.Name).Type
				}
				require.True(t, arrow.TypeEqual(want, field.Type), "column %s is %s, want %s", field.Name, field.Type, want)
				id, hasID := fieldID(field)
				require.True(t, hasID)
				if before.HasField(field.Name) {
					oldID, _ := fieldID(fieldOf(t, before, field.Name))
					require.Equal(t, oldID, id, "a widened column keeps its field ID")
				}
			}
		})
	}

	t.Run("a unit keeps writing with the schema before", func(t *testing.T) {
		t.Parallel()
		shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"))
		table := shared.open(t)
		before := table.Schema()
		first, _ := shared.writer(t, table, "chunk-1", true)
		second, _ := shared.writer(t, table, "chunk-2", true)
		evolved, err := first.EvolveSchema(t.Context(), withFields(before, longCol("n"), strCol("x")))
		require.NoError(t, err)
		again, err := second.EvolveSchema(t.Context(), withFields(before, longCol("n"), strCol("x")))
		require.NoError(t, err)
		require.Same(t, evolved, again, "the second unit finds nothing to change")
		require.NoError(t, first.Write(t.Context(), recordOf(t, evolved, testRow{constants.OlakeID: "new", "n": 5_000_000_000, "x": "hi"})))
		require.NoError(t, second.Write(t.Context(), recordOf(t, before, testRow{constants.OlakeID: "old", "n": 7})))
		require.NoError(t, first.Commit(t.Context(), nil))
		require.NoError(t, second.Commit(t.Context(), nil))
		require.Equal(t, []string{"new:r:5000000000:hi", "old:r:7:null"}, shared.liveRows(t, "n", "x"))
	})

	// The files opened with the int value are committed against the widened partition field.
	t.Run("a partition column widens under open files", func(t *testing.T) {
		t.Parallel()
		shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"))
		shared.settings.Partition = partitionBy("identity", "n")
		table := shared.open(t)
		before := table.Schema()
		first, _ := shared.writer(t, table, "chunk-1", true)
		second, _ := shared.writer(t, table, "chunk-2", true)
		require.NoError(t, first.Write(t.Context(), recordOf(t, before, testRow{constants.OlakeID: "a1", "n": 1})))
		require.NoError(t, second.Write(t.Context(), recordOf(t, before, testRow{constants.OlakeID: "b1", "n": 2})))
		evolved, err := first.EvolveSchema(t.Context(), withFields(before, longCol("n")))
		require.NoError(t, err)
		require.NoError(t, first.Write(t.Context(), recordOf(t, evolved, testRow{constants.OlakeID: "a2", "n": 1 << 40})))
		require.NoError(t, second.Write(t.Context(), recordOf(t, before, testRow{constants.OlakeID: "b2", "n": 3})))
		require.NoError(t, first.Commit(t.Context(), nil))
		require.NoError(t, second.Commit(t.Context(), nil))

		files := shared.Files(t)
		require.Equal(t, []string{"a1:1", "a2:1099511627776", "b1:2", "b2:3"}, rowTexts(files.Live, constants.OlakeID, "n"))
		for location, stored := range files.Rows {
			require.Equal(t, map[string]any{"n": int64(stored["n"].(float64))}, files.Partitions[location.FilePath])
		}
	})

	// Another sync adds columns during the unit. The unit's own change returns them too, and the next
	// open reads them.
	t.Run("another sync adds columns meanwhile", func(t *testing.T) {
		t.Parallel()
		shared := newSharedTable(t, types.UpdateTypeEquality, intCol("n"))
		table, other := shared.open(t), shared.openAsOther(t)
		writer, _ := shared.writer(t, table, "cdc", false)
		require.NoError(t, writer.Write(t.Context(), recordOf(t, table.Schema(), testRow{constants.OlakeID: "a", constants.OpType: "c", "n": 1})))
		otherWriter, _ := shared.writer(t, other, "other", false)
		added, err := otherWriter.EvolveSchema(t.Context(), withFields(other.Schema(), strCol("note"), longCol("big")))
		require.NoError(t, err)

		evolved, err := writer.EvolveSchema(t.Context(), withFields(table.Schema(), strCol("z")))
		require.NoError(t, err)
		for _, name := range []string{"note", "big"} {
			require.Equal(t, fieldOf(t, added, name), fieldOf(t, evolved, name), "%s keeps the ID the catalog gave it", name)
		}
		// This sync does not know of a column added later: its batch reads the text as a time, which
		// the catalog's string column cannot become.
		_, err = otherWriter.EvolveSchema(t.Context(), withFields(other.Schema(), strCol("late")))
		require.NoError(t, err)
		_, err = writer.EvolveSchema(t.Context(), withFields(evolved, tsCol("late")))
		require.Error(t, err)
		require.NoError(t, writer.Write(t.Context(), recordOf(t, evolved, testRow{constants.OlakeID: "b", constants.OpType: "c", "n": 2, "note": "2024-01-02T03:04:05Z", "big": 7, "z": "zz"})))
		require.NoError(t, writer.Commit(t.Context(), cdcState(false, "1")))
		require.True(t, shared.open(t).Schema().HasField("late"), "the next open reads it")
		require.Equal(t, []string{"a:c:1:null:null:null", "b:c:2:2024-01-02T03:04:05Z:7:zz"}, shared.liveRows(t, "n", "note", "big", "z"))
	})
}
