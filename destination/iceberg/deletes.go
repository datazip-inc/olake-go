package iceberg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

// rowReference is where a row sits, with the partition of its file: a position delete must go into
// the delete file of the deleted row's partition.
type rowReference struct {
	location  types.RowLocation
	partition filewriter.Partition
}

// deleteRules decides, for every row a Writer writes, which earlier copy of its key it deletes and
// how. It does no I/O: the Writer passes its lookup as a callback.
//
// The rules apply when the Writer is in upsert mode: not append mode and not a backfill Writer.
// Otherwise every row is a data row and Decide returns nothing. seen = this Writer already wrote a
// row with this _olake_id (any partition). found = the lookup has a location for the key (this
// Writer's rows first, then committed rows).
//
//	_op_type             Equality, key not seen    Equality, key seen          Position / deletion vector
//	r                    data row                  data row                    data row; no lookup
//	c, window open       equality delete           position delete of the      lookup: found → position delete
//	                                               earlier copy
//	c, window closed     data row                  position delete of the      this Writer's rows only (no pebble
//	                                               earlier copy                read): found → position delete
//	u                    equality delete           position delete of the      lookup: found → position delete;
//	                                               earlier copy                not found and unmatchedAsInsert →
//	                                                                           stored as c
//	d                    equality delete           position delete of the      lookup: found → position delete
//	                                               earlier copy
//
// Every row is written as a data row, a d row included (soft delete). A key repeated inside one
// record: the later row always deletes the earlier row by position, whatever its op; the cells above
// apply to the first row of a key in the record.
type deleteRules struct {
	mode              types.UpdateType
	upsert            bool // not append mode and not a backfill Writer
	insertWindowOpen  bool // right after a backfill: a c may repeat a row the backfill wrote, so it acts like u
	unmatchedAsInsert bool // Kafka upsert: a u that finds no earlier copy is stored as c
}

// rowDeletes is what one row of a record deletes. Its earlier copy is in one of two places:
//   - earlier: a row of an earlier record or commit, which the lookup finds before the write;
//   - earlierInRecord: a row of this same record, whose location is known only after the write.
type rowDeletes struct {
	deleteKey       bool         // write an equality delete on _olake_id: it reaches every earlier commit
	deleteEarlier   bool         // delete the earlier copy by position (delete file or deletion vector)
	earlier         rowReference // the earlier copy, when earlierInRecord is −1
	earlierInRecord int          // ≥ 0: the earlier copy is that row of this record; −1 otherwise
	storeAsInsert   bool         // an unmatched u: its _op_type is stored as c
}

// Decide decides for every row of one whole record, in row order, before the record is written: its
// rows are split by partition when written, and a key that moved partition inside the record must
// still delete its older copy, never the newer one. earlier is the Writer's lookup, which holds rows
// of earlier records only; this record's rows are tracked here. pendingOnly asks the lookup for this
// Writer's own rows only, without a pebble read. opTypes holds one byte per row. A backfill or append
// unit gets nil: its rows delete nothing.
//
// An _op_type other than c, u, d, r fails the record as a write failure.
func (r *deleteRules) Decide(opTypes []byte, ids *array.String,
	earlier func(key string, pendingOnly bool) (rowReference, bool, error)) ([]rowDeletes, error) {
	if !r.upsert {
		return nil, nil // backfill or append unit: no deletes, so no decisions, no map
	}
	if len(opTypes) != ids.Len() {
		return nil, fmt.Errorf("%s holds %d bytes for %d rows: every value must be one byte",
			constants.OpType, len(opTypes), ids.Len())
	}
	equality := r.mode == types.UpdateTypeEquality
	decisions := make([]rowDeletes, len(opTypes))
	lastRowOf := make(map[string]int, len(opTypes)) // key → last row of this record that has it
	for row, opType := range opTypes {
		key := ids.Value(row) // key points into the record: it must not outlive Decide
		decision := &decisions[row]
		decision.earlierInRecord = -1
		switch opType {
		case 'c', 'u', 'd', 'r':
		default:
			return nil, destination.WriteFailure(fmt.Errorf("row %d: unknown %s %q", row, constants.OpType, opType))
		}
		replaces := opType == 'u' || opType == 'd' || (opType == 'c' && r.insertWindowOpen)
		if earlierRow, repeated := lastRowOf[key]; repeated {
			// An earlier row of this record has the key: this row replaces it, whatever the op.
			// That earlier row already did the lookup and the delete of older copies.
			decision.deleteEarlier, decision.earlierInRecord = true, earlierRow
		} else if opType != 'r' {
			// An index-mode c outside the window checks only this Writer's own rows: its earlier row
			// of the key may sit in an earlier record. A pebble read per insert would cost too much.
			pendingOnly := !equality && !replaces
			earlierCopy, found, err := earlier(key, pendingOnly)
			switch {
			case err != nil:
				return nil, fmt.Errorf("failed to look up row[%s]: %w", key, err)
			case found:
				decision.deleteEarlier, decision.earlier = true, earlierCopy
			case equality:
				decision.deleteKey = replaces // key not seen: the delete must reach earlier commits
			case opType == 'u' && r.unmatchedAsInsert:
				decision.storeAsInsert = true
			}
		}
		lastRowOf[key] = row
	}
	return decisions, nil
}

// equalityDelete deletes every row with key in earlier commits, in the partition of the row being
// written.
type equalityDelete struct {
	partition filewriter.Partition
	key       string
}

// applyDeletes runs once the record is written, over its rows in order; locations says where each row went.
// It writes what every row deletes, and records every row for later lookups.
func (w *icebergWriter) applyDeletes(ctx context.Context, ids *array.String, deletes []rowDeletes,
	locations []rowReference) error {
	if deletes == nil { // backfill or append unit: no deletes; index modes still record every row
		for row := range locations { // nil without an index
			w.index.Put(strings.Clone(ids.Value(row)), locations[row].location)
		}
		return nil
	}
	var equalityDeletes []equalityDelete // each for the partition of the row being written
	var positionDeletes []rowReference   // each for the partition of the row it deletes
	for row, decision := range deletes {
		earlierCopy := decision.earlier
		if decision.earlierInRecord >= 0 {
			earlierCopy = locations[decision.earlierInRecord]
		}
		if decision.deleteEarlier && w.seen == nil && decision.earlierInRecord < 0 {
			// An index hit carries no partition (types.RowLocation has none), so the delete goes
			// to the partition being written, as in earlier versions.
			earlierCopy.partition = locations[row].partition
		}
		switch {
		case decision.deleteEarlier && w.deletionVectors != nil:
			if err := w.deletionVectors.add(ctx, earlierCopy); err != nil { // sent to Java every 100,000 positions
				return err
			}
		case decision.deleteEarlier:
			positionDeletes = append(positionDeletes, earlierCopy)
		case decision.deleteKey:
			equalityDeletes = append(equalityDeletes, equalityDelete{partition: locations[row].partition, key: ids.Value(row)})
		}
		key := strings.Clone(ids.Value(row)) // the record's buffers are released after Write
		if w.seen != nil {
			w.seen[key] = locations[row]
		}
		if w.index != nil { // index modes record every row
			w.index.Put(key, locations[row].location)
		}
	}
	if err := w.writeEqualityDeletes(ctx, equalityDeletes); err != nil {
		return err
	}
	return w.writePositionDeletes(ctx, positionDeletes)
}

// writeEqualityDeletes writes one equality-delete record per partition: the keys, in the _olake_id
// column.
func (w *icebergWriter) writeEqualityDeletes(ctx context.Context, deletes []equalityDelete) error {
	if len(deletes) == 0 {
		return nil
	}
	if w.equalityFiles == nil {
		return errors.New("equality deletes planned for a Writer that writes none")
	}
	partitions, keys := groupByPartition(deletes, func(deleted equalityDelete) (filewriter.Partition, string) {
		return deleted.partition, deleted.key
	})
	for _, partition := range partitions {
		record := w.equalityRecord(keys[partition.Key])
		_, err := w.equalityFiles.WriteTo(ctx, partition, record)
		record.Release()
		if err != nil {
			return err
		}
	}
	return nil
}

// equalityRecord is an equality-delete record: the keys, in the _olake_id column.
func (w *icebergWriter) equalityRecord(keys []string) arrow.RecordBatch {
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendValues(keys, nil)
	column := builder.NewArray()
	defer column.Release()
	return array.NewRecordBatch(w.equalitySchema, []arrow.Array{column}, int64(len(keys)))
}

// writePositionDeletes buffers the position deletes, per partition of the rows they delete. Equality
// mode writes one position-delete file per data file, as earlier versions did: a partition-wide one
// would fail a compaction of that partition meanwhile.
func (w *icebergWriter) writePositionDeletes(ctx context.Context, deletes []rowReference) error {
	if len(deletes) == 0 {
		return nil
	}
	if w.positionFiles == nil {
		return errors.New("position deletes planned for a Writer that writes none")
	}
	filePerDataFile := w.equalityFiles != nil // equality mode
	partitions, positions := groupByPartition(deletes, func(deleted rowReference) (filewriter.Partition, filewriter.Position) {
		if filePerDataFile {
			deleted.partition.Key = deleted.location.FilePath
		}
		return deleted.partition, filewriter.Position{Path: deleted.location.FilePath, Row: deleted.location.Position}
	})
	for _, partition := range partitions {
		if err := w.positionFiles.WritePositions(ctx, partition, positions[partition.Key]); err != nil {
			return err
		}
	}
	return nil
}

// groupByPartition groups what each delete stores by its partition's key: partitions in first-seen
// order, values in order within each.
func groupByPartition[Delete, Value any](deletes []Delete, valueOf func(Delete) (filewriter.Partition, Value),
) ([]filewriter.Partition, map[string][]Value) {
	var partitions []filewriter.Partition
	values := map[string][]Value{}
	for _, deleted := range deletes {
		partition, value := valueOf(deleted)
		if _, exists := values[partition.Key]; !exists {
			partitions = append(partitions, partition)
		}
		values[partition.Key] = append(values[partition.Key], value)
	}
	return partitions, values
}

// deletionVectorBatchSize is how many positions a Writer buffers before it hands them to Java.
const deletionVectorBatchSize = 100_000

// dvPositions buffers a deletion-vector Writer's deleted rows and sends them to Java every
// deletionVectorBatchSize positions (DELETION_VECTORS). Java folds them into the vectors it
// publishes in the unit's commit. A data file's partition is the one its first position came
// with. A nil *dvPositions is a Writer with no deletion vectors.
type dvPositions struct {
	java    *serverInstance
	session javaSession
	pending map[string]*pendingVector // data file → positions not sent yet
	count   int                       // positions in pending
	sent    int                       // positions Java holds for this unit
}

// pendingVector is one data file's positions not sent yet.
type pendingVector struct {
	values    []any // the partition values the file's entry carries
	positions []int64
}

func newDVPositions(java *serverInstance, session javaSession) *dvPositions {
	return &dvPositions{java: java, session: session, pending: map[string]*pendingVector{}}
}

// add buffers one deleted row and sends the buffer once it holds deletionVectorBatchSize.
func (d *dvPositions) add(ctx context.Context, row rowReference) error {
	vector := d.pending[row.location.FilePath]
	if vector == nil {
		vector = &pendingVector{values: row.partition.Values}
		d.pending[row.location.FilePath] = vector
	}
	vector.positions = append(vector.positions, row.location.Position)
	d.count++
	if d.count < deletionVectorBatchSize {
		return nil
	}
	return d.flush(ctx)
}

// flush sends every buffered position to Java. Nil-safe.
func (d *dvPositions) flush(ctx context.Context) error {
	if d == nil || d.count == 0 {
		return nil
	}
	entries := make([]*proto.ArrowPayload_DeletionVectorBatch_Entry, 0, len(d.pending))
	for _, path := range slices.Sorted(maps.Keys(d.pending)) { // one order on every run
		vector := d.pending[path]
		values, err := toProtoPartitionValues(vector.values)
		if err != nil {
			return err
		}
		entries = append(entries, &proto.ArrowPayload_DeletionVectorBatch_Entry{
			DataFilePath:    path,
			Positions:       vector.positions,
			PartitionValues: values,
		})
	}
	if err := d.java.SendDeletionVectors(ctx, d.session, entries); err != nil {
		return err
	}
	d.sent += d.count
	d.count = 0
	clear(d.pending)
	return nil
}

// empty reports that the unit deletes nothing through deletion vectors. Nil-safe.
func (d *dvPositions) empty() bool {
	return d == nil || d.count+d.sent == 0
}
