package iceberg

import (
	"context"
	"maps"
	"slices"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
)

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
func (d *dvPositions) add(ctx context.Context, row rowRef) error {
	v := d.pending[row.loc.FilePath]
	if v == nil {
		v = &pendingVector{values: row.part.Values}
		d.pending[row.loc.FilePath] = v
	}
	v.positions = append(v.positions, row.loc.Position)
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
		v := d.pending[path]
		values, err := toProtoPartitionValues(v.values)
		if err != nil {
			return err
		}
		entries = append(entries, &proto.ArrowPayload_DeletionVectorBatch_Entry{
			DataFilePath:    path,
			Positions:       v.positions,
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
