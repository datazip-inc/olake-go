package iceberg

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
)

// rowRef is where a row sits, with the partition of its file: a position delete must go into the
// delete file of the deleted row's partition.
type rowRef struct {
	loc  types.RowLocation
	part filewriter.Partition
}

// deletePlanner holds the delete rules of one Writer. It does no I/O: the Writer passes its lookup
// as a callback.
//
// It applies when the Writer is in upsert mode: not append mode and not a backfill Writer.
// Otherwise data rows only, and Plan returns no plan. seen = this Writer already wrote a row with
// this _olake_id (any partition). found = the index has a location for the key (this Writer's
// rows first, then committed rows).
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
// record: the later row always gets a position delete of the earlier row, whatever its op; the
// cells above apply to the first row of a key in the record.
type deletePlanner struct {
	mode              types.UpdateType
	upsert            bool // not append mode and not a backfill Writer
	dedup             bool // insert window open: c is treated like u
	unmatchedAsInsert bool // Kafka upsert: an unmatched u is stored as c
}

// rowPlan is the decision for one row of a record.
type rowPlan struct {
	eqDelete  bool   // write an equality delete on _olake_id
	posDelete bool   // write a position delete (or a deletion-vector position) for the earlier copy
	prev      rowRef // the earlier copy, when it is outside this record
	prevRow   int    // ≥ 0: the earlier copy is row prevRow of this record; −1 otherwise
	storeAs   byte   // 0 = keep _op_type; 'c' = an unmatched u
}

// Plan decides for every row of one whole record, in row order, before Split. No I/O of its own:
// earlier is the Writer's lookup (seen map or row index), which holds rows of earlier records
// only; rows of this record are in inRecord. ownOnly skips the shared index. ops holds one byte
// per row. A backfill or append unit gets no plan (nil): its rows delete nothing.
//
// An _op_type other than c, u, d, r fails the record as a write failure.
func (p *deletePlanner) Plan(ops []byte, ids *array.String,
	earlier func(key string, ownOnly bool) (rowRef, bool, error)) ([]rowPlan, error) {
	if !p.upsert {
		return nil, nil // backfill or append unit: no deletes, so no plan, no map
	}
	if len(ops) != ids.Len() {
		return nil, fmt.Errorf("%s holds %d bytes for %d rows: every value must be one byte",
			constants.OpType, len(ops), ids.Len())
	}
	equality := p.mode == types.UpdateTypeEquality
	plan := make([]rowPlan, len(ops))
	inRecord := make(map[string]int, len(ops)) // key → last row of this record that has it
	for i, op := range ops {
		key := ids.Value(i) // key points into the record: it must not outlive Plan
		pl := &plan[i]
		pl.prevRow = -1
		window := p.dedup
		switch op {
		case 'c', 'u', 'd', 'r':
		default:
			return nil, destination.WriteFailure(fmt.Errorf("row %d: unknown %s %q", i, constants.OpType, op))
		}
		replaces := op == 'u' || op == 'd' || (op == 'c' && window)
		if j, dup := inRecord[key]; dup {
			// An earlier row of this record has the key: this row replaces it, whatever the op.
			// That earlier row already did the lookup and the delete of older copies.
			pl.posDelete, pl.prevRow = true, j
		} else if op != 'r' {
			// An index-mode c outside the window checks only this Writer's own rows: its earlier row
			// of the key may sit in an earlier chunk record. A pebble read per insert would cost too much.
			ownOnly := !equality && !replaces
			ref, found, err := earlier(key, ownOnly)
			switch {
			case err != nil:
				return nil, fmt.Errorf("failed to look up row[%s]: %w", key, err)
			case found:
				pl.posDelete, pl.prev = true, ref
			case equality:
				pl.eqDelete = replaces // key not seen: the delete must reach earlier commits
			case op == 'u' && p.unmatchedAsInsert:
				pl.storeAs = 'c'
			}
		}
		inRecord[key] = i
	}
	return plan, nil
}
