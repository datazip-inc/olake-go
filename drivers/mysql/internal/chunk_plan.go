package driver

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// chunkColumnsKey saves, next to a stream's chunks, the columns their boundaries were cut on, in order. Chunks
// saved before this key existed were cut on chunkKey.
const chunkColumnsKey = "chunk_columns"

// chunkPlan is what a stream's chunks are cut and read on.
type chunkPlan struct {
	// Columns are the key columns in boundary order; empty means the table is split by row offsets.
	Columns []string
}

// chunkKey returns the columns a stream is split on: its chunk column, else its primary key columns in name order.
// Name order is only the fallback: the key is a set with no order, and chunks saved before chunkColumnsKey were
// cut on it.
func chunkKey(stream types.StreamInterface) []string {
	if chunkColumn := stream.Self().StreamMetadata.ChunkColumn; chunkColumn != "" {
		return []string{chunkColumn}
	}
	columns := stream.GetStream().SourceDefinedPrimaryKey.Array()
	sort.Strings(columns)
	return columns
}

// planChunks puts columns in the order of the first index that leads with them, PRIMARY before unique indexes
// before the rest. Boundaries and chunk reads then filter and order on that index's column order, so the
// optimizer can walk the index instead of sorting or scanning the table. No index hint is sent: the optimizer
// still chooses, an index whose direction or prefix parts the queries cannot follow only costs a sort, and an
// index dropped during the backfill only slows the reads. Without such an index the columns keep their order.
// When the index cannot order all its parts, because a part indexes only a prefix of its column or the parts mix
// directions, the plan cuts boundaries on the leading orderable prefix so chunk queries do not sort (rows sharing
// that prefix stay in one chunk). When the very first part is a prefix part and no orderable prefix exists, the
// plan keeps the full index column order and warns that queries may sort.
func (m *MySQL) planChunks(ctx context.Context, stream types.StreamInterface, columns []string) (chunkPlan, error) {
	if len(columns) == 0 {
		return chunkPlan{}, nil
	}
	rows, err := m.client.QueryContext(ctx, jdbc.MySQLIndexColumnsQuery(), stream.Namespace(), stream.Name())
	if err != nil {
		return chunkPlan{}, fmt.Errorf("failed to read the indexes of stream %s: %w", stream.ID(), err)
	}
	defer rows.Close()
	var index string
	var indexColumns, directions []string
	var prefixes []bool
	for rows.Next() {
		var name, column, direction string
		var prefix bool
		if err := rows.Scan(&name, &column, &prefix, &direction); err != nil {
			return chunkPlan{}, fmt.Errorf("failed to scan an index of stream %s: %w", stream.ID(), err)
		}
		if name != index {
			index, indexColumns, directions, prefixes = name, nil, nil, nil
		}
		indexColumns = append(indexColumns, column)
		directions = append(directions, direction)
		prefixes = append(prefixes, prefix)
		if sameColumns(indexColumns, columns) {
			prefixLen, gap := orderableIndexPrefix(prefixes, directions)
			switch {
			case gap == "":
				logger.Infof("stream %s: chunking on %v in the order of index %s", stream.ID(), indexColumns, index)
				return chunkPlan{Columns: indexColumns}, nil
			case prefixLen == 0:
				logger.Warnf("stream %s: no index orders %v (index %s %s), so MySQL may sort the table for every chunk boundary",
					stream.ID(), indexColumns, index, gap)
				return chunkPlan{Columns: indexColumns}, nil
			default:
				prefixColumns := indexColumns[:prefixLen]
				logger.Warnf("stream %s: index %s %s, so chunking on its orderable prefix %v instead of %v to avoid sorting; rows sharing a prefix stay in one chunk",
					stream.ID(), index, gap, prefixColumns, indexColumns)
				return chunkPlan{Columns: prefixColumns}, nil
			}
		}
	}
	if err := rows.Err(); err != nil {
		return chunkPlan{}, fmt.Errorf("failed to read the indexes of stream %s: %w", stream.ID(), err)
	}
	logger.Warnf("stream %s: no index leads with %v, so MySQL may scan or sort the table for every chunk", stream.ID(), columns)
	return chunkPlan{Columns: columns}, nil
}

// saveChunkPlan keeps the plan for this sync's chunk reads and, when the chunks are saved in the state (every mode
// but full refresh), saves its columns with them.
func (m *MySQL) saveChunkPlan(stream types.StreamInterface, plan chunkPlan) {
	if m.chunkPlans != nil {
		m.chunkPlans.Store(stream.ID(), plan)
	}
	if m.state != nil && stream.Self().GetSyncMode() != types.FULLREFRESH {
		m.state.SetCursor(stream.Self(), chunkColumnsKey, append([]string{}, plan.Columns...))
	}
}

// chunkPlanForRead returns the plan the stream's chunks were cut on: this sync's split, else the columns saved
// with the chunks, else chunkKey for chunks saved before the columns were.
func (m *MySQL) chunkPlanForRead(stream types.StreamInterface) chunkPlan {
	if m.chunkPlans != nil {
		if plan, ok := m.chunkPlans.Load(stream.ID()); ok {
			return plan.(chunkPlan)
		}
	}
	if m.state != nil {
		if saved, ok := stringList(m.state.GetCursor(stream.Self(), chunkColumnsKey)); ok {
			return chunkPlan{Columns: saved}
		}
	}
	return chunkPlan{Columns: chunkKey(stream)}
}

// orderableIndexPrefix returns the length of the leading prefix of index parts that the index can return in order
// (stopping before the first prefix part or the first part whose direction differs from the leading part), and
// why the rest cannot be ordered, or "" when the whole index is orderable (all ascending or all descending).
func orderableIndexPrefix(prefixes []bool, directions []string) (int, string) {
	for i := range prefixes {
		if prefixes[i] {
			return i, "has a part on a column prefix"
		}
		if i > 0 && directions[i] != directions[0] {
			return i, "mixes ascending and descending parts"
		}
	}
	return len(prefixes), ""
}

// sameColumns reports whether both lists hold the same columns, in any order.
func sameColumns(a, b []string) bool {
	sortedA, sortedB := slices.Clone(a), slices.Clone(b)
	sort.Strings(sortedA)
	sort.Strings(sortedB)
	return slices.Equal(sortedA, sortedB)
}

// stringList reads a column list saved in the state: []string in this sync, []any after a reload.
func stringList(value any) ([]string, bool) {
	switch list := value.(type) {
	case []string:
		return list, true
	case []any:
		columns := make([]string, 0, len(list))
		for _, item := range list {
			column, ok := item.(string)
			if !ok {
				return nil, false
			}
			columns = append(columns, column)
		}
		return columns, true
	}
	return nil, false
}
