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
// When the index cannot give that order, because a part indexes only a prefix of its column or the parts mix
// directions, the plan still follows the index and a warning says the queries may sort.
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
	var hasPrefix bool
	for rows.Next() {
		var name, column, direction string
		var prefix bool
		if err := rows.Scan(&name, &column, &prefix, &direction); err != nil {
			return chunkPlan{}, fmt.Errorf("failed to scan an index of stream %s: %w", stream.ID(), err)
		}
		if name != index {
			index, indexColumns, directions, hasPrefix = name, nil, nil, false
		}
		indexColumns = append(indexColumns, column)
		directions = append(directions, direction)
		hasPrefix = hasPrefix || prefix
		if sameColumns(indexColumns, columns) {
			if gap := indexOrderGap(hasPrefix, directions); gap != "" {
				logger.Warnf("stream %s: no index orders %v (index %s %s), so MySQL may sort the table for every chunk boundary",
					stream.ID(), indexColumns, index, gap)
			} else {
				logger.Infof("stream %s: chunking on %v in the order of index %s", stream.ID(), indexColumns, index)
			}
			return chunkPlan{Columns: indexColumns}, nil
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

// indexOrderGap says why an index cannot return its rows in the order of all its parts, or "" when it can: a part
// that indexes only a prefix of its column, or parts that mix ascending and descending (all descending is read
// backward).
// TODO: plan around these gaps instead of only warning: cut boundaries on the leading parts the index can order
// (up to the first prefix part, or the first part whose direction differs), so no chunk query sorts.
func indexOrderGap(hasPrefix bool, directions []string) string {
	switch {
	case hasPrefix:
		return "has a part on a column prefix"
	case slices.Contains(directions, "A") && slices.Contains(directions, "D"):
		return "mixes ascending and descending parts"
	}
	return ""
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
