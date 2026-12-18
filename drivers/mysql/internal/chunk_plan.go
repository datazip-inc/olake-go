package driver

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

// State keys saved next to a stream's chunks, so a resumed backfill reads its chunks on the columns, in
// the order, their boundaries were cut on. Chunks saved before these keys existed were cut on the
// primary key columns in name order (or on the chunk column), which chunkPlanForRead falls back to.
const (
	chunkColumnsKey      = "chunk_columns"
	chunkForcePrimaryKey = "chunk_force_primary"
)

// chunkPlan is what a stream's chunks are cut and read on.
type chunkPlan struct {
	// Columns are the key columns in boundary order; empty means the table is split by row offsets.
	Columns []string
	// ForcePrimary adds FORCE INDEX (`PRIMARY`): Columns are then the primary key in index order.
	ForcePrimary bool
}

// newChunkPlan picks the columns a new split cuts on. A chunk column is used as it is. Otherwise the
// primary key columns are taken in the order of the PRIMARY index: an index returns rows in its own
// column order only, so any other order makes MySQL sort the rest of the table for every boundary.
func (m *MySQL) newChunkPlan(ctx context.Context, stream types.StreamInterface) (chunkPlan, error) {
	if chunkColumn := stream.Self().StreamMetadata.ChunkColumn; chunkColumn != "" {
		return chunkPlan{Columns: []string{chunkColumn}}, nil
	}
	pkColumns := stream.GetStream().SourceDefinedPrimaryKey.Array()
	if len(pkColumns) == 0 {
		return chunkPlan{}, nil
	}
	ordered, err := m.primaryIndexColumns(ctx, stream)
	if err != nil {
		return chunkPlan{}, fmt.Errorf("failed to read the primary key order of stream %s: %w", stream.ID(), err)
	}
	if sameColumns(ordered, pkColumns) {
		return chunkPlan{Columns: ordered, ForcePrimary: true}, nil
	}
	// The discovered key is not the PRIMARY index (e.g. MySQL marks a unique NOT NULL index PRI when a
	// table has no primary key), so keep the old name order and no index hint.
	// TODO: when the table has no PRIMARY KEY, InnoDB clusters on the first UNIQUE NOT NULL index: read that
	// index's column order and FORCE INDEX it, so these tables do not filesort either.
	sort.Strings(pkColumns)
	logger.Warnf("stream %s: key columns %v are not the PRIMARY index %v, chunking on them in name order", stream.ID(), pkColumns, ordered)
	return chunkPlan{Columns: pkColumns}, nil
}

// primaryIndexColumns returns the PRIMARY index columns of the stream's table in index order.
func (m *MySQL) primaryIndexColumns(ctx context.Context, stream types.StreamInterface) ([]string, error) {
	rows, err := m.client.QueryContext(ctx, jdbc.MySQLPrimaryKeyOrderQuery(), stream.Namespace(), stream.Name())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return columns, rows.Err()
}

// saveChunkPlan keeps the plan for this sync's chunk reads and, when the chunks are saved in the state
// (every mode but full refresh), saves it with them for a resumed backfill.
func (m *MySQL) saveChunkPlan(stream types.StreamInterface, plan chunkPlan) {
	if m.chunkPlans != nil {
		m.chunkPlans.Store(stream.ID(), plan)
	}
	if m.state == nil || stream.Self().GetSyncMode() == types.FULLREFRESH {
		return
	}
	columns := plan.Columns
	if columns == nil {
		columns = []string{}
	}
	m.state.SetCursor(stream.Self(), chunkColumnsKey, columns)
	m.state.SetCursor(stream.Self(), chunkForcePrimaryKey, plan.ForcePrimary)
}

// chunkPlanForRead returns the plan the stream's chunks were cut on: this sync's split, else the plan
// saved with the chunks, else the plan of chunks saved before plans were saved.
func (m *MySQL) chunkPlanForRead(stream types.StreamInterface) chunkPlan {
	if m.chunkPlans != nil {
		if plan, ok := m.chunkPlans.Load(stream.ID()); ok {
			return plan.(chunkPlan)
		}
	}
	if m.state != nil {
		if columns, ok := stringList(m.state.GetCursor(stream.Self(), chunkColumnsKey)); ok {
			force, _ := m.state.GetCursor(stream.Self(), chunkForcePrimaryKey).(bool)
			return chunkPlan{Columns: columns, ForcePrimary: force}
		}
	}
	if chunkColumn := stream.Self().StreamMetadata.ChunkColumn; chunkColumn != "" {
		return chunkPlan{Columns: []string{chunkColumn}}
	}
	pkColumns := stream.GetStream().SourceDefinedPrimaryKey.Array()
	sort.Strings(pkColumns)
	return chunkPlan{Columns: pkColumns}
}

// checkChunkPlan explains the first boundary query before it runs. A boundary query that sorts or scans
// the whole table spills the rest of the table to tmpdir once per chunk, which can fill the disk. On the
// primary key with FORCE INDEX that is never expected, so it fails the split; on a chunk column or a
// key that is not the PRIMARY index it only warns, as small tables sort in memory. When EXPLAIN itself
// fails, the check is skipped.
func checkChunkPlan(ctx context.Context, tx *sql.Tx, stream types.StreamInterface, plan chunkPlan, query string, args []any) error {
	rows, err := tx.QueryContext(ctx, "EXPLAIN "+query, args...)
	if err != nil {
		logger.Warnf("stream %s: failed to explain the chunk boundary query, skipping the plan check: %s", stream.ID(), err)
		return nil
	}
	problems, err := planProblems(rows)
	if err != nil {
		logger.Warnf("stream %s: failed to read the chunk boundary plan, skipping the plan check: %s", stream.ID(), err)
		return nil
	}
	if len(problems) == 0 {
		return nil
	}
	err = fmt.Errorf("the chunk boundary query of stream %s would use %s on columns %v; every boundary would sort or read the rest of the table",
		stream.ID(), strings.Join(problems, " and "), plan.Columns)
	if plan.ForcePrimary {
		return errs.Precondition(errs.ResourceExhausted, codeChunkPlanUnsafe, err)
	}
	logger.Warnf("%s; add an index on the chunk columns for large tables", err)
	return nil
}

// planProblems returns "filesort" and "a full table scan" when an EXPLAIN row of a base table shows them.
// Rows of derived tables (<derivedN>) are skipped: scanning the one-row derived result is expected.
func planProblems(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var problems []string
	for rows.Next() {
		values := make([]sql.NullString, len(names))
		pointers := make([]any, len(names))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		field := func(name string) string {
			for i, column := range names {
				if strings.EqualFold(column, name) {
					return values[i].String
				}
			}
			return ""
		}
		if strings.HasPrefix(field("table"), "<") {
			continue
		}
		if strings.EqualFold(field("type"), "ALL") && !slices.Contains(problems, "a full table scan") {
			problems = append(problems, "a full table scan")
		}
		if strings.Contains(field("Extra"), "Using filesort") && !slices.Contains(problems, "filesort") {
			problems = append(problems, "filesort")
		}
	}
	return problems, rows.Err()
}

// sameColumns reports whether both lists hold the same columns, in any order.
func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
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
