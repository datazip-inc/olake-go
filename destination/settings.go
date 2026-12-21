package destination

import (
	"github.com/apache/arrow-go/v18/arrow"

	"github.com/datazip-inc/olake/types"
)

// TableSettings is one stream's settings for its destination table. Built once per stream by the
// pipeline, read-only after.
type TableSettings struct {
	Ref                     TableRef
	Schema                  *arrow.Schema              // starting columns from discover; raw mode: the raw layout
	ResolveColumn           func(source string) string // source column → destination column, as the stream names them
	Raw                     bool                       // normalization off: fixed layout, no flatten / evolve / filter
	Append                  bool                       // append mode: data rows only, never a delete
	UpdateType              types.UpdateType           // "eq", "pos", "dv"
	UnmatchedUpdateAsInsert bool                       // ResolveUpsertOp: an unmatched u is stored as c
	PartitionRegex          string                     // as the user wrote it; Parquet keeps the text between blocks
	Partition               []PartitionField           // one per {...} block of the regex, in order, names resolved
}

// TableRef names a destination table.
type TableRef struct {
	Key                  string // the stream's ID: row-index directory, logs. Stable across syncs
	DestinationDatabase  string // the stream's destination_database, reformatted; "" = not set
	SourceNamespace      string // used when neither DestinationDatabase nor the engine's default is set
	DestinationTableName string // the stream's destination_table, else the stream name
}

// PartitionField is one {...} block of the partition regex. The pipeline reads Column and Source:
// raw mode copies the column from the source row by Source, the text as written, as today.
// Iceberg reads Args; Parquet parses its own blocks.
type PartitionField struct {
	Column string   // destination column name; now() becomes _olake_timestamp
	Source string   // the column as the regex writes it, trimmed as today
	Args   []string // the rest of the block, trimmed. Iceberg: [transform]
}
