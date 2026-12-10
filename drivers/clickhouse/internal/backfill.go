package driver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
)

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(
		strings.ReplaceAll(name, "\\", "\\\\"),
		"`", "\\`",
	) + "`"
}
func (c *ClickHouse) getChunkColumn(
	ctx context.Context,
	stream types.StreamInterface,
) (string, error) {

	configuredColumn := stream.Self().StreamMetadata.ChunkColumn

	query := `
		SELECT name
		FROM system.columns
		WHERE database = ?
		  AND table = ?
		  AND type IN (
		      'Int8', 'Int16', 'Int32', 'Int64',
		      'UInt8', 'UInt16', 'UInt32'
		  )
	`

	args := []any{
		stream.Namespace(),
		stream.Name(),
	}

	if configuredColumn != "" {
		query += " AND name = ?"
		args = append(args, configuredColumn)
	} else {
		query += " AND is_in_sorting_key = 1"
	}

	query += " ORDER BY position LIMIT 1"

	var column string

	err := c.client.QueryRowContext(
		ctx, query, args...,
	).Scan(&column)

	if err == sql.ErrNoRows {
		if configuredColumn != "" {
			return "", fmt.Errorf(
				"unsupported chunk column: %s",
				configuredColumn,
			)
		}

		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf(
			"failed to discover chunk column: %w", err,
		)
	}

	return column, nil
}

func (c *ClickHouse) GetOrSplitChunks(
	ctx context.Context,
	pool *destination.WriterPool,
	stream types.StreamInterface,
) (*types.Set[types.Chunk], error) {

	chunks := types.NewSet[types.Chunk]()

	column, err := c.getChunkColumn(ctx, stream)
	if err != nil {
		return nil, err
	}

	if column == "" || c.MaxConnections() <= 1 {
		chunks.Insert(types.Chunk{Min: nil, Max: nil})
		return chunks, nil
	}

	query := fmt.Sprintf(
		"SELECT minOrNull(%s), maxOrNull(%s) FROM %s.%s",
		quoteIdentifier(column),
		quoteIdentifier(column),
		quoteIdentifier(stream.Namespace()),
		quoteIdentifier(stream.Name()),
	)

	var minValue, maxValue sql.NullInt64

	err = c.client.QueryRowContext(ctx, query).Scan(
		&minValue, &maxValue,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to fetch chunk boundaries: %w", err,
		)
	}

	if !minValue.Valid || !maxValue.Valid {
		return chunks, nil
	}

	if minValue.Int64 == maxValue.Int64 {
		chunks.Insert(types.Chunk{Min: nil, Max: nil})
		return chunks, nil
	}

	// Use unsigned arithmetic to avoid signed overflow.
	span := uint64(maxValue.Int64) - uint64(minValue.Int64)
	workers := uint64(c.MaxConnections())
	step := span/workers + 1

	var previous any

	for offset := step; offset <= span; {
		boundary := fmt.Sprint(
			int64(uint64(minValue.Int64) + offset),
		)

		chunks.Insert(types.Chunk{
			Min: previous,
			Max: boundary,
		})

		previous = boundary

		if span-offset < step {
			break
		}
		offset += step
	}

	chunks.Insert(types.Chunk{
		Min: previous,
		Max: nil,
	})

	return chunks, nil
}

func (c *ClickHouse) ChunkIterator(
	ctx context.Context,
	stream types.StreamInterface,
	chunk types.Chunk,
	onMessage abstract.BackfillMsgFn,
) error {

	query := fmt.Sprintf(
		"SELECT * FROM %s.%s",
		quoteIdentifier(stream.Namespace()),
		quoteIdentifier(stream.Name()),
	)

	var conditions []string
	var args []any

	if chunk.Min != nil || chunk.Max != nil {
		column, err := c.getChunkColumn(ctx, stream)
		if err != nil {
			return err
		}

		if column == "" {
			return fmt.Errorf("chunk column is missing")
		}

		if chunk.Min != nil {
			conditions = append(conditions,
				quoteIdentifier(column)+" >= toInt64(?)")
			args = append(args, fmt.Sprint(chunk.Min))
		}

		if chunk.Max != nil {
			conditions = append(conditions,
				quoteIdentifier(column)+" < toInt64(?)")
			args = append(args, fmt.Sprint(chunk.Max))
		}
	}
	if stream.GetSyncMode() == types.INCREMENTAL {
		if c.state == nil {
			return fmt.Errorf("incremental state is missing")
		}

		primary, secondary := stream.Cursor()

		if primary == "" {
			return fmt.Errorf("cursor column is required")
		}

		if secondary != "" {
			return fmt.Errorf("secondary cursor is not supported yet")
		}

		opts := jdbc.DriverOptions{
			Driver: constants.ClickHouse,
			Stream: stream,
			State:  c.state,
			Client: c.client,
		}

		thresholdFilter, thresholdArgs, err :=
			jdbc.ThresholdFilter(ctx, opts)

		if err != nil {
			return fmt.Errorf(
				"failed to build threshold filter: %w", err,
			)
		}

		if thresholdFilter != "" {
			conditions = append(
				conditions, "("+thresholdFilter+")",
			)
			args = append(args, thresholdArgs...)
		}
	}
	customFilter, customArgs, err := buildClickHouseFilter(stream)
	if err != nil {
		return fmt.Errorf(
			"failed to build custom filter: %w", err,
		)
	}

	if customFilter != "" {
		conditions = append(
			conditions, "("+customFilter+")",
		)
		args = append(args, customArgs...)
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	rows, err := c.client.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to read ClickHouse table: %w", err)
	}

	defer rows.Close()

	for rows.Next() {
		record := make(map[string]any)

		sourceBytes, err := jdbc.MapScan(
			rows,
			record,
			c.dataTypeConverter,
			clickhouseColumnSizer,
			func(colType *sql.ColumnType) string {
				return colType.DatabaseTypeName()
			},
		)

		if err != nil {
			return fmt.Errorf("failed to scan record: %w", err)
		}

		if err := onMessage(ctx, record, sourceBytes); err != nil {
			return err
		}
	}

	return rows.Err()
}

func clickhouseColumnSizer(
	colType *sql.ColumnType,
) func(v any) int64 {

	return func(v any) int64 {
		switch value := v.(type) {
		case nil:
			return 0
		case int8, uint8, bool:
			return 1
		case int16, uint16:
			return 2
		case int32, uint32, float32:
			return 4
		case int64, uint64, float64:
			return 8
		case string:
			return int64(len(value))
		case []byte:
			return int64(len(value))
		default:
			return int64(len(fmt.Sprint(value)))
		}
	}
}
