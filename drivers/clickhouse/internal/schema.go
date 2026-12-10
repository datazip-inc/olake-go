package driver

import (
	"context"
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/types"
)

func (c *ClickHouse) ProduceSchema(
	ctx context.Context,
	streamName types.StreamID,
) (*types.Stream, error) {

	stream := types.NewStream(
		streamName.Name,
		streamName.Namespace,
		nil,
	)

	query := `
		SELECT name, type
		FROM system.columns
		WHERE database = ?
		AND table = ?
		ORDER BY position
	`

	rows, err := c.client.QueryContext(
		ctx,
		query,
		streamName.Namespace,
		streamName.Name,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"failed to discover columns: %w", err,
		)
	}

	defer rows.Close()

	for rows.Next() {
		var columnName, columnType string

		if err := rows.Scan(
			&columnName,
			&columnType,
		); err != nil {
			return nil, err
		}

		dataType, supported :=
			reformatClickHouseDatatype(columnType)

		if !supported {
			return nil, fmt.Errorf(
				"unsupported ClickHouse type %s for column %s",
				columnType,
				columnName,
			)
		}

		nullable := strings.Contains(
			strings.ToLower(columnType),
			"nullable(",
		)

		stream.UpsertField(
			columnName,
			dataType,
			nullable,
			false,
		)

		if !nullable {
			switch dataType {
			case types.Int32,
				types.Int64,
				types.TimestampMicro:
				stream.WithCursorField(columnName)
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	stream.WithSyncMode(
		types.FULLREFRESH,
		types.INCREMENTAL,
	)

	return stream, nil
}
