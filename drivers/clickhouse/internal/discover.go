package driver

import (
	"context"
	"fmt"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

func (c *ClickHouse) GetStreamNames(
	ctx context.Context,
) ([]types.StreamID, error) {

	logger.Info("Starting ClickHouse table discovery")

	query := `
		SELECT database, name
		FROM system.tables
		WHERE database = ?
		AND engine NOT IN ('View', 'MaterializedView')
		ORDER BY name
	`

	rows, err := c.client.QueryContext(
		ctx,
		query,
		c.config.Database,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"failed to discover ClickHouse tables: %w",
			err,
		)
	}

	defer rows.Close()

	var streams []types.StreamID

	for rows.Next() {
		var database, table string

		if err := rows.Scan(&database, &table); err != nil {
			return nil, fmt.Errorf(
				"failed to scan table: %w",
				err,
			)
		}

		streams = append(streams, types.StreamID{
			Namespace: database,
			Name:      table,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return streams, nil
}
