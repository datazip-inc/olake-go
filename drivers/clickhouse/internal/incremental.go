package driver

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
)

func (c *ClickHouse) StreamIncrementalChanges(
	ctx context.Context,
	stream types.StreamInterface,
	processFn abstract.BackfillMsgFn,
) error {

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

	query, args, err := jdbc.BuildIncrementalQuery(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to build incremental query: %w", err)
	}

	customFilter, customArgs, err := buildClickHouseFilter(stream)
	if err != nil {
		return fmt.Errorf(
			"failed to build custom filter: %w", err,
		)
	}

	if customFilter != "" {
		query += " AND (" + customFilter + ")"
		args = append(args, customArgs...)
	}

	rows, err := c.client.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to execute incremental query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		record := make(map[string]any)

		rowBytes, err := jdbc.MapScan(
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

		if err := processFn(ctx, record, rowBytes); err != nil {
			return err
		}
	}

	return rows.Err()
}

func (c *ClickHouse) FetchMaxCursorValues(
	ctx context.Context,
	stream types.StreamInterface,
) (any, any, error) {

	primary, secondary := stream.Cursor()

	if primary == "" {
		return nil, nil, fmt.Errorf("cursor column is required")
	}

	if secondary != "" {
		return nil, nil, fmt.Errorf("secondary cursor is not supported yet")
	}

	query := fmt.Sprintf(
		"SELECT maxOrNull(%s) FROM %s.%s",
		quoteIdentifier(primary),
		quoteIdentifier(stream.Namespace()),
		quoteIdentifier(stream.Name()),
	)

	var maxPrimary any

	if err := c.client.QueryRowContext(
		ctx, query,
	).Scan(&maxPrimary); err != nil {
		return nil, nil, fmt.Errorf("failed to fetch maximum cursor: %w", err)
	}

	if t, ok := maxPrimary.(time.Time); ok {
		maxPrimary = t.UTC()
	}

	return maxPrimary, nil, nil
}
