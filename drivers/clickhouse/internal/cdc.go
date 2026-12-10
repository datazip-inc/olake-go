package driver

import (
	"context"
	"fmt"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
)

func (c *ClickHouse) CDCSupported() bool {
	return false
}

func (c *ClickHouse) ChangeStreamConfig() (bool, bool, bool) {
	return false, false, false
}

func (c *ClickHouse) PreCDC(
	ctx context.Context,
	streams []types.StreamInterface,
) error {
	return fmt.Errorf("ClickHouse does not support native CDC")
}

func (c *ClickHouse) StreamChanges(
	ctx context.Context,
	identifier int,
	metadataState map[string]any,
	processFn abstract.CDCMsgFn,
) (any, error) {
	return nil, fmt.Errorf("ClickHouse does not support native CDC")
}

func (c *ClickHouse) PostCDC(
	ctx context.Context,
	identifier int,
) error {
	return fmt.Errorf("ClickHouse does not support native CDC")
}
