package driver

import (
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/jmoiron/sqlx"
)

type ClickHouse struct {
	config *Config
	client *sqlx.DB
	state  *types.State
}

func (c *ClickHouse) GetConfigRef() abstract.Config {
	c.config = &Config{}
	return c.config
}

func (c *ClickHouse) Spec() any {
	return Config{}
}

func (c *ClickHouse) Type() string {
	return string(constants.ClickHouse)
}

func (c *ClickHouse) SetupState(state *types.State) {
	c.state = state
}

func (c *ClickHouse) MaxConnections() int {
	return c.config.MaxThreads
}

func (c *ClickHouse) MaxRetries() int {
	return c.config.RetryCount
}

func (c *ClickHouse) Close() error {
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
