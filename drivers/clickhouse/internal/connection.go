package driver

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/datazip-inc/olake/utils"
	"github.com/jmoiron/sqlx"
)

func (c *ClickHouse) Setup(ctx context.Context) error {
	if c.config == nil {
		return fmt.Errorf("configuration is missing")
	}

	if err := c.config.Validate(); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	tlsConfig, err := utils.BuildTLSConfig(
		c.config.Host,
		c.config.SSLConfiguration,
	)
	if err != nil {
		return fmt.Errorf("failed to configure TLS: %w", err)
	}

	options := &clickhouse.Options{
		Addr: []string{
			net.JoinHostPort(
				c.config.Host,
				fmt.Sprint(c.config.Port),
			),
		},
		Auth: clickhouse.Auth{
			Database: c.config.Database,
			Username: c.config.Username,
			Password: c.config.Password,
		},
		TLS:         tlsConfig,
		DialTimeout: 10 * time.Second,
	}

	db := clickhouse.OpenDB(options)
	client := sqlx.NewDb(db, "clickhouse")

	client.SetMaxOpenConns(c.config.MaxThreads)

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := client.PingContext(ctx); err != nil {
		client.Close()
		return fmt.Errorf("failed to connect to ClickHouse: %w", err)
	}

	c.client = client
	return nil
}
