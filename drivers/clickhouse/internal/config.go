package driver

import (
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/utils"
)

type Config struct {
	Host             string           `json:"host"`
	Port             int              `json:"port"`
	Database         string           `json:"database"`
	Username         string           `json:"username"`
	Password         string           `json:"password"`
	MaxThreads       int              `json:"max_threads"`
	RetryCount       int              `json:"retry_count"`
	SSLConfiguration *utils.SSLConfig `json:"ssl"`
}

func (c *Config) Validate() error {
	if strings.TrimSpace(c.Host) == "" {
		return fmt.Errorf("host is required")
	}

	if strings.Contains(c.Host, "://") {
		return fmt.Errorf("host must not contain a URL scheme")
	}

	if c.Port <= 0 || c.Port > 65535 {
		return fmt.Errorf("invalid port number")
	}

	if c.Username == "" {
		return fmt.Errorf("username is required")
	}

	if c.Database == "" {
		return fmt.Errorf("database name is required")
	}

	if err := utils.ApplyMaxThreadsDefault(&c.MaxThreads); err != nil {
		return err
	}

	if err := utils.ApplyRetryCountDefault(&c.RetryCount); err != nil {
		return err
	}

	if c.SSLConfiguration == nil {
		c.SSLConfiguration = &utils.SSLConfig{
			Mode: "disable",
		}
	}
	switch c.SSLConfiguration.Mode {
	case utils.SSLModeDisable,
		utils.SSLModeRequire,
		utils.SSLModeVerifyCA,
		utils.SSLModeVerifyFull:
		// Supported SSL modes.
	default:
		return fmt.Errorf(
			"unsupported SSL mode: %s",
			c.SSLConfiguration.Mode,
		)
	}

	if err := c.SSLConfiguration.Validate(); err != nil {
		return fmt.Errorf("invalid SSL configuration: %w", err)
	}

	return nil
}
