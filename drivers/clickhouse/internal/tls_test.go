package driver

import (
	"crypto/tls"
	"testing"

	"github.com/datazip-inc/olake/utils"
)

func TestClickHouseTLSConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		mode    string
		wantErr bool
	}{
		{"Disabled TLS", "disable", false},
		{"Required TLS", "require", false},
		{"Verify CA without certificate", "verify-ca", true},
		{"Verify full without certificate", "verify-full", true},
		{"Invalid SSL mode", "invalid", true},
		{"Empty SSL mode", "", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &Config{
				Host:       "localhost",
				Port:       9440,
				Database:   "testdb",
				Username:   "default",
				MaxThreads: 3,
				RetryCount: 3,
				SSLConfiguration: &utils.SSLConfig{
					Mode: tt.mode,
				},
			}

			err := config.Validate()

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"Validate() error = %v, wantErr = %v",
					err, tt.wantErr,
				)
			}

			if tt.wantErr {
				return
			}

			tlsConfig, err := utils.BuildTLSConfig(
				config.Host,
				config.SSLConfiguration,
			)
			if err != nil {
				t.Fatal(err)
			}

			switch tt.mode {
			case "disable":
				if tlsConfig != nil {
					t.Fatal("expected nil TLS configuration")
				}

			case "require":
				if tlsConfig == nil {
					t.Fatal("expected TLS configuration")
				}

				if tlsConfig.MinVersion != tls.VersionTLS12 {
					t.Fatal("expected minimum TLS version 1.2")
				}

				if !tlsConfig.InsecureSkipVerify {
					t.Fatal("require mode should skip verification")
				}
			}
		})
	}
}
