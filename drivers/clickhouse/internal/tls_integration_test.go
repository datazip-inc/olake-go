package driver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"testing"

	"github.com/datazip-inc/olake/utils"
)

func TestClickHouseLiveTLS(t *testing.T) {
	if os.Getenv("CLICKHOUSE_TLS_TEST") != "1" {
		t.Skip("live TLS testing is not enabled")
	}

	ca, err := os.ReadFile(
		"/tmp/olake-clickhouse-tls/ca.crt",
	)
	if err != nil {
		t.Fatal(err)
	}

	wrongCA, err := os.ReadFile(
		"/tmp/olake-clickhouse-tls/wrong-ca.crt",
	)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		mode    string
		ca      string
		wantErr bool
	}{
		{"Require TLS", "require", "", false},
		{"Verify CA", "verify-ca", string(ca), false},
		{"Verify Full", "verify-full", string(ca), false},
		{"Invalid CA", "verify-full", "invalid certificate", true},
		{"Untrusted CA", "verify-ca", string(wrongCA), true},
		{"Untrusted CA Full", "verify-full", string(wrongCA), true},
		{"Disabled TLS", "disable", "", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			driver := &ClickHouse{
				config: &Config{
					Host:       "127.0.0.1",
					Port:       19440,
					Database:   "testdb",
					Username:   "olake",
					Password:   "olake_test",
					MaxThreads: 3,
					RetryCount: 3,
					SSLConfiguration: &utils.SSLConfig{
						Mode:     tt.mode,
						ServerCA: tt.ca,
					},
				},
			}

			defer driver.Close()

			ctx := context.Background()
			err := driver.Setup(ctx)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected connection to fail")
				}
				t.Logf("Correctly rejected: %v", err)
				return
			}

			if err != nil {
				t.Fatal(err)
			}

			var result int
			err = driver.client.QueryRowContext(
				ctx, "SELECT 1",
			).Scan(&result)

			if err != nil {
				t.Fatal(err)
			}

			if result != 1 {
				t.Fatalf("unexpected result: %d", result)
			}

			t.Log("TLS connection and query successful")
		})
	}
}
func TestClickHouseTLSHostnameVerification(t *testing.T) {
	if os.Getenv("CLICKHOUSE_TLS_TEST") != "1" {
		t.Skip("live TLS testing is not enabled")
	}

	ca, err := os.ReadFile(
		"/tmp/olake-clickhouse-tls/ca.crt",
	)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		mode    string
		wantErr bool
	}{
		{"Verify CA Wrong Hostname", "verify-ca", false},
		{"Verify Full Wrong Hostname", "verify-full", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tlsConfig, err := utils.BuildTLSConfig(
				"wrong-host.example",
				&utils.SSLConfig{
					Mode:     tt.mode,
					ServerCA: string(ca),
				},
			)
			if err != nil {
				t.Fatal(err)
			}

			conn, err := tls.Dial(
				"tcp",
				"127.0.0.1:19440",
				tlsConfig,
			)

			if conn != nil {
				defer conn.Close()
			}

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected hostname verification to fail")
				}

				var hostnameErr x509.HostnameError
				if !errors.As(err, &hostnameErr) {
					t.Fatalf("expected hostname error, got: %v", err)
				}

				t.Logf("Correctly rejected hostname: %v", err)
				return
			}

			if err != nil {
				t.Fatal(err)
			}

			t.Log("TLS handshake successful")
		})
	}
}
