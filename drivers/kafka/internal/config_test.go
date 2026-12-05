package driver

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func generateTestCAPEM(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-kafka-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestConfigValidate_SSLServerCAOptional(t *testing.T) {
	emptyCAFile := filepath.Join(t.TempDir(), "empty-ca.pem")
	require.NoError(t, os.WriteFile(emptyCAFile, []byte("   \n"), 0600))

	validCAFile := filepath.Join(t.TempDir(), "valid-ca.pem")
	require.NoError(t, os.WriteFile(validCAFile, generateTestCAPEM(t), 0600))

	tests := []struct {
		name    string
		proto   ProtocolConfig
		wantErr string
	}{
		{
			name: "SSL default inline block without server_ca passes",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourceInline},
			},
		},
		{
			name: "SSL empty ssl object passes",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL:              &utils.SSLConfig{},
			},
		},
		{
			name: "SASL_SSL default inline block without server_ca passes",
			proto: ProtocolConfig{
				SecurityProtocol: "SASL_SSL",
				SASLMechanism:    "SCRAM-SHA-512",
				SASLJAASConfig:   `org.apache.kafka.common.security.scram.ScramLoginModule required username="u" password="p";`,
				SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourceInline},
			},
		},
		{
			name: "SSL path mode without server_ca_path passes",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourcePath},
			},
		},
		{
			name: "SSL path mode with valid server_ca_path passes",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL: &utils.SSLConfig{
					CertSource:   utils.SSLCertSourcePath,
					ServerCAPath: validCAFile,
				},
			},
		},
		{
			name: "SSL path mode with empty server_ca_path file errors",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL: &utils.SSLConfig{
					CertSource:   utils.SSLCertSourcePath,
					ServerCAPath: emptyCAFile,
				},
			},
			wantErr: "server CA certificate file at 'ssl.server_ca_path' is empty",
		},
		{
			name: "SSL mTLS still requires client_key with client_cert",
			proto: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL: &utils.SSLConfig{
					CertSource: utils.SSLCertSourceInline,
					ClientCert: "dummy-cert",
				},
			},
			wantErr: "both client_cert and client_key must be provided together for mTLS",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{
				BootstrapServers: "localhost:9092",
				Protocol:         tt.proto,
			}
			err := cfg.Validate()
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestBuildTLSConfig_SystemTrustAndSkipVerify(t *testing.T) {
	caPEM := string(generateTestCAPEM(t))

	t.Run("tls_skip_verify applies without ssl block", func(t *testing.T) {
		k := &Kafka{config: &Config{Protocol: ProtocolConfig{
			SecurityProtocol: "SSL",
			TLSSkipVerify:    true,
		}}}
		tlsCfg, err := k.buildTLSConfig()
		require.NoError(t, err)
		assert.True(t, tlsCfg.InsecureSkipVerify)
		assert.Nil(t, tlsCfg.RootCAs)
	})

	t.Run("empty server_ca uses system trust store", func(t *testing.T) {
		k := &Kafka{config: &Config{Protocol: ProtocolConfig{
			SecurityProtocol: "SSL",
			SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourceInline},
		}}}
		tlsCfg, err := k.buildTLSConfig()
		require.NoError(t, err)
		assert.False(t, tlsCfg.InsecureSkipVerify)
		assert.Nil(t, tlsCfg.RootCAs)
	})

	t.Run("explicit server_ca populates RootCAs", func(t *testing.T) {
		k := &Kafka{config: &Config{Protocol: ProtocolConfig{
			SecurityProtocol: "SSL",
			SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourceInline, ServerCA: caPEM},
		}}}
		tlsCfg, err := k.buildTLSConfig()
		require.NoError(t, err)
		assert.NotNil(t, tlsCfg.RootCAs)
	})

	t.Run("tls handshake respects skip_verify without ssl block", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		addr := strings.TrimPrefix(srv.URL, "https://")

		kSkip := &Kafka{config: &Config{Protocol: ProtocolConfig{
			SecurityProtocol: "SSL",
			TLSSkipVerify:    true,
		}}}
		skipCfg, err := kSkip.buildTLSConfig()
		require.NoError(t, err)
		conn, err := tls.Dial("tcp", addr, skipCfg)
		require.NoError(t, err)
		require.NoError(t, conn.Close())

		kVerify := &Kafka{config: &Config{Protocol: ProtocolConfig{
			SecurityProtocol: "SSL",
			SSL:              &utils.SSLConfig{CertSource: utils.SSLCertSourceInline},
		}}}
		verifyCfg, err := kVerify.buildTLSConfig()
		require.NoError(t, err)
		_, err = tls.Dial("tcp", addr, verifyCfg)
		require.Error(t, err)
	})
}
