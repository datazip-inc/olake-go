package driver

import (
	"crypto/tls"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/kafka"
	"github.com/datazip-inc/olake/utils"
)

func TestConfigValidate(t *testing.T) {
	testCases := []struct {
		name           string
		config         Config
		wantMaxThreads int
		wantRetryCount int
		wantErr        string
	}{
		{
			name: "a plaintext config takes the default threads and retries",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			},
			wantMaxThreads: constants.DefaultThreadCount,
			wantRetryCount: constants.DefaultRetryCount,
		},
		{
			name: "keeps the threads and retries it sets",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
				MaxThreads:       3,
				RetryCount:       2,
			},
			wantMaxThreads: 3,
			wantRetryCount: 2,
		},
		{
			name: "a SASL config with its mechanism and JAAS config is valid",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SASL_PLAINTEXT",
					SASLMechanism:    "PLAIN",
					SASLJAASConfig:   `org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="p";`,
				},
			},
			wantMaxThreads: constants.DefaultThreadCount,
			wantRetryCount: constants.DefaultRetryCount,
		},
		{
			name: "a config without bootstrap servers fails",
			config: Config{
				Protocol: ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			},
			wantErr: "bootstrap_servers is required",
		},
		{
			name: "a config without a security protocol fails",
			config: Config{
				BootstrapServers: "localhost:9092",
			},
			wantErr: "security_protocol must be one of",
		},
		{
			name: "a SASL config without a mechanism fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SASL_SSL",
					SASLJAASConfig:   "jaas",
				},
			},
			wantErr: "sasl_mechanism must be either PLAIN or SCRAM-SHA-512",
		},
		{
			name: "a SASL config without a JAAS config fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SASL_PLAINTEXT",
					SASLMechanism:    "PLAIN",
				},
			},
			wantErr: "sasl_jaas_config must be provided",
		},
		{
			name: "an empty SSL config falls back to system trust store",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SSL",
					SSL:              &utils.SSLConfig{},
				},
			},
			wantMaxThreads: constants.DefaultThreadCount,
			wantRetryCount: constants.DefaultRetryCount,
		},
		{
			name: "an inline SSL config without server CA falls back to system trust store",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SSL",
					SSL: &utils.SSLConfig{
						CertSource: utils.SSLCertSourceInline,
					},
				},
			},
			wantMaxThreads: constants.DefaultThreadCount,
			wantRetryCount: constants.DefaultRetryCount,
		},
		{
			name: "a SASL_SSL config with inline SSL and no server CA is valid",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SASL_SSL",
					SASLMechanism:    "SCRAM-SHA-512",
					SASLJAASConfig:   `org.apache.kafka.common.security.scram.ScramLoginModule required username="u" password="p";`,
					SSL: &utils.SSLConfig{
						CertSource: utils.SSLCertSourceInline,
					},
				},
			},
			wantMaxThreads: constants.DefaultThreadCount,
			wantRetryCount: constants.DefaultRetryCount,
		},
		{
			name: "an SSL client certificate without its key fails even without server CA",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SSL",
					SSL: &utils.SSLConfig{
						ClientCert: "cert",
					},
				},
			},
			wantErr: "both client_cert and client_key must be provided together",
		},
		{
			name: "an SSL client certificate without its key fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SSL",
					SSL: &utils.SSLConfig{
						ServerCA:   "ca",
						ClientCert: "cert",
					},
				},
			},
			wantErr: "both client_cert and client_key must be provided together",
		},
		{
			name: "an SSL config with an unknown certificate source fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol: ProtocolConfig{
					SecurityProtocol: "SSL",
					SSL: &utils.SSLConfig{
						CertSource: "vault",
					},
				},
			},
			wantErr: "'ssl.cert_source' must be",
		},
		{
			name: "a schema registry without an endpoint fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
				SchemaRegistry:   &kafka.SchemaRegistryClient{},
			},
			wantErr: "schema registry endpoint is required",
		},
		{
			name: "negative max threads fail",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
				MaxThreads:       -1,
			},
			wantErr: "max threads",
		},
		{
			name: "a negative retry count fails",
			config: Config{
				BootstrapServers: "localhost:9092",
				Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
				RetryCount:       -1,
			},
			wantErr: "retry count",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config

			err := config.Validate()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantMaxThreads, config.MaxThreads)
			require.Equal(t, tc.wantRetryCount, config.RetryCount)
		})
	}
}

func TestBuildTLSConfig(t *testing.T) {
	testCases := []struct {
		name           string
		protocol       ProtocolConfig
		wantSkipVerify bool
		wantNilRootCAs bool
		wantErr        string
	}{
		{
			name: "nil ssl block uses system trust store and respects default tls_skip_verify",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
			},
			wantSkipVerify: false,
			wantNilRootCAs: true,
		},
		{
			name: "nil ssl block applies tls_skip_verify true",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				TLSSkipVerify:    true,
			},
			wantSkipVerify: true,
			wantNilRootCAs: true,
		},
		{
			name: "inline ssl block without server CA uses system trust store",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL: &utils.SSLConfig{
					CertSource: utils.SSLCertSourceInline,
				},
			},
			wantSkipVerify: false,
			wantNilRootCAs: true,
		},
		{
			name: "inline ssl block without server CA applies tls_skip_verify true",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				TLSSkipVerify:    true,
				SSL: &utils.SSLConfig{
					CertSource: utils.SSLCertSourceInline,
				},
			},
			wantSkipVerify: true,
			wantNilRootCAs: true,
		},
		{
			name: "invalid server CA PEM fails",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL: &utils.SSLConfig{
					ServerCA: "not-a-valid-pem",
				},
			},
			wantErr: "failed to parse CA certificate",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			k := &Kafka{config: &Config{Protocol: tc.protocol}}
			tlsCfg, err := k.buildTLSConfig()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, tlsCfg)
			require.Equal(t, uint16(tls.VersionTLS12), tlsCfg.MinVersion)
			require.Equal(t, tc.wantSkipVerify, tlsCfg.InsecureSkipVerify)
			if tc.wantNilRootCAs {
				require.Nil(t, tlsCfg.RootCAs)
			}
		})
	}
}
