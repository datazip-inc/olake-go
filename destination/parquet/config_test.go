package parquet

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/parquet/azure"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
)

func TestConfigValidateMaxFileSizeMB(t *testing.T) {
	tests := []struct {
		name    string
		size    float64
		wantErr bool
	}{
		{
			name:    "zero is allowed (treated as unset, falls back to default)",
			size:    0,
			wantErr: false,
		},
		{
			name:    "positive value is allowed",
			size:    512,
			wantErr: false,
		},
		{
			name:    "fractional positive value is allowed",
			size:    0.125,
			wantErr: false,
		},
		{
			name:    "negative value is rejected",
			size:    -1,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Config{MaxFileSizeMB: tt.size}
			err := c.Validate()

			if tt.wantErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "max_file_size_mb")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestConfigValidateStore(t *testing.T) {
	azureCfg := Config{
		StorageType:             storageTypeAzure,
		AzureStorageAccountName: "myaccount",
		AzureContainerName:      "mycontainer",
	}

	tests := []struct {
		name    string
		cfg     *Config
		wantErr string
	}{
		{
			name: "omitted storage_type is valid",
			cfg: &Config{
				Bucket: "my-bucket",
				Region: "us-east-1",
			},
		},
		{
			name: "storage_type s3 is valid",
			cfg: &Config{
				StorageType: storageTypeS3,
				Bucket:      "my-bucket",
				Region:      "us-east-1",
			},
		},
		{
			name: "storage_type s3 is case-insensitive",
			cfg: &Config{
				StorageType: "s3",
				Bucket:      "my-bucket",
				Region:      "us-east-1",
			},
		},
		{
			name: "storage_type azure is case-insensitive",
			cfg: func() *Config {
				c := azureCfg
				c.StorageType = "azure"
				c.AzureAuthType = azure.AuthSharedKey
				c.AzureStorageAccountKey = "mykey"
				return &c
			}(),
		},
		{
			name: "azure fields without storage_type skip azure validate",
			cfg: &Config{
				AzureStorageAccountName: "myaccount",
				AzureContainerName:      "mycontainer",
			},
		},
		{
			name: "invalid storage_type",
			cfg: &Config{
				StorageType: "GCS",
			},
			wantErr: "storage_type must be",
		},
		{
			name: "azure shared key",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthSharedKey
				c.AzureStorageAccountKey = "mykey"
				return &c
			}(),
		},
		{
			name: "azure sas token",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthSASToken
				c.AzureSASToken = "sv=2023-11-03&sig=fake"
				return &c
			}(),
		},
		{
			name: "azure connection string",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthConnectionString
				c.AzureConnectionString = "AccountName=myaccount;AccountKey=key"
				return &c
			}(),
		},
		{
			name: "azure managed identity does not require dest JSON ids",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthIdentity
				return &c
			}(),
		},
		{
			name: "azure requires container",
			cfg: &Config{
				StorageType:   storageTypeAzure,
				AzureAuthType: azure.AuthSharedKey,
			},
			wantErr: "azure_container_name is required",
		},
		{
			name: "azure shared key requires account name and key",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthSharedKey
				return &c
			}(),
			wantErr: "azure_storage_account_key and azure_storage_account_name are required for shared-key",
		},
		{
			name: "azure sas requires token and account name",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthSASToken
				return &c
			}(),
			wantErr: "azure_sas_token and azure_storage_account_name are required for sas-token",
		},
		{
			name: "azure token auth requires account name",
			cfg: &Config{
				StorageType:        storageTypeAzure,
				AzureAuthType:      azure.AuthIdentity,
				AzureContainerName: "mycontainer",
			},
			wantErr: "azure_storage_account_name is required",
		},
		{
			name: "azure connection string does not require account name",
			cfg: &Config{
				StorageType:           storageTypeAzure,
				AzureAuthType:         azure.AuthConnectionString,
				AzureContainerName:    "mycontainer",
				AzureConnectionString: "AccountName=myaccount;AccountKey=key",
			},
		},
		{
			name: "azure connection string ignores account name and endpoint",
			cfg: &Config{
				StorageType:             storageTypeAzure,
				AzureAuthType:           azure.AuthConnectionString,
				AzureContainerName:      "mycontainer",
				AzureStorageAccountName: "otheraccount",
				AzureEndpoint:           "http://127.0.0.1:10000/devstoreaccount1",
				AzureConnectionString:   "AccountName=myaccount;AccountKey=key",
			},
		},
		{
			name: "azure connection string accepts a SAS and blob endpoint",
			cfg: &Config{
				StorageType:           storageTypeAzure,
				AzureAuthType:         azure.AuthConnectionString,
				AzureContainerName:    "mycontainer",
				AzureConnectionString: "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;SharedAccessSignature=sv=2023-11-03&sig=fake",
			},
		},
		{
			name: "azure connection string rejects UseDevelopmentStorage alone",
			cfg: &Config{
				StorageType:           storageTypeAzure,
				AzureAuthType:         azure.AuthConnectionString,
				AzureContainerName:    "mycontainer",
				AzureConnectionString: "UseDevelopmentStorage=true",
			},
			wantErr: "UseDevelopmentStorage=true is not supported; set AccountName, AccountKey, and BlobEndpoint",
		},
		{
			name: "azure connection string needs an account or blob endpoint",
			cfg: &Config{
				StorageType:           storageTypeAzure,
				AzureAuthType:         azure.AuthConnectionString,
				AzureContainerName:    "mycontainer",
				AzureConnectionString: "AccountKey=key",
			},
			wantErr: "azure_connection_string needs AccountName or BlobEndpoint",
		},
		{
			name: "azure connection string needs a key or SAS",
			cfg: &Config{
				StorageType:           storageTypeAzure,
				AzureAuthType:         azure.AuthConnectionString,
				AzureContainerName:    "mycontainer",
				AzureConnectionString: "AccountName=myaccount",
			},
			wantErr: "azure_connection_string needs AccountKey or SharedAccessSignature",
		},
		{
			name: "azure connection string requires connection string",
			cfg: func() *Config {
				c := azureCfg
				c.AzureAuthType = azure.AuthConnectionString
				return &c
			}(),
			wantErr: "azure_connection_string is required for connection-string",
		},
		{
			name: "azure requires auth type",
			cfg: func() *Config {
				c := azureCfg
				return &c
			}(),
			wantErr: "azure_auth_type must be",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestConfigUsingObjectStore(t *testing.T) {
	tests := []struct {
		name      string
		cfg       *Config
		wantAzure bool
		wantS3    bool
		wantKind  string
	}{
		{
			name: "bucket and region use s3",
			cfg: &Config{
				Bucket: "my-bucket",
				Region: "us-east-1",
			},
			wantS3:   true,
			wantKind: storageTypeS3,
		},
		{
			name: "bucket without region does not use s3",
			cfg: &Config{
				Bucket: "my-bucket",
			},
			wantKind: storageTypeS3,
		},
		{
			name: "azure fields without storage_type do not use azure",
			cfg: &Config{
				AzureStorageAccountName: "myaccount",
				AzureContainerName:      "mycontainer",
			},
			wantKind: storageTypeS3,
		},
		{
			name: "storage_type azure uses azure even with s3 fields",
			cfg: &Config{
				StorageType:             storageTypeAzure,
				AzureStorageAccountName: "myaccount",
				AzureContainerName:      "mycontainer",
				Bucket:                  "my-bucket",
				Region:                  "us-east-1",
			},
			wantAzure: true,
			wantKind:  storageTypeAzure,
		},
		{
			name: "storage_type azure is case-insensitive",
			cfg: &Config{
				StorageType:             "AZURE",
				AzureStorageAccountName: "myaccount",
				AzureContainerName:      "mycontainer",
			},
			wantAzure: true,
			wantKind:  storageTypeAzure,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.wantKind, tt.cfg.storageKind())
			require.Equal(t, tt.wantAzure, tt.cfg.usingAzure())
			require.Equal(t, tt.wantS3, tt.cfg.usingS3())
		})
	}
}

// specProperties collects every writer property of spec.json with its JSON type.
func specProperties(t *testing.T) map[string]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("resources", "spec.json"))
	require.NoError(t, err)
	var spec map[string]any
	require.NoError(t, json.Unmarshal(data, &spec))
	props := map[string]string{}
	var walk func(node any)
	walk = func(node any) {
		switch n := node.(type) {
		case map[string]any:
			if p, ok := n["properties"].(map[string]any); ok {
				for name, def := range p {
					if d, ok := def.(map[string]any); ok {
						if typ, ok := d["type"].(string); ok && typ != "object" {
							props[name] = typ
						}
					}
				}
			}
			for _, v := range n {
				walk(v)
			}
		case []any:
			for _, v := range n {
				walk(v)
			}
		}
	}
	walk(spec["properties"].(map[string]any)["writer"])
	return props
}

// TestConfigParsesEverySpecProperty parses one writer config holding every property of spec.json
// (and local_path, which the spec leaves to the CLI) and checks each reaches a Config field.
func TestConfigParsesEverySpecProperty(t *testing.T) {
	props := specProperties(t)
	require.Contains(t, props, "s3_bucket")
	require.Contains(t, props, "azure_container_name")
	require.Contains(t, props, "max_file_size_mb")

	writer := map[string]any{"local_path": "/tmp/olake-local"}
	for name, typ := range props {
		switch typ {
		case "number", "integer":
			writer[name] = 0.25
		case "boolean":
			writer[name] = true
		default:
			writer[name] = "value-of-" + name
		}
	}

	v2 := &Config{}
	require.NoError(t, utils.Unmarshal(writer, v2))
	vv := reflect.ValueOf(v2).Elem()

	// Every spec property reaches a field of the config, but the destination type itself.
	tags := map[string]bool{}
	for i := range vv.NumField() {
		tags[strings.Split(vv.Type().Field(i).Tag.Get("json"), ",")[0]] = true
	}
	var missing []string
	for name := range props {
		if !tags[name] && name != "type" {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	require.Empty(t, missing)
}

// TestConfigValidatesLikeToday pins Validate's result for each config, so a config earlier
// versions accepted or refused still is.
func TestConfigValidatesLikeToday(t *testing.T) {
	const authTypes = `azure_auth_type must be "shared-key", "sas-token", "connection-string", or ` +
		`"managed-or-workload-identity"`
	for _, tc := range []struct {
		writer map[string]any
		err    string
	}{
		{writer: map[string]any{"local_path": "/tmp/x"}},
		{writer: map[string]any{"s3_bucket": "b", "s3_region": "r", "s3_path": "/p"}},
		{writer: map[string]any{"storage_type": "gcs"}, err: `storage_type must be "S3" or "Azure"`},
		{writer: map[string]any{"max_file_size_mb": -1}, err: "max_file_size_mb must be 0 or greater"},
		{
			writer: map[string]any{"storage_type": "Azure", "azure_storage_account_name": "a", "azure_container_name": "c"},
			err:    authTypes,
		},
		{
			writer: map[string]any{"storage_type": "Azure", "azure_storage_account_name": "a", "azure_container_name": "c",
				"azure_auth_type": "shared_key"},
			err: authTypes,
		},
		{
			writer: map[string]any{"storage_type": "Azure", "azure_auth_type": "connection_string",
				"azure_connection_string": "UseDevelopmentStorage=true"},
			err: "azure_container_name is required",
		},
	} {
		cfg := &Config{}
		require.NoError(t, utils.Unmarshal(tc.writer, cfg))
		if tc.err == "" {
			require.NoError(t, cfg.Validate(), "%v", tc.writer)
			continue
		}
		require.EqualError(t, cfg.Validate(), tc.err, "%v", tc.writer)
	}
}

func TestMaxFileBytes(t *testing.T) {
	require.Equal(t, int64(512*1024*1024), (&Config{}).maxFileBytes())
	require.Equal(t, int64(512*1024*1024), (&Config{MaxFileSizeMB: -3}).maxFileBytes())
	require.Equal(t, int64(128*1024), (&Config{MaxFileSizeMB: 0.125}).maxFileBytes())
	require.Equal(t, int64(64*1024*1024), (&Config{MaxFileSizeMB: 64}).maxFileBytes())
}

func TestNewDestination(t *testing.T) {
	t.Run("registered for parquet", func(t *testing.T) {
		newFunc, ok := destination.Registered[types.Parquet]
		require.True(t, ok)
		d, err := newFunc(map[string]any{"local_path": t.TempDir()})
		require.NoError(t, err)
		require.IsType(t, &parquetDestination{}, d)
		require.NoError(t, d.Close(context.Background()))
	})

	t.Run("local mode has no store", func(t *testing.T) {
		d, err := newDestination(map[string]any{"local_path": "/tmp/x", "max_file_size_mb": 0.5})
		require.NoError(t, err)
		pd := d.(*parquetDestination)
		require.Nil(t, pd.store)
		require.Empty(t, pd.tempRoot)
		require.Equal(t, int64(512*1024), pd.maxFileBytes)
	})

	t.Run("s3 builds the store and uses the system temp folder", func(t *testing.T) {
		d, err := newDestination(map[string]any{
			"s3_bucket": "b", "s3_region": "us-east-1", "s3_path": "/p", "local_path": "/ignored",
		})
		require.NoError(t, err)
		pd := d.(*parquetDestination)
		require.NotNil(t, pd.store)
		require.Equal(t, "s3", storeKind(pd.store))
		require.Equal(t, "p/x", pd.store.ObjectKey("x"))
		require.Equal(t, os.TempDir(), pd.tempRoot)
	})

	t.Run("invalid config", func(t *testing.T) {
		_, err := newDestination(map[string]any{"max_file_size_mb": -1})
		require.ErrorContains(t, err, "max_file_size_mb")
		_, err = newDestination("not a config")
		require.Error(t, err)
	})
}

func TestCheck(t *testing.T) {
	ctx := context.Background()

	t.Run("local path is created and writable", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "nested", "out")
		require.NoError(t, newLocalDestination(dir).Check(ctx))
		require.DirExists(t, dir)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Empty(t, entries, "the probe file is removed")
	})

	t.Run("local path that is a file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(file, nil, 0o600))
		require.ErrorContains(t, newLocalDestination(file).Check(ctx), "failed to create path")
	})

	t.Run("no destination", func(t *testing.T) {
		err := (&parquetDestination{config: &Config{}}).Check(ctx)
		require.ErrorContains(t, err, "invalid configuration found")
		require.Equal(t, codeNoDestinationConfigured, errs.From(err).Code)
		require.Equal(t, errs.ConfigInvalid, errs.From(err).Category)
	})

	onEachStore(t, "object store writes a test object", func(t *testing.T, store *testStore) {
		d := store.open(t, "root")
		require.NoError(t, d.Check(t.Context()))
		keys := store.Keys("")
		require.Len(t, keys, 1)
		require.True(t, strings.HasPrefix(keys[0], "root/olake_writer_test/"), keys[0])
		require.Equal(t, []byte("write test"), store.Get(keys[0]))
		require.DirExists(t, d.tempRoot)
	})

	onEachStore(t, "object store refuses the key", func(t *testing.T, store *testStore) {
		require.ErrorContains(t, store.openWithKey(t, "root", store.wrongKey()).Check(t.Context()), "failed to write test file to "+store.kind)
		require.Empty(t, store.Keys(""))
	})

	onEachStore(t, "object store has no such bucket", func(t *testing.T, store *testStore) {
		missing := &testStore{Bucket: &destinationtest.Bucket{Name: store.Name + "-missing", Endpoint: store.Endpoint, User: store.User, Key: store.Key}, kind: store.kind}
		require.ErrorContains(t, missing.open(t, "root").Check(t.Context()), "failed to write test file to "+store.kind)
	})
}
