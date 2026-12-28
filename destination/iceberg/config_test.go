package iceberg

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// specProperty is one writer property of spec.json.
type specProperty struct {
	Type    string `json:"type"`
	Const   any    `json:"const"`
	Enum    []any  `json:"enum"`
	Default any    `json:"default"`
}

// specVariants reads destination/iceberg/resources/spec.json: the writer's common properties and,
// per catalog type, the properties its variant adds.
func specVariants(t *testing.T) (common map[string]specProperty, variants []map[string]specProperty) {
	t.Helper()
	raw, err := os.ReadFile("resources/spec.json")
	require.NoError(t, err)
	var spec struct {
		Properties struct {
			Writer struct {
				Properties   map[string]specProperty `json:"properties"`
				Dependencies map[string]struct {
					OneOf []struct {
						Properties map[string]specProperty `json:"properties"`
					} `json:"oneOf"`
				} `json:"dependencies"`
			} `json:"writer"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &spec))
	common = spec.Properties.Writer.Properties
	require.NotEmpty(t, common)
	for _, dep := range spec.Properties.Writer.Dependencies {
		for _, v := range dep.OneOf {
			variants = append(variants, v.Properties)
		}
	}
	require.NotEmpty(t, variants)
	return common, variants
}

// TestConfigReadsEverySpecProperty: every property spec.json offers lands in a Config field.
func TestConfigReadsEverySpecProperty(t *testing.T) {
	common, variants := specVariants(t)
	tags := map[string]bool{}
	for f := range reflect.TypeFor[Config]().Fields() {
		name, _, _ := cutTag(f.Tag.Get("json"))
		tags[name] = true
	}
	var missing []string
	check := func(props map[string]specProperty) {
		for name := range props {
			if !tags[name] && !slices.Contains(missing, name) {
				missing = append(missing, name)
			}
		}
	}
	check(common)
	for _, v := range variants {
		check(v)
	}
	sort.Strings(missing)
	assert.Empty(t, missing, "spec properties no Config field reads")
}

func cutTag(tag string) (string, string, bool) {
	for i := range len(tag) {
		if tag[i] == ',' {
			return tag[:i], tag[i+1:], true
		}
	}
	return tag, "", false
}

func TestAccessDelegationHeader(t *testing.T) {
	const headerKey = "header.X-Iceberg-Access-Delegation"

	testCases := []struct {
		name       string
		catalog    CatalogType
		configured string
		expected   string
	}{
		{
			name:     "biglake requests vended credentials",
			catalog:  "biglake",
			expected: "vended-credentials",
		},
		{
			name:     "horizon requests vended credentials",
			catalog:  "horizon",
			expected: "vended-credentials",
		},
		{
			name:    "generic rest sends no header by default",
			catalog: RestCatalog,
		},
		{
			name:       "generic rest keeps a configured value",
			catalog:    RestCatalog,
			configured: "vended-credentials",
			expected:   "vended-credentials",
		},
		{
			name:    "polaris sends no header by default",
			catalog: "polaris",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{
				CatalogType:          tc.catalog,
				IcebergS3Path:        "gs://test-bucket",
				RestCatalogURL:       "https://catalog.example.com",
				RESTAccessDelegation: tc.configured,
				JarPath:              "olake-iceberg-java-writer.jar",
			}
			require.NoError(t, config.Validate())

			raw, err := getServerConfigJSON(config, defaultServerPort, false, "", "")
			require.NoError(t, err)

			var serverConfig map[string]any
			require.NoError(t, json.Unmarshal(raw, &serverConfig))

			header, sent := serverConfig[headerKey]
			if tc.expected == "" {
				assert.False(t, sent, "expected no %s, got %v", headerKey, header)
				return
			}
			assert.Equal(t, tc.expected, header)
		})
	}
}

// The prefix is spelled out because the JVM side (IcebergUtil.WRITE_PROPERTY_PREFIX) must use the same one.
func TestWritePropertiesReachTheJVM(t *testing.T) {
	config := &Config{
		CatalogType:     RestCatalog,
		IcebergS3Path:   "s3://test-bucket",
		RestCatalogURL:  "https://catalog.example.com",
		JarPath:         "olake-iceberg-java-writer.jar",
		WriteProperties: map[string]string{"write.parquet.compression-codec": "snappy"},
	}
	require.NoError(t, config.Validate())

	raw, err := getServerConfigJSON(config, defaultServerPort, false, "", "")
	require.NoError(t, err)

	var serverConfig map[string]any
	require.NoError(t, json.Unmarshal(raw, &serverConfig))
	assert.Equal(t, "snappy", serverConfig["olake.write-property.write.parquet.compression-codec"])
}

func TestConfigValidate(t *testing.T) {
	const (
		s3Path    = "s3://warehouse/olake"
		writerJar = "/opt/olake/olake-iceberg-java-writer.jar"
		restURL   = "https://catalog.example.com"
		mavenJar  = "destination/iceberg/olake-iceberg-java-writer/target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar"
	)
	testCases := []struct {
		name   string
		config Config
		// jars are the writer jars present below the root the writer runs from.
		jars []string
		// dir is the writer's working directory below that root.
		dir string
		// want is the completed config; a JarPath Validate found is relative to the root.
		want    Config
		wantErr string
	}{
		{
			name:    "a config without an s3 path fails",
			config:  Config{},
			wantErr: "s3_path is required",
		},
		{
			name: "defaults a Glue catalog, its name and the writer's host",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
			},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   GlueCatalog,
				CatalogName:   "olake_iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "S3 Tables is a REST catalog that signs requests for s3tables",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    "s3tables",
				RestCatalogURL: restURL,
			},
			want: Config{
				IcebergS3Path:   s3Path,
				JarPath:         writerJar,
				CatalogType:     RestCatalog,
				CatalogName:     "olake_iceberg",
				RestCatalogURL:  restURL,
				RestSigningV4:   true,
				RestSigningName: "s3tables",
				ServerHost:      "localhost",
			},
		},
		{
			name: "Unity is a REST catalog that declares no identifier fields",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    "unity",
				RestCatalogURL: restURL,
			},
			want: Config{
				IcebergS3Path:      s3Path,
				JarPath:            writerJar,
				CatalogType:        RestCatalog,
				CatalogName:        "olake_iceberg",
				RestCatalogURL:     restURL,
				NoIdentifierFields: true,
				ServerHost:         "localhost",
			},
		},
		{
			name: "a custom endpoint uses path-style access",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				S3Endpoint:    "http://minio:9000",
			},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				S3Endpoint:    "http://minio:9000",
				S3PathStyle:   true,
				CatalogType:   GlueCatalog,
				CatalogName:   "olake_iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "a JDBC catalog without its URL fails",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   JDBCCatalog,
			},
			wantErr: "jdbc_url is required",
		},
		{
			name: "a JDBC catalog with its URL passes",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   JDBCCatalog,
				JDBCUrl:       "jdbc:postgresql://catalog:5432/iceberg",
			},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   JDBCCatalog,
				CatalogName:   "olake_iceberg",
				JDBCUrl:       "jdbc:postgresql://catalog:5432/iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "a REST catalog without its URL fails",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   "nessie",
			},
			wantErr: "rest_catalog_url is required",
		},
		{
			name: "a Hive catalog without its URI fails",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   HiveCatalog,
			},
			wantErr: "hive_uri is required",
		},
		{
			name: "a Hive catalog with its URI passes",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   HiveCatalog,
				HiveURI:       "thrift://hive:9083",
			},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   HiveCatalog,
				CatalogName:   "olake_iceberg",
				HiveURI:       "thrift://hive:9083",
				ServerHost:    "localhost",
			},
		},
		{
			name: "an unknown catalog type fails",
			config: Config{
				IcebergS3Path: s3Path,
				JarPath:       writerJar,
				CatalogType:   "dynamodb",
			},
			wantErr: "unsupported catalog_type: dynamodb",
		},
		{
			name: "a personal access token authenticates with OAuth2",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				RestCatalogURL: restURL,
				RestAuthType:   "Personal Access Token (PAT)",
			},
			want: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				CatalogName:    "olake_iceberg",
				RestCatalogURL: restURL,
				RestAuthType:   "oauth2",
				ServerHost:     "localhost",
			},
		},
		{
			name: "keeps authentication off",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				RestCatalogURL: restURL,
				RestAuthType:   "None",
			},
			want: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				CatalogName:    "olake_iceberg",
				RestCatalogURL: restURL,
				RestAuthType:   "none",
				ServerHost:     "localhost",
			},
		},
		{
			name: "signs requests with SigV4",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				RestCatalogURL: restURL,
				RestAuthType:   "SigV4",
			},
			want: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				CatalogName:    "olake_iceberg",
				RestCatalogURL: restURL,
				RestAuthType:   "sigv4",
				ServerHost:     "localhost",
			},
		},
		{
			name: "GCP authenticates with Google",
			config: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				RestCatalogURL: restURL,
				RestAuthType:   "GCP",
			},
			want: Config{
				IcebergS3Path:  s3Path,
				JarPath:        writerJar,
				CatalogType:    RestCatalog,
				CatalogName:    "olake_iceberg",
				RestCatalogURL: restURL,
				RestAuthType:   "google",
				ServerHost:     "localhost",
			},
		},
		{
			name: "finds the writer jar in the working directory",
			config: Config{
				IcebergS3Path: s3Path,
			},
			jars: []string{"olake-iceberg-java-writer.jar"},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       "olake-iceberg-java-writer.jar",
				CatalogType:   GlueCatalog,
				CatalogName:   "olake_iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "finds the writer jar at the root from a driver's directory",
			config: Config{
				IcebergS3Path: s3Path,
			},
			jars: []string{"olake-iceberg-java-writer.jar"},
			dir:  "drivers/postgres",
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       "olake-iceberg-java-writer.jar",
				CatalogType:   GlueCatalog,
				CatalogName:   "olake_iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "falls back to the jar Maven builds",
			config: Config{
				IcebergS3Path: s3Path,
			},
			jars: []string{mavenJar},
			want: Config{
				IcebergS3Path: s3Path,
				JarPath:       mavenJar,
				CatalogType:   GlueCatalog,
				CatalogName:   "olake_iceberg",
				ServerHost:    "localhost",
			},
		},
		{
			name: "a writer without its jar fails",
			config: Config{
				IcebergS3Path: s3Path,
			},
			wantErr: "the Iceberg JAR file is not in any of the expected locations",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, jar := range tc.jars {
				jar = filepath.Join(root, jar)
				require.NoError(t, os.MkdirAll(filepath.Dir(jar), 0o700))
				require.NoError(t, os.WriteFile(jar, []byte("jar"), 0o600))
			}
			workDir := filepath.Join(root, tc.dir)
			require.NoError(t, os.MkdirAll(workDir, 0o700))
			t.Chdir(workDir)

			config := tc.config
			err := config.Validate()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			want := tc.want
			if !filepath.IsAbs(want.JarPath) {
				want.JarPath = filepath.Join(root, want.JarPath)
			}
			require.Equal(t, want, config)
		})
	}
}
