package spec

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadUISchema(t *testing.T) {
	t.Run("every registered schema loads as valid JSON", func(t *testing.T) {
		expectedSchemas := []string{
			"mongodb",
			"postgres",
			"mysql",
			"oracle",
			"mssql",
			"s3",
			"parquet",
			"iceberg",
			"db2",
			"kafka",
		}

		require.Len(t, uiSchemaMap, len(expectedSchemas))

		for _, name := range expectedSchemas {
			t.Run(name, func(t *testing.T) {
				schema, err := LoadUISchema(name)
				require.NoError(t, err)
				require.NotEmpty(t, schema)
				require.True(t, json.Valid([]byte(schema)), "schema %q is not valid JSON", name)
			})
		}
	})

	t.Run("unknown schema returns an error", func(t *testing.T) {
		for _, name := range []string{"", "unknown", "Postgres", "MYSQL"} {
			t.Run(name, func(t *testing.T) {
				schema, err := LoadUISchema(name)
				require.Error(t, err)
				require.Empty(t, schema)
			})
		}
	})
}
