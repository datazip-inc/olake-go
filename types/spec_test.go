package types

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecretFieldsUsePasswordFormat(t *testing.T) {
	sourceSpecs, err := filepath.Glob("../drivers/*/resources/spec.json")
	require.NoError(t, err)
	destinationSpecs, err := filepath.Glob("../destination/*/resources/spec.json")
	require.NoError(t, err)
	specPaths := append(sourceSpecs, destinationSpecs...)
	require.NotEmpty(t, specPaths)

	for _, specPath := range specPaths {
		t.Run(specPath, func(t *testing.T) {
			raw, err := os.ReadFile(specPath)
			require.NoError(t, err)

			var spec map[string]any
			require.NoError(t, json.Unmarshal(raw, &spec))
			assertSecretFieldsUsePasswordFormat(t, spec, specPath)
		})
	}
}

func assertSecretFieldsUsePasswordFormat(t *testing.T, value any, path string) {
	t.Helper()

	switch value := value.(type) {
	case map[string]any:
		if properties, ok := value["properties"].(map[string]any); ok {
			for name, rawField := range properties {
				field, ok := rawField.(map[string]any)
				if !ok || !isSecretSpecField(name) {
					continue
				}
				assert.Equal(t, "password", field["format"], "%s: %s", path, name)
			}
		}
		for name, nested := range value {
			assertSecretFieldsUsePasswordFormat(t, nested, path+"."+name)
		}
	case []any:
		for i, nested := range value {
			assertSecretFieldsUsePasswordFormat(t, nested, fmt.Sprintf("%s[%d]", path, i))
		}
	}
}

func isSecretSpecField(name string) bool {
	if strings.HasSuffix(name, "_path") {
		return false
	}

	for _, marker := range []string{
		"password",
		"passphrase",
		"secret",
		"token",
		"credential",
		"private_key",
		"client_key",
		"sasl_jaas_config",
	} {
		if strings.Contains(strings.ToLower(name), marker) {
			return true
		}
	}
	return false
}
