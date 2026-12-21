package iceberg

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/utils"
)

// TestColumnNamesOf: raw comes from Raw, and resolve is the stream's naming rule as the settings carry it.
func TestColumnNamesOf(t *testing.T) {
	names := columnNamesOf(destination.TableSettings{ResolveColumn: utils.Reformat})
	assert.False(t, names.raw)
	assert.Equal(t, "newcol", names.resolve("NewCol"))

	names = columnNamesOf(destination.TableSettings{Raw: true, ResolveColumn: func(source string) string { return source }})
	assert.True(t, names.raw)
	assert.Equal(t, "NewCol", names.resolve("NewCol"))
}
