package types

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestToIceberg(t *testing.T) {
	testCases := []struct {
		dataType DataType
		expected string
	}{
		{Bool, "boolean"},
		{Int32, "int"},
		{Int64, "long"},
		{Float32, "float"},
		{Float64, "double"},
		{String, "string"},
		{Timestamp, "timestamptz"},
		{TimestampMilli, "timestamptz"},
		{TimestampMicro, "timestamptz"},
		{TimestampNano, "timestamptz"},
		{Date, "date"},
		{DateTime, "timestamp"},
		{Object, "string"},
		{Array, "string"},
		{Null, "string"},
		{Unknown, "string"},
		{Binary, "binary"},
		{FixedBinaryOf(16), "fixed[16]"},
		{DecimalOf(9, 2), "decimal(9, 2)"},
		{DataType("undeclared_type"), "string"},
	}

	for _, tc := range testCases {
		t.Run(string(tc.dataType), func(t *testing.T) {
			require.Equal(t, tc.expected, tc.dataType.ToIceberg())
		})
	}
}

func TestDeclaredTypesHaveExplicitIcebergMapping(t *testing.T) {
	for _, dataType := range declaredDataTypes(t) {
		if destinationTypes[dataType].icebergType == "" {
			t.Errorf("data type %s has no explicit iceberg mapping; add it to destinationTypes", dataType)
		}
	}
}

// declaredDataTypes returns every constant declared with explicit type DataType
// in this package's source files.
func declaredDataTypes(t *testing.T) []DataType {
	t.Helper()

	// ignoreDeclaredTypes are data types that we don't need tests on. They are defined for fallback cases,
	// or, like BigDecimal, only as a decimal column's ValueType: no column or value has that type.
	ignoreDeclaredTypes := map[DataType]struct{}{
		Null:       {},
		Unknown:    {},
		BigDecimal: {},
	}

	var dataTypes []DataType
	for _, file := range parsePackageFiles(t) {
		for _, decl := range file.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.CONST {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec := spec.(*ast.ValueSpec)
				ident, ok := valueSpec.Type.(*ast.Ident)
				if !ok || ident.Name != "DataType" {
					continue
				}
				for _, value := range valueSpec.Values {
					lit, ok := value.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					unquoted, err := strconv.Unquote(lit.Value)
					require.NoError(t, err)
					dataType := DataType(unquoted)
					if _, ok := ignoreDeclaredTypes[dataType]; !ok {
						dataTypes = append(dataTypes, dataType)
					}
				}
			}
		}
	}
	return dataTypes
}

func parsePackageFiles(t *testing.T) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	fset := token.NewFileSet()
	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		files = append(files, file)
	}
	return files
}
