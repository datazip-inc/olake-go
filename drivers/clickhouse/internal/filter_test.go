package driver

import (
	"reflect"
	"testing"

	"github.com/datazip-inc/olake/types"
)

func TestClickHouseFilter(t *testing.T) {
	stream := types.NewStream("users", "testdb", nil)

	stream.UpsertField("id", types.Int64, false, false)
	stream.UpsertField("age", types.Int32, false, false)
	stream.UpsertField("name", types.String, true, false)
	stream.UpsertField("active", types.Bool, false, false)

	tests := []struct {
		name      string
		filter    string
		wantSQL   string
		wantArgs  []any
		wantError bool
	}{
		{
			name: "empty filter",
		},
		{
			name:     "numeric filter",
			filter:   "age > 25",
			wantSQL:  "`age` > ?",
			wantArgs: []any{int64(25)},
		},
		{
			name:     "string filter",
			filter:   `name = "Alice"`,
			wantSQL:  "`name` = ?",
			wantArgs: []any{"Alice"},
		},
		{
			name:     "AND filter",
			filter:   `age > 25 AND name != "Bob"`,
			wantSQL:  "`age` > ? AND `name` != ?",
			wantArgs: []any{int64(25), "Bob"},
		},
		{
			name:     "OR filter",
			filter:   "id = 1 OR id = 3",
			wantSQL:  "`id` = ? OR `id` = ?",
			wantArgs: []any{int64(1), int64(3)},
		},
		{
			name:    "NULL filter",
			filter:  "name = NULL",
			wantSQL: "`name` IS NULL",
		},
		{
			name:    "NOT NULL filter",
			filter:  "name != NULL",
			wantSQL: "`name` IS NOT NULL",
		},
		{
			name:     "boolean filter",
			filter:   "active = true",
			wantSQL:  "`active` = ?",
			wantArgs: []any{true},
		},
		{
			name:     "special characters",
			filter:   `name = "O'Brien"`,
			wantSQL:  "`name` = ?",
			wantArgs: []any{"O'Brien"},
		},
		{
			name:      "unknown column",
			filter:    "unknown = 1",
			wantError: true,
		},
		{
			name:      "invalid operator",
			filter:    "age == 25",
			wantError: true,
		},
		{
			name:      "invalid NULL comparison",
			filter:    "age > NULL",
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			configuredStream := &types.ConfiguredStream{
				Stream: stream,
				StreamMetadata: types.StreamMetadata{
					Filter: tt.filter,
				},
			}

			query, args, err := buildClickHouseFilter(
				configuredStream,
			)

			if tt.wantError {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}

			if err != nil {
				t.Fatal(err)
			}

			if query != tt.wantSQL {
				t.Errorf(
					"expected SQL %q, got %q",
					tt.wantSQL, query,
				)
			}

			if !reflect.DeepEqual(args, tt.wantArgs) {
				t.Errorf(
					"expected args %v, got %v",
					tt.wantArgs, args,
				)
			}

			t.Logf("SQL: %s, Args: %v", query, args)
		})
	}
}
func TestClickHouseStructuredFilter(t *testing.T) {
	stream := types.NewStream("users", "testdb", nil)

	stream.UpsertField("age", types.Int32, false, false)
	stream.UpsertField("name", types.String, true, false)

	normalization := true

	configuredStream := &types.ConfiguredStream{
		Stream: stream,
		StreamMetadata: types.StreamMetadata{
			Normalization: &normalization,
			FilterConfig: &types.FilterConfig{
				LogicalOperator: "AND",
				Conditions: []types.FilterCondition{
					{
						Column:   "age",
						Operator: ">",
						Value:    float64(25),
					},
					{
						Column:   "name",
						Operator: "!=",
						Value:    "Bob",
					},
				},
			},
		},
	}

	query, args, err := buildClickHouseFilter(
		configuredStream,
	)

	if err != nil {
		t.Fatal(err)
	}

	expectedSQL := "`age` > ? AND `name` != ?"
	expectedArgs := []any{float64(25), "Bob"}

	if query != expectedSQL {
		t.Fatalf("unexpected SQL: %s", query)
	}

	if !reflect.DeepEqual(args, expectedArgs) {
		t.Fatalf("unexpected arguments: %v", args)
	}

	t.Logf("SQL: %s", query)
	t.Logf("Arguments: %v", args)
	t.Log("Structured filter successful")
}
