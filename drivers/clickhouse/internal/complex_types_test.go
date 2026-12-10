package driver

import (
	"context"
	"encoding/json"
	"testing"
)

func TestClickHouseComplexTypes(t *testing.T) {
	ctx := context.Background()

	c := &ClickHouse{
		config: &Config{
			Host:       "127.0.0.1",
			Port:       19000,
			Database:   "testdb",
			Username:   "olake",
			Password:   "olake_test",
			MaxThreads: 3,
			RetryCount: 3,
		},
	}

	if err := c.Setup(ctx); err != nil {
		t.Fatalf("Connection failed: %v", err)
	}

	defer c.Close()

	rows, err := c.client.QueryContext(
		ctx,
		"SELECT * FROM testdb.complex_types WHERE id = 1",
	)

	if err != nil {
		t.Fatal(err)
	}

	defer rows.Close()

	columns, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}

	if !rows.Next() {
		t.Fatalf("No test record found: %v", rows.Err())
	}

	values := make([]any, len(columns))
	pointers := make([]any, len(columns))

	for i := range values {
		pointers[i] = &values[i]
	}

	if err := rows.Scan(pointers...); err != nil {
		t.Fatal(err)
	}

	for i, column := range columns {
		t.Logf(
			"Column: %s | ClickHouse: %s | Go: %T | Value: %+v",
			column.Name(),
			column.DatabaseTypeName(),
			values[i],
			values[i],
		)

		jsonValue, err := json.Marshal(values[i])

		if err != nil {
			t.Logf(
				"JSON conversion failed for %s: %v",
				column.Name(),
				err,
			)
			continue
		}

		t.Logf(
			"JSON: %s = %s",
			column.Name(),
			string(jsonValue),
		)
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	t.Log("Complex datatype inspection completed")
}
