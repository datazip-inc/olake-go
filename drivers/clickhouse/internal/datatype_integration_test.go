package driver

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/datazip-inc/olake/utils/typeutils"
)

func TestClickHouseDatatypeIntegration(t *testing.T) {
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
		"SELECT * FROM testdb.datatype_test WHERE id = 1",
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

	record := make(map[string]any)

	for i, column := range columns {
		columnType := column.DatabaseTypeName()

		t.Logf(
			"Raw: %s | ClickHouse: %s | Go: %T | Value: %v",
			column.Name(),
			columnType,
			values[i],
			values[i],
		)

		converted, err := c.dataTypeConverter(
			values[i],
			columnType,
		)

		if err != nil {
			t.Fatalf(
				"Conversion failed for %s: %v",
				column.Name(),
				err,
			)
		}

		record[column.Name()] = converted

		t.Logf(
			"Converted: %s = %v (%T)",
			column.Name(),
			converted,
			converted,
		)
	}

	if record["active"] != true {
		t.Fatal("Boolean conversion failed")
	}

	largeNumber, ok := record["large_number"].(typeutils.Decimal)
	if !ok || largeNumber.String() != "18446744073709551615" {
		t.Fatal("UInt64 precision was lost")
	}

	amount, ok := record["amount"].(typeutils.Decimal)
	if !ok || amount.String() != "12345.67" {
		t.Fatal("Decimal conversion failed")
	}

	expectedLargeDecimal :=
		"1234567890123456789012345678901234567890.123456789"

	if record["large_decimal"] != expectedLargeDecimal &&
		record["large_decimal"] != expectedLargeDecimal+"0" {
		t.Fatalf(
			"Large decimal conversion failed: %v",
			record["large_decimal"],
		)
	}

	if record["description"] != nil {
		t.Fatal("NULL conversion failed")
	}

	if record["status"] != "Active" {
		t.Fatal("LowCardinality conversion failed")
	}

	expectedTime := time.Date(
		2026, time.December, 9,
		10, 30, 0, 123456000,
		time.UTC,
	)

	actualTime, ok := record["created_at"].(time.Time)

	if !ok || !actualTime.Equal(expectedTime) {
		t.Fatal("Timestamp precision was lost")
	}

	if fmt.Sprint(record["id"]) != "1" {
		t.Fatal("ID conversion failed")
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	t.Log("Live datatype conversion successful")
}
