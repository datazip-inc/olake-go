package testutils

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestParquetFileRows(t *testing.T) {
	type row struct {
		ID    string  `parquet:"_olake_id"`
		Value int64   `parquet:"int_value"`
		Small *int32  `parquet:"small,optional"`
		Text  *string `parquet:"text,optional"`
	}
	small, text := int32(7), "new"
	var buffer bytes.Buffer
	writer := parquet.NewGenericWriter[row](&buffer)
	if _, err := writer.Write([]row{{ID: "a", Value: 5000000000}, {ID: "b", Value: 2, Small: &small, Text: &text}}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	rows, err := parquetFileRows(buffer.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %v, want 2 rows", rows)
	}
	if rows[0]["_olake_id"] != "a" || rows[0]["int_value"] != int64(5000000000) {
		t.Fatalf("first row = %#v", rows[0])
	}
	if _, ok := rows[0]["small"]; ok {
		t.Fatalf("a null must be absent from the row, got %#v", rows[0])
	}
	if rows[1]["small"] != int32(7) || rows[1]["text"] != "new" {
		t.Fatalf("second row = %#v", rows[1])
	}
}
