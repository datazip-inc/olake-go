package clickhouse

import (
	"github.com/datazip-inc/olake/tests/testutils"
)

var ExpectedClickHouseData = map[string]interface{}{
	"id":     int64(1),
	"name":   "Alice",
	"age":    int32(25),
	"amount": testutils.Decimal("100.50"),
}

var ExpectedUpdatedClickHouseData = map[string]interface{}{
	"id":     int64(1),
	"name":   "Alice",
	"age":    int32(31),
	"amount": testutils.Decimal("100.50"),
}

var ClickHouseToDestinationSchema = map[string]string{
	"id":         "bigint",
	"name":       "string",
	"age":        "integer",
	"amount":     "decimal(10,2)",
	"updated_at": "timestamp",
}
var ClickHouseTypeMapping = map[string]string{
	"bigint":        "bigint",
	"integer":       "int",
	"string":        "string",
	"decimal(10,2)": "decimal(10,2)",
	"timestamp":     "timestamp",
}
