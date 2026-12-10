package main

import (
	"github.com/datazip-inc/olake"
	driver "github.com/datazip-inc/olake/drivers/clickhouse/internal"
)

func main() {
	clickhouse := &driver.ClickHouse{}
	defer clickhouse.Close()
	olake.RegisterDriver(clickhouse)
}
