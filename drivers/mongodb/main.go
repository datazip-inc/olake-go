package main

import (
	"context"

	"github.com/datazip-inc/olake"
	driver "github.com/datazip-inc/olake/drivers/mongodb/internal"
)

func main() {
	driver := &driver.Mongo{
		CDCSupport: false,
	}
	olake.RegisterDriver(driver)
}
