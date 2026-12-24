package main

import (
	"github.com/datazip-inc/olake"
	driver "github.com/datazip-inc/olake/drivers/oracle/internal"
)

func main() {
	driver := &driver.Oracle{
		CDCSupport: false,
	}
	olake.RegisterDriver(driver)
}
