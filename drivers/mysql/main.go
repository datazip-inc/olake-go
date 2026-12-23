package main

import (
	"github.com/datazip-inc/olake"
	driver "github.com/datazip-inc/olake/drivers/mysql/internal"
)

func main() {
	driver := &driver.MySQL{
		CDCSupport: false,
	}
	olake.RegisterDriver(driver)
}
