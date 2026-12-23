package olake

import (
	"context"
	"os"

	_ "github.com/datazip-inc/olake/destination/iceberg" // registering iceberg destination
	_ "github.com/datazip-inc/olake/destination/parquet" // registering parquet destination
	"github.com/datazip-inc/olake/drivers/abstract"
	protocol "github.com/datazip-inc/olake/protocol"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/safego"
)

func RegisterDriver(driver abstract.DriverInterface) {
	defer safego.Recovery(true)

	// Execute the root command
	err := protocol.CreateRootCommand(true, driver).Execute()
	if err != nil {
		protocol.ReportFailure(err)
		closeDriver(driver)
		logger.Fatal(err)
	}

	closeDriver(driver)
	os.Exit(0)
}

// closeDriver releases the driver before the process exits. A close that fails
// must not turn a run that otherwise succeeded into a failed exit code, so the
// error is logged and dropped.
func closeDriver(driver abstract.DriverInterface) {
	if err := driver.Close(context.Background()); err != nil {
		logger.Errorf("failed to close driver: %s", err)
	}
}
