package olake

import (
	"io"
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
		logger.Fatal(err)
	}

	// os.Exit skips deferred calls, so a driver's deferred Close in main never runs; close here.
	// after a failure the driver's work may still be running elsewhere (MO pods), and
	// the next run cleans up (Kafka removes old group members in PreCDC).
	if closer, ok := driver.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			logger.Warnf("failed to close driver: %s", err)
		}
	}

	os.Exit(0)
}
