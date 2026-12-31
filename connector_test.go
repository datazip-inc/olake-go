package olake

import (
	"context"
	"errors"
	"testing"

	"github.com/datazip-inc/olake/drivers/abstract"
)

// closingDriver counts the closes RegisterDriver makes; every other method of the
// interface is inherited from the embedded (nil) interface.
type closingDriver struct {
	abstract.DriverInterface
	closeErr   error
	closeCalls int
}

func (d *closingDriver) Close(context.Context) error {
	d.closeCalls++
	return d.closeErr
}

// A successful run exits through os.Exit, which skips the deferred closes in a
// driver's main, so the driver has to be closed here.
func TestCloseDriverReleasesTheDriver(t *testing.T) {
	driver := &closingDriver{}

	closeDriver(driver)

	if driver.closeCalls != 1 {
		t.Fatalf("Close called %d times, want 1", driver.closeCalls)
	}
}

// A close that fails must not change the exit status of a successful run: the
// error is logged by closeDriver and dropped.
func TestCloseDriverSwallowsACloseError(t *testing.T) {
	driver := &closingDriver{closeErr: errors.New("close failed")}

	closeDriver(driver)

	if driver.closeCalls != 1 {
		t.Fatalf("Close called %d times, want 1", driver.closeCalls)
	}
}
