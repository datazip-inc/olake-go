package driver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/jmoiron/sqlx"
)

var errMidIteration = errors.New("simulated mid-iteration failure")

// fakeConn serves the column-details query: one valid row, then a failure.
// It records every query so the test can check the primary key query never runs.
type fakeConn struct {
	mu      *sync.Mutex
	queries *[]string
}

func (c fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c fakeConn) Close() error                        { return nil }
func (c fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

func (c fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	*c.queries = append(*c.queries, query)
	c.mu.Unlock()
	return &failingRows{}, nil
}

type failingRows struct{ sent bool }

func (r *failingRows) Columns() []string {
	return []string{"COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_PRECISION", "DATA_SCALE"}
}
func (r *failingRows) Close() error { return nil }
func (r *failingRows) Next(dest []driver.Value) error {
	if r.sent {
		return errMidIteration
	}
	r.sent = true
	dest[0], dest[1], dest[2], dest[3], dest[4] = "ID", "VARCHAR2", "N", nil, nil
	return nil
}

type fakeDriver struct {
	mu      sync.Mutex
	queries []string
}

func (d *fakeDriver) Open(string) (driver.Conn, error) {
	return fakeConn{mu: &d.mu, queries: &d.queries}, nil
}

func TestProduceSchemaReturnsRowsErr(t *testing.T) {
	fd := &fakeDriver{}
	sql.Register("oracle_rows_err_test", fd)
	db, err := sqlx.Open("oracle_rows_err_test", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	o := &Oracle{client: db}
	stream, err := o.ProduceSchema(context.Background(), types.StreamID{Namespace: "S", Name: "T"})
	if err == nil {
		t.Fatalf("expected error, got stream %v", stream)
	}
	if !errors.Is(err, errMidIteration) || !strings.Contains(err.Error(), "error iterating columns") {
		t.Fatalf("unexpected error: %v", err)
	}
	if stream != nil {
		t.Fatalf("expected nil stream on error")
	}
	if n := len(fd.queries); n != 1 {
		t.Fatalf("expected only the column query to run, got %d queries", n)
	}
}
