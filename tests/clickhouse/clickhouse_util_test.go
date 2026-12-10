package clickhouse

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/datazip-inc/olake/tests/testutils"
)

func ExecuteQuery(
	ctx context.Context,
	t *testing.T,
	cfg *testutils.TestConfig,
	operation string,
) {
	t.Helper()

	config := cfg.SourceBaseConfig

	db := ch.OpenDB(&ch.Options{
		Addr: []string{
			net.JoinHostPort(
				config.Host("host"),
				fmt.Sprint(config.Int("port")),
			),
		},
		Auth: ch.Auth{
			Database: config.String("database"),
			Username: config.String("username"),
			Password: config.String("password"),
		},
		DialTimeout: 10 * time.Second,
	})

	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("failed to connect to ClickHouse: %v", err)
	}

	tableName := cfg.GetTableName()

	validName := regexp.MustCompile(
		`^test_table_olake_[a-z0-9_]+$`,
	)

	if !validName.MatchString(tableName) {
		t.Fatalf("invalid test table name: %s", tableName)
	}

	table := "`" + tableName + "`"

	exec := func(query string) {
		t.Helper()

		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatalf(
				"operation %s failed: %v",
				operation,
				err,
			)
		}
	}

	switch operation {
	case "drop-all":
		if config.String("database") != "olake_integration" {
			t.Fatal("cleanup is restricted to olake_integration")
		}

		rows, err := db.QueryContext(ctx, `
		SELECT name
		FROM system.tables
		WHERE database = 'olake_integration'
	`)

		if err != nil {
			t.Fatal(err)
		}

		var tables []string

		for rows.Next() {
			var name string

			if err := rows.Scan(&name); err != nil {
				rows.Close()
				t.Fatal(err)
			}

			if !validName.MatchString(name) {
				rows.Close()
				t.Fatalf("unexpected table: %s", name)
			}

			tables = append(tables, name)
		}

		err = rows.Err()
		rows.Close()

		if err != nil {
			t.Fatal(err)
		}

		for _, name := range tables {
			exec("DROP TABLE IF EXISTS `olake_integration`.`" + name + "`")
		}

	case "create":
		exec(fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS %s (
				id Int64,
				name String,
				age Int32,
				amount Decimal(10, 2),
				updated_at DateTime64(6, 'UTC'),
				excludedcolumn Int32
			)
			ENGINE = MergeTree
			ORDER BY id
		`, table))

	case "drop":
		exec("DROP TABLE IF EXISTS " + table)

	case "clean":
		exec("TRUNCATE TABLE " + table)

	case "add":
		exec(fmt.Sprintf(`
		INSERT INTO %s VALUES
		(1, 'Alice', 25, 100.50,
		'2026-01-01 10:00:00', 10)
	`, table))

	case "insert":
		exec(fmt.Sprintf(`
		INSERT INTO %s VALUES
		(1, 'Alice', 25, 100.50,
		'2026-01-01 10:00:01', 10)
	`, table))

	case "update":
		exec(fmt.Sprintf(`
		ALTER TABLE %s
		UPDATE age = 31,
		updated_at = '2026-01-05 10:00:00'
		WHERE id = 1
		SETTINGS mutations_sync = 1
	`, table))

	case "evolve-schema":
		exec(fmt.Sprintf(`
			ALTER TABLE %s
			ADD COLUMN IF NOT EXISTS includedcolumn Int32
		`, table))

	case "delete":
		exec(fmt.Sprintf(`
			ALTER TABLE %s DELETE
			WHERE id = 1
			SETTINGS mutations_sync = 1
		`, table))

	default:
		t.Fatalf("unsupported operation: %s", operation)
	}
}
