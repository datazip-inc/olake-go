package clickhouse

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

func TestClickHouseAdvancedSync(t *testing.T) {
	ctx := context.Background()
	cfg := clickhouseTestConfig(t)
	tableName := cfg.GetTableName()

	cfg.ExecuteQuery(ctx, t, cfg, "drop")
	cfg.ExecuteQuery(ctx, t, cfg, "create")

	t.Cleanup(func() {
		cfg.ExecuteQuery(ctx, t, cfg, "drop")
	})

	source := cfg.SourceBaseConfig

	db := ch.OpenDB(&ch.Options{
		Addr: []string{
			net.JoinHostPort(
				source.Host("host"),
				fmt.Sprint(source.Int("port")),
			),
		},
		Auth: ch.Auth{
			Database: source.String("database"),
			Username: source.String("username"),
			Password: source.String("password"),
		},
		DialTimeout: 10 * time.Second,
	})
	defer db.Close()

	require.NoError(t, db.PingContext(ctx))

	table := "`" + tableName + "`"

	exec := func(query string) {
		t.Helper()
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err)
	}

	exec(fmt.Sprintf(`
		INSERT INTO %s VALUES
		(1, 'Alice', 25, 100.50,
		 '2026-01-01 10:00:00', 10),
		(2, 'Bob', 30, 200.75,
		 '2026-01-02 10:00:00', 20),
		(3, 'Charlie', 28, 300.25,
		 '2026-01-03 10:00:00', 30)
	`, table))

	catalog, err := cfg.RenderCatalog("")
	require.NoError(t, err)

	require.NoError(t, cfg.IsolateDestinationDB())

	require.NoError(t, testutils.UpdateSelectedStreams(
		cfg,
		cfg.Namespace,
		cfg.PartitionRegex,
		cfg.FilterConfig,
		[]string{tableName},
		[]string{cfg.ColumnToExclude},
	))

	require.NoError(t, catalog.Edit(
		func(doc map[string]interface{}) error {
			entry := testutils.SelectedStreamEntry(
				doc, cfg.Namespace, tableName,
			)
			if entry == nil {
				return fmt.Errorf("selected stream not found")
			}

			entry["sync_mode"] = "incremental"
			entry["cursor_field"] = "updated_at"
			return nil
		},
	))

	testutils.DropIcebergTable(
		t, tableName, cfg.DestinationDB,
	)

	defer testutils.DropIcebergTable(
		t, tableName, cfg.DestinationDB,
	)

	fullTable := fmt.Sprintf(
		"%s.%s.%s",
		testutils.IcebergCatalog,
		cfg.DestinationDB,
		tableName,
	)

	sync := func(useState bool) {
		t.Helper()
		require.NoError(t, testutils.RunSync(
			ctx,
			t,
			cfg,
			"iceberg_s3_destination.json",
			useState,
		))
	}

	verify := func(expected []string) {
		t.Helper()

		spark, err := testutils.SparkSession(ctx, t)
		require.NoError(t, err)

		_, err = spark.Sql(
			ctx, "REFRESH TABLE "+fullTable,
		)
		require.NoError(t, err)

		query := fmt.Sprintf(`
			SELECT concat_ws('|',
				CAST(id AS STRING),
				name,
				CAST(age AS STRING),
				CAST(amount AS STRING),
				date_format(
					updated_at,
					'yyyy-MM-dd HH:mm:ss'
				)
			) AS record
			FROM %s
			ORDER BY id, updated_at
		`, fullTable)

		df, err := spark.Sql(ctx, query)
		require.NoError(t, err)

		rows, err := df.Collect(ctx)
		require.NoError(t, err)

		actual := make([]string, 0, len(rows))

		for _, row := range rows {
			actual = append(
				actual,
				fmt.Sprint(row.Value("record")),
			)
		}

		if !reflect.DeepEqual(expected, actual) {
			t.Fatalf(
				"Unexpected Iceberg records:\nExpected: %v\nActual: %v",
				expected, actual,
			)
		}

		t.Logf("Verified %d exact records", len(actual))
	}

	expected := []string{
		"1|Alice|25|100.50|2026-01-01 10:00:00",
		"2|Bob|30|200.75|2026-01-02 10:00:00",
		"3|Charlie|28|300.25|2026-01-03 10:00:00",
	}

	t.Log("Phase 1: Initial load")
	sync(false)
	verify(expected)

	t.Log("Phase 2: Incremental insert")

	exec(fmt.Sprintf(`
		INSERT INTO %s VALUES
		(4, 'David', 35, 400.50,
		 '2026-01-04 10:00:00', 40)
	`, table))

	expected = append(expected,
		"4|David|35|400.50|2026-01-04 10:00:00",
	)

	sync(true)
	verify(expected)

	t.Log("Phase 3: Repeat sync without changes")
	sync(true)
	verify(expected)

	t.Log("Phase 4: Incremental update")

	exec(fmt.Sprintf(`
	ALTER TABLE %s
	UPDATE age = 31,
	updated_at = '2026-01-05 10:00:00'
	WHERE id = 2
	SETTINGS mutations_sync = 1
`, table))

	expected = []string{
		"1|Alice|25|100.50|2026-01-01 10:00:00",
		"2|Bob|30|200.75|2026-01-02 10:00:00",
		"2|Bob|31|200.75|2026-01-05 10:00:00",
		"3|Charlie|28|300.25|2026-01-03 10:00:00",
		"4|David|35|400.50|2026-01-04 10:00:00",
	}

	sync(true)
	verify(expected)

	t.Log("Phase 5: Repeat sync after update")
	sync(true)
	verify(expected)

	t.Log("Advanced ClickHouse sync passed")
}
