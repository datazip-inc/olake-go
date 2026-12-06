package integration

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// PartitionValue is a column value of a seeded row: Source is the value written to the source (a SQL literal, as a
// string, for the SQL drivers; the document or message field value for the others) and Expected the value as the
// destination returns it. A nil Expected leaves the column unchecked, as the base row does.
type PartitionValue struct {
	Source   any
	Expected any
}

// PartitionRow is a seeded row: the columns it sets, over a copy of the base row (row 1, the first table's row).
type PartitionRow map[string]PartitionValue

// PartitionCase is one partition table of a suite: the table key, the partition regex it is synced with on each
// destination and, optionally, the rows the table holds next to the base rows. A regex may list several fields,
// such as "/{col_int,bucket[4]}/{col_ts,day}". Iceberg rejects a second time transform (year, month, day or hour) on a column
// that already has one.
//
// With Rows, every column of the regex must be set by at least one row, so the table has a row in another partition
// for each of its fields. The table then holds, each under a RowKey value of its own range:
//   - the seeded rows (full load): Rows in order from SeedID, then a twin of the first, so two rows share every partition;
//   - their copies (insert): one per row of Rows from CopyID, with the same values, so each lands in its row's partition.
//
// The update moves every row of Rows to the partition of the next one (the last to the first's), and the delete
// removes the first row and the twin. The driver runs these as the operations SeedAddOp, SeedInsertOp, SeedUpdateOp
// and SeedDeleteOp, which follow the standard add, insert, update and delete, and sets RowKey on the first table to
// the unique column the ids are written to.
type PartitionCase struct {
	Key string
	// IcebergRegex is the regex of the Iceberg runs, "/{column,transform}". Every Iceberg verify checks the table's
	// partition spec against it and the partition of every row against Iceberg's own transform of the row's value.
	IcebergRegex string
	// IcebergPartitions is how many partitions the table's Iceberg data files are spread over after each sync of a
	// scenario: the key is which sync it is, from 1 (the full load, then the insert, the update and the delete; see
	// TableSettings.IcebergPartitions), and the value the count after it. A sync with no entry is not checked.
	// Every Iceberg verify logs the count it found.
	IcebergPartitions map[int]int
	// ParquetRegex is the regex of the Parquet runs, in the Parquet writer's own format,
	// "/{column,default,granularity}" (see TestConfig.IcebergPartitionRegex). The writer has no bucket or truncate, so
	// a case partitions Parquet on the columns it can, and an empty ParquetRegex leaves the Parquet table
	// unpartitioned. Every Parquet verify checks the data files lie in the folders it gives.
	ParquetRegex string
	// ParquetFolders is how many partition folders the table's Parquet data files are spread over after each sync
	// of a scenario, keyed as IcebergPartitions is. The Parquet verify passes a table whose rows all land in one
	// folder, so this is what shows the regex split them. Every Parquet verify logs the count it found.
	ParquetFolders map[int]int
	Rows           []PartitionRow

	idKey    func(id int64) any // see PartitionIDKey
	seedOnly bool               // see PartitionSeedOnly
	noDelete bool               // see PartitionNoDelete
	// keyColumn is the column that tells rows apart (the table's RowKey): every row has a value of its own there, so a
	// regex partitioning on it needs no row that sets it
	keyColumn string
}

// key is the value of the RowKey column for the row with the given id: the id itself unless PartitionIDKey says
// otherwise.
func (c PartitionCase) key(id int64) any {
	if c.idKey == nil {
		return id
	}
	return c.idKey(id)
}

// The ids of the seeded rows and of their copies, and the operations a driver runs for them.
const (
	SeedID int64 = 100
	CopyID int64 = 200

	SeedAddOp    = "add_seed"
	SeedInsertOp = "insert_seed"
	SeedUpdateOp = "update_seed"
	SeedDeleteOp = "delete_seed"
)

// SeedRows are the case's Rows with a twin of the first at the end.
func (c PartitionCase) SeedRows() []PartitionRow {
	return append(slices.Clone(c.Rows), c.Rows[0])
}

// Columns are the columns the Iceberg regex partitions on, in order.
func (c PartitionCase) Columns() []string {
	var columns []string
	for _, field := range strings.Split(strings.Trim(c.IcebergRegex, "/"), "/") {
		column, _, _ := strings.Cut(strings.Trim(field, "{}"), ",")
		columns = append(columns, column)
	}
	return columns
}

// seededData is the expected rows for the full load and the insert: base for every row no key names (the add case's
// rows and the insert case's row), and base with the row's columns for each seeded row and each copy.
func (c PartitionCase) seededData(base map[string]any) ExpectedRows {
	expected := Row(base)
	for i, row := range c.SeedRows() {
		overrides := map[string]any{}
		for column, value := range row {
			if value.Expected != nil {
				overrides[column] = value.Expected
			}
		}
		expected[c.key(SeedID+int64(i))] = testutils.Override(base, overrides)
		if i < len(c.Rows) && !c.seedOnly {
			expected[c.key(CopyID+int64(i))] = expected[c.key(SeedID+int64(i))]
		}
	}
	return expected
}

// movedData is the expected rows after the update: updated for every row no key names, the partition columns of the
// next row for each moved row, and its own for each copy. These entries name only the partition columns: a row is
// checked on the columns its expected row names, and the update changes the type of columns that are not partitioned on.
func (c PartitionCase) movedData(updated, base map[string]any) ExpectedRows {
	expected := Row(updated)
	partitionColumns := func(row PartitionRow) map[string]any {
		values := map[string]any{}
		for _, column := range c.Columns() {
			expected := base[column]
			if value, ok := row[column]; ok {
				expected = value.Expected
			}
			// a column with no expected value (the base row leaves it out, or the case gives nil) is not checked
			if expected != nil {
				values[column] = expected
			}
		}
		return values
	}
	for i, row := range c.Rows {
		if c.seedOnly {
			// the source cannot change a row it wrote: it keeps the partition columns it was seeded with, and has no copy
			expected[c.key(SeedID+int64(i))] = partitionColumns(row)
			continue
		}
		expected[c.key(SeedID+int64(i))] = partitionColumns(c.Rows[(i+1)%len(c.Rows)])
		expected[c.key(CopyID+int64(i))] = partitionColumns(row)
	}
	return expected
}

// PartitionOption changes how PartitionTables treats every case.
type PartitionOption func(*PartitionCase)

// PartitionIDKey sets how a row's id (SeedID or CopyID plus its index) shows in the table's RowKey column, for a
// source whose key column is not an integer. Kafka, for one, keys a row by its message key, a string: the column then
// holds the string key(id) returns, and the expected rows are keyed by it.
func PartitionIDKey(key func(id int64) any) PartitionOption {
	return func(c *PartitionCase) { c.idKey = key }
}

// PartitionSeedOnly is for a source that can only add rows (Kafka: a message cannot be updated or deleted): the
// seeded rows are written once, in the full load, and keep their partition columns through every later step. The
// table runs SeedAddOp and none of the other seed operations, and has no copies.
func PartitionSeedOnly() PartitionOption {
	return func(c *PartitionCase) { c.seedOnly = true }
}

// PartitionNoDelete is for a source that cannot delete a row (an object store, for the incremental flows): the table
// does not run SeedDeleteOp.
func PartitionNoDelete() PartitionOption {
	return func(c *PartitionCase) { c.noDelete = true }
}

// PartitionKeyColumn names the column the rows are told apart by, which is also the column the expected rows are keyed
// by. A case may then partition on it without a row that sets it: each seeded row already has a value of its own there.
func PartitionKeyColumn(column string) PartitionOption {
	return func(c *PartitionCase) { c.keyColumn = column }
}

// PartitionTables builds one table per case. Every table is a clone of the first table (same schema, same rows, same
// default operations) and inherits its expected rows and schemas, so only its partition regex differs; a case with
// Rows also seeds them (see PartitionCase). A table's Settings replace the partition regex, filter and excluded column
// together, so base carries the filter and excluded column of the first table; its partition regexes are ignored.
func PartitionTables(base TableSettings, cases []PartitionCase, options ...PartitionOption) map[string]*TableSpec {
	tables := make(map[string]*TableSpec, len(cases))
	for _, partitionCase := range cases {
		for _, option := range options {
			option(&partitionCase)
		}
		if _, exists := tables[partitionCase.Key]; exists {
			panic(fmt.Sprintf("integration.PartitionTables: two cases share the key %q", partitionCase.Key))
		}
		settings := base
		settings.IcebergPartitionRegex = partitionCase.IcebergRegex
		settings.IcebergPartitions = partitionCase.IcebergPartitions
		settings.ParquetPartitionRegex = partitionCase.ParquetRegex
		settings.ParquetPartitionFolders = partitionCase.ParquetFolders
		spec := &TableSpec{Settings: &settings}
		if len(partitionCase.Rows) > 0 {
			set := map[string]bool{}
			for _, row := range partitionCase.Rows {
				for column := range row {
					set[column] = true
				}
			}
			for _, column := range partitionCase.Columns() {
				if !set[column] && column != partitionCase.keyColumn {
					panic(fmt.Sprintf("integration.PartitionTables: case %q partitions on %s, which no row sets", partitionCase.Key, column))
				}
			}
			spec.partition = &partitionCase
			spec.Operations = map[string][]string{"add": {SeedAddOp}}
			if !partitionCase.seedOnly {
				spec.Operations["insert"] = []string{"insert", SeedInsertOp}
				spec.Operations["update"] = []string{"update", SeedUpdateOp}
				if !partitionCase.noDelete {
					spec.Operations["delete"] = []string{"delete", SeedDeleteOp}
				}
			}
		}
		tables[partitionCase.Key] = spec
	}
	return tables
}

// TestPartitionTablesSync runs the common sync (full load, CDC and incremental over the legacy and arrow Iceberg
// writers and Parquet) with the first table plus the given tables, each with its own partition regex. Every
// Iceberg verify checks the table's partition spec against its regex (the fields, their order and their
// transforms) and the partition every row landed in against Iceberg's own transform of that row's value. Every
// Parquet verify checks the table's data files lie in the folders its Parquet regex gives (see
// testutils.VerifyParquetPartitions). Use
// PartitionTables for one table per partition case, or pass tables the caller built itself, for example tables
// with their own seed operations and expected rows. The first table stays; every other table the handler had is
// replaced by tables. The handler must come from the driver's sync config, so the first table's expected rows
// are set.
func (th *TestHandler) TestPartitionTablesSync(t *testing.T, tables map[string]*TableSpec) {
	t.Helper()
	require.NotEmpty(t, tables, "TestPartitionTablesSync needs at least one table")
	// this suite drives the first table and the partition tables only
	for key := range th.Tables {
		if key != th.Driver {
			delete(th.Tables, key)
		}
	}
	maps.Copy(th.Tables, tables)
	first := th.Tables[th.Driver]
	for _, spec := range tables {
		if spec.partition == nil {
			continue
		}
		base, updated := first.ExpectedData[DefaultRowKey], first.ExpectedUpdatedData[DefaultRowKey]
		require.NotNil(t, base, "the first table needs one expected row (Row(...)) for the seeded rows to build on")
		require.NotEmpty(t, first.RowKey, "the first table needs a RowKey, the unique column the seeded rows' ids are written to")
		cdcUpdated := testutils.Ternary(first.ExpectedCDCUpdatedData != nil, first.ExpectedCDCUpdatedData[DefaultRowKey], updated).(map[string]any)
		spec.ExpectedData = spec.partition.seededData(base)
		spec.ExpectedUpdatedData = spec.partition.movedData(updated, base)
		spec.ExpectedCDCUpdatedData = spec.partition.movedData(cdcUpdated, base)
	}
	th.TestCommonSync(t)

	if testutils.KeepTestData() {
		return
	}
	for _, spec := range th.tables() {
		th.TestConfig.ExecuteQuery(context.WithoutCancel(t.Context()), t, th.TestConfig, spec.Key, "drop")
	}
}

var partitionBucketOrTruncate = regexp.MustCompile(`^(bucket|truncate)\[(\d+)\]$`)

// partitionTransformSQL is the Iceberg reference implementation of a transform as a Spark SQL expression over
// the column, so the expected partition value does not come from OLake's own code.
func partitionTransformSQL(t *testing.T, field partitionField) string {
	t.Helper()
	column := "`" + field.Column + "`"
	system := testutils.IcebergCatalog + ".system."
	if match := partitionBucketOrTruncate.FindStringSubmatch(field.Transform); match != nil {
		return fmt.Sprintf("%s%s(%s, %s)", system, match[1], match[2], column)
	}
	switch field.Transform {
	case "identity":
		return column
	case "year":
		return system + "years(" + column + ")"
	case "month":
		return system + "months(" + column + ")"
	case "day":
		return system + "days(" + column + ")"
	case "hour":
		return system + "hours(" + column + ")"
	}
	require.Truef(t, false, "unknown partition transform %q of column %s", field.Transform, field.Column)
	return ""
}

// partitionStructNames reads the field names of Spark's "struct<name:type,...>" text, which lists them in spec
// order. A comma inside <> or () belongs to a nested type such as decimal(10,2).
func partitionStructNames(structType string) []string {
	body := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(structType), "struct<"), ">")
	var names []string
	depth, start := 0, 0
	for i := 0; i <= len(body); i++ {
		if i < len(body) {
			switch body[i] {
			case '<', '(':
				depth++
				continue
			case '>', ')':
				depth--
				continue
			case ',':
				if depth > 0 {
					continue
				}
			default:
				continue
			}
		}
		if name, _, ok := strings.Cut(body[start:i], ":"); ok {
			names = append(names, strings.TrimSpace(name))
		}
		start = i + 1
	}
	return names
}

// verifyIcebergPartitionValues checks the partition every row was written to, not only the spec: for each field of
// the spec, the partition of the data file a row sits in must equal the transform of the row's own column as Iceberg
// computes it (the catalog's system.bucket, truncate, years, months, days and hours functions). A bucket, truncate or
// time value OLake computes differently from Iceberg fails here, for example a day or hour before 1970.
//
// A row is tied to its file by input_file_name() and the file name, and the file's partition is read from the
// table's data_files. The _partition metadata column is not used: Spark fails to read it on a table that has
// identifier fields, which OLake sets ("Cannot add fieldId N as an identifier field: field does not exist").
func verifyIcebergPartitionValues(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, fields []partitionField) {
	t.Helper()
	dataFiles := fullTableName + ".data_files"
	df, err := spark.Sql(ctx, "SELECT typeof(partition) AS partition_type FROM "+dataFiles+" LIMIT 1")
	require.NoErrorf(t, err, "failed to read the partition type of %s", fullTableName)
	rows, err := df.Collect(ctx)
	require.NoErrorf(t, err, "failed to collect the partition type of %s", fullTableName)
	if len(rows) == 0 {
		t.Logf("Table %s holds no data files, so there are no partition values to verify", fullTableName)
		return
	}
	structType, ok := rows[0].Value("partition_type").(string)
	require.Truef(t, ok, "typeof(partition) of %s is not a string: %T", dataFiles, rows[0].Value("partition_type"))
	names := partitionStructNames(structType)
	require.Len(t, names, len(fields), "the partition of %s is %s, which does not match the %d spec fields", fullTableName, structType, len(fields))

	// every field is checked before the test fails, so one run names every transform that disagrees
	var failures []string
	for i, field := range fields {
		expected := partitionTransformSQL(t, field)
		actual := "f.partition.`" + names[i] + "`"
		query := fmt.Sprintf("SELECT r.source_value AS source_value, %[1]s AS actual, r.expected AS expected "+
			"FROM (SELECT element_at(split(input_file_name(), '/'), -1) AS file_name, `%[2]s` AS source_value, %[3]s AS expected FROM %[4]s) r "+
			"JOIN (SELECT element_at(split(file_path, '/'), -1) AS file_name, partition FROM %[5]s) f ON r.file_name = f.file_name "+
			"WHERE NOT (%[1]s <=> r.expected) LIMIT 5",
			actual, field.Column, expected, fullTableName, dataFiles)
		df, err := spark.Sql(ctx, query)
		require.NoErrorf(t, err, "failed to run the partition value check: %s", query)
		mismatches, err := df.Collect(ctx)
		require.NoErrorf(t, err, "failed to collect the partition value check: %s", query)
		for _, row := range mismatches {
			failures = append(failures, fmt.Sprintf("%s of %s: source=%v partition=%v iceberg=%v",
				field.Transform, field.Column, row.Value("source_value"), row.Value("actual"), row.Value("expected")))
		}
	}
	require.Empty(t, failures, "%s: rows landed in a partition that differs from Iceberg's transform of their value:\n%s",
		fullTableName, strings.Join(failures, "\n"))
	t.Logf("Verified partition values of %s against Iceberg's transforms for %d fields", fullTableName, len(fields))
}
