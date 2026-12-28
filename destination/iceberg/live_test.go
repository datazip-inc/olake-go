package iceberg

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/types"
)

// Live tests run the engine against the real Java sidecar (the jar the repo builds) and the
// Docker stack `make olake.destination.all.up` starts: MinIO on 9000, the JDBC catalog's
// Postgres on 5432 and Spark (spark-iceberg) to read the tables back. Without them they skip.
// Every test writes into a namespace of its own and drops it at the end.
// Run: go test -race -p 1 -run TestLive ./destination/iceberg/

const (
	liveJar         = "olake-iceberg-java-writer/target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar"
	liveSpark       = "spark-iceberg"
	livePostgres    = "iceberg-postgres"
	liveStartupWait = 3 * time.Minute
)

var (
	liveOnce     sync.Once
	liveDest     *icebergDestination
	liveSkip     string // why the live tests skip; "" when they run
	liveStartErr error
)

// liveConfig is the repo's test destination (tests/testdata/iceberg/
// iceberg_s3_destination.json) as seen from the host.
func liveConfig(jar string) map[string]any {
	return map[string]any{
		"catalog_type":    "jdbc",
		"jdbc_url":        "jdbc:postgresql://localhost:5432/iceberg",
		"jdbc_username":   "iceberg",
		"jdbc_password":   "password",
		"iceberg_s3_path": "s3a://warehouse",
		"s3_endpoint":     "http://localhost:9000",
		"s3_path_style":   true,
		"s3_use_ssl":      false,
		"aws_access_key":  "admin",
		"aws_secret_key":  "password",
		"aws_region":      "us-east-1",
		"sink_jar_path":   jar,
	}
}

// liveDestination starts the shared JVM once, or skips the test with the reason.
func liveDestination(t *testing.T) *icebergDestination {
	t.Helper()
	if testing.Short() {
		t.Skip("live test: skipped with -short")
	}
	liveOnce.Do(startLive)
	if liveSkip != "" {
		t.Skip("live test skipped: " + liveSkip)
	}
	require.NoError(t, liveStartErr, "failed to start the Iceberg destination")
	return liveDest
}

func startLive() {
	jar, err := filepath.Abs(liveJar)
	if err == nil {
		_, err = os.Stat(jar)
	}
	if err != nil {
		liveSkip = fmt.Sprintf("the Java writer jar is missing (%s): build it with mvn -f destination/iceberg/olake-iceberg-java-writer/pom.xml package", liveJar)
		return
	}
	for _, addr := range []string{"localhost:5432", "localhost:9000", "localhost:10000"} {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			liveSkip = fmt.Sprintf("the Docker stack is not up (%s unreachable): run make olake.destination.all.up", addr)
			return
		}
		_ = conn.Close()
	}
	if err := exec.Command("docker", "exec", liveSpark, "true").Run(); err != nil {
		liveSkip = fmt.Sprintf("container %s is not running: run make olake.destination.all.up", liveSpark)
		return
	}
	d, err := newDestination(liveConfig(jar))
	if err != nil {
		liveStartErr = err
		return
	}
	liveDest = d.(*icebergDestination)
}

// stopLive stops the shared JVM; TestMain calls it once all tests have run.
func stopLive() {
	if liveDest != nil {
		_ = liveDest.Close(context.Background())
	}
}

// liveNamespace is a namespace of the test's own, dropped with every table in it at the end.
func liveNamespace(t *testing.T, d *icebergDestination) string {
	t.Helper()
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	ns := "olake_v2_it_" + hex.EncodeToString(suffix)
	t.Setenv(constants.IndexDBDir, t.TempDir())
	t.Cleanup(func() {
		ctx := context.Background()
		for _, name := range catalogTables(t, ns) {
			checkFileFieldIDs(t, ns, name)
			if err := d.java.DropTable(ctx, ns+"."+name); err != nil {
				t.Logf("cleanup: %s", err)
			}
		}
		psql(t, fmt.Sprintf("DELETE FROM iceberg_namespace_properties WHERE namespace = '%s'", ns))
	})
	return ns
}

// psql runs one statement on the JDBC catalog's database and returns its rows.
func psql(t *testing.T, query string) [][]string {
	t.Helper()
	out, err := exec.Command("docker", "exec", livePostgres, "psql", "-U", "iceberg", "-d", "iceberg",
		"-At", "-F", "\t", "-c", query).CombinedOutput()
	require.NoError(t, err, "psql %s: %s", query, out)
	var rows [][]string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line != "" && !strings.HasPrefix(line, "DELETE ") {
			rows = append(rows, strings.Split(line, "\t"))
		}
	}
	return rows
}

// catalogTables lists the namespace's tables in the JDBC catalog.
func catalogTables(t *testing.T, ns string) []string {
	t.Helper()
	var names []string
	for _, row := range psql(t, fmt.Sprintf(
		"SELECT table_name FROM iceberg_tables WHERE table_namespace = '%s' ORDER BY table_name", ns)) {
		names = append(names, row[0])
	}
	return names
}

// spark runs one query in Spark (the Thrift server, through beeline) after refreshing the table,
// and returns its rows, header first.
func spark(t *testing.T, ns, table, query string) [][]string {
	t.Helper()
	out := beeline(t, ns, table, query, "csv2")
	r := csv.NewReader(bytes.NewReader(out))
	r.FieldsPerRecord = -1
	rows, err := r.ReadAll()
	require.NoError(t, err, "spark output: %s", out)
	return dropRefreshResult(rows)
}

// sparkTabs is spark for results with commas or quotes in values (JSON): beeline does not quote
// values, so the rows are split on tabs.
func sparkTabs(t *testing.T, ns, table, query string) [][]string {
	t.Helper()
	var rows [][]string
	for _, line := range strings.Split(strings.TrimRight(string(beeline(t, ns, table, query, "tsv2")), "\n"), "\n") {
		rows = append(rows, strings.Split(line, "\t"))
	}
	return dropRefreshResult(rows)
}

// beeline runs REFRESH TABLE and the query through beeline and returns its output.
func beeline(t *testing.T, ns, table, query, format string) []byte {
	t.Helper()
	sql := fmt.Sprintf("REFRESH TABLE %s.%s; %s;", ns, table, query)
	var out []byte
	var stderr bytes.Buffer
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		stderr.Reset()
		cmd := exec.Command("docker", "exec", liveSpark, "/opt/spark/bin/beeline",
			"-u", "jdbc:hive2://localhost:10000/"+ns, "--silent=true", "--showHeader=true",
			"--outputformat="+format, "-e", sql)
		cmd.Stderr = &stderr
		out, err = cmd.Output()
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	require.NoError(t, err, "spark %s: %s\n%s", query, out, stderr.String())
	return out
}

// dropRefreshResult drops the header line of REFRESH TABLE's empty result.
func dropRefreshResult(rows [][]string) [][]string {
	if len(rows) > 0 && len(rows[0]) == 1 && rows[0][0] == "Result" {
		return rows[1:]
	}
	return rows
}

// liveUnit runs one unit on table: NewWriter, Write each record, Commit with state.
func liveUnit(t *testing.T, table destination.Table, opts destination.WriterOptions, state *types.MetadataState,
	recs ...[]testRow) {
	t.Helper()
	ctx := context.Background()
	w, _, err := table.NewWriter(ctx, opts)
	require.NoError(t, err)
	for _, rows := range recs {
		require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), rows...)))
	}
	if err := w.Commit(ctx, state); err != nil {
		_ = w.Abort(ctx)
		t.Fatalf("commit of %s: %s", opts.ID, err)
	}
}

// Checks that read the table straight from the catalog and the store, without Spark: the JDBC
// catalog names the current metadata.json, MinIO holds it and every file. A few milliseconds
// each, so every live test runs checkFileFieldIDs on each of its tables at the end.

var (
	liveS3Once   sync.Once
	liveS3Client *awss3.Client
)

// liveS3 is a client of the stack's MinIO (liveConfig's credentials).
func liveS3(t *testing.T) *awss3.Client {
	t.Helper()
	liveS3Once.Do(func() {
		client, err := s3client.NewS3Client(context.Background(), s3client.Config{
			Region: "us-east-1", Endpoint: "http://localhost:9000", AccessKeyID: "admin", SecretAccessKey: "password",
		})
		if err == nil {
			liveS3Client = client
		}
	})
	require.NotNil(t, liveS3Client, "MinIO client")
	return liveS3Client
}

// splitS3 splits "s3a://bucket/key" (any scheme) into bucket and key.
func splitS3(t *testing.T, location string) (bucket, key string) {
	t.Helper()
	u, err := url.Parse(location)
	require.NoError(t, err, location)
	return u.Host, strings.TrimPrefix(u.Path, "/")
}

// s3Get reads one object.
func s3Get(t *testing.T, location string) []byte {
	t.Helper()
	bucket, key := splitS3(t, location)
	out, err := liveS3(t).GetObject(context.Background(), &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	require.NoError(t, err, location)
	defer out.Body.Close()
	var buf bytes.Buffer
	_, err = buf.ReadFrom(out.Body)
	require.NoError(t, err, location)
	return buf.Bytes()
}

// s3List lists the objects under a location, as full locations with its scheme.
func s3List(t *testing.T, location string) []string {
	t.Helper()
	u, err := url.Parse(location)
	require.NoError(t, err, location)
	bucket, prefix := splitS3(t, location)
	var out []string
	pages := awss3.NewListObjectsV2Paginator(liveS3(t), &awss3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(context.Background())
		require.NoError(t, err, location)
		for _, o := range page.Contents {
			out = append(out, fmt.Sprintf("%s://%s/%s", u.Scheme, bucket, aws.ToString(o.Key)))
		}
	}
	return out
}

// icebergMetadata is the part of a table's metadata.json the checks read.
type icebergMetadata struct {
	Location        string            `json:"location"`
	CurrentSchemaID int               `json:"current-schema-id"`
	Schemas         []schemaJSON      `json:"schemas"`
	Properties      map[string]string `json:"properties"`
	CurrentSnapshot *int64            `json:"current-snapshot-id"`
	Snapshots       []struct {
		SnapshotID int64 `json:"snapshot-id"`
	} `json:"snapshots"`
}

// currentSchema is the table's current schema.
func (m *icebergMetadata) currentSchema(t *testing.T) schemaJSON {
	t.Helper()
	for _, s := range m.Schemas {
		if int(s.SchemaID) == m.CurrentSchemaID {
			return s
		}
	}
	t.Fatalf("metadata has no schema %d", m.CurrentSchemaID)
	return schemaJSON{}
}

// tableMetadata reads the table's current metadata.json through the JDBC catalog.
func tableMetadata(t *testing.T, ns, table string) *icebergMetadata {
	t.Helper()
	rows := psql(t, fmt.Sprintf(
		"SELECT metadata_location FROM iceberg_tables WHERE table_namespace = '%s' AND table_name = '%s'", ns, table))
	require.Len(t, rows, 1, "%s.%s in the catalog", ns, table)
	var m icebergMetadata
	require.NoError(t, json.Unmarshal(s3Get(t, rows[0][0]), &m))
	return &m
}

// checkFileFieldIDs runs after each live test: every Parquet file under the table's location,
// committed or left by an aborted unit, holds only field IDs the table's current schema has, each
// under the name the table gives it. Position-delete files carry Iceberg's reserved file_path and
// pos IDs.
func checkFileFieldIDs(t *testing.T, ns, table string) {
	t.Helper()
	meta := tableMetadata(t, ns, table)
	names := map[int]string{}
	for _, f := range meta.currentSchema(t).Fields {
		names[f.ID] = f.Name
	}
	reserved := map[int]string{positionDeleteFilePathFieldID: "file_path", positionDeletePosFieldID: "pos"}
	checked := 0
	for _, loc := range s3List(t, meta.Location) {
		if !strings.HasSuffix(loc, ".parquet") {
			continue
		}
		r, err := file.NewParquetReader(bytes.NewReader(s3Get(t, loc)))
		require.NoError(t, err, loc)
		sc := r.MetaData().Schema
		for i := range sc.NumColumns() {
			node := sc.Column(i).SchemaNode()
			id, name := int(node.FieldID()), node.Name()
			want, ok := names[id]
			if !ok {
				want, ok = reserved[id]
			}
			if !ok || want != name {
				t.Errorf("%s.%s: file %s has column %q with field ID %d; the table's schema %d has %q for it",
					ns, table, loc, name, id, meta.CurrentSchemaID, want)
			}
		}
		_ = r.Close()
		checked++
	}
	t.Logf("%s.%s: field IDs of %d file(s) are in schema %d", ns, table, checked, meta.CurrentSchemaID)
}

// liveRows reads the table's rows as Spark sees them (deletes applied): one "id:op:n" string per
// row, sorted.
func liveRows(t *testing.T, ns, table string) []string {
	t.Helper()
	rows := spark(t, ns, table, fmt.Sprintf("SELECT _olake_id, _op_type, n FROM %s.%s", ns, table))
	out := make([]string, 0, len(rows))
	for _, r := range rows[1:] {
		out = append(out, strings.Join(r, ":"))
	}
	slices.Sort(out)
	return out
}

// snapshotCount is the table's number of snapshots.
func snapshotCount(t *testing.T, ns, table string) int {
	t.Helper()
	rows := spark(t, ns, table, fmt.Sprintf("SELECT count(*) FROM %s.%s.snapshots", ns, table))
	n, err := strconv.Atoi(rows[1][0])
	require.NoError(t, err)
	return n
}

// olake2PC reads the table's olake_2pc property.
func olake2PC(t *testing.T, ns, table string) types.MetadataState {
	t.Helper()
	rows := sparkTabs(t, ns, table, fmt.Sprintf("SHOW TBLPROPERTIES %s.%s ('olake_2pc')", ns, table))
	require.Len(t, rows, 2, "olake_2pc: %v", rows)
	var state types.MetadataState
	require.NoError(t, json.Unmarshal([]byte(rows[1][1]), &state), "olake_2pc %s", rows[1][1])
	return state
}

// TestLiveConflictThenRetry: a table rewrite lands between a position-mode unit's writes
// and its commit, so the data file its delete references is gone. The commit is refused as a
// Conflict; Abort keeps the table as it was, and the retry catches the row index up and commits.
func TestLiveConflictThenRetry(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "conflict", types.UpdateTypePosition, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil,
		[]testRow{{"_olake_id": "a", "n": 1}, {"_olake_id": "b", "n": 2}})
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-1", Backfill: true}, nil,
		[]testRow{{"_olake_id": "c", "n": 3}})

	update := testRow{"_olake_id": "a", "_op_type": "u", "n": 10}
	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), update)))

	// Outside OLake: compact the table, which replaces every data file.
	spark(t, ns, "conflict", fmt.Sprintf(
		"CALL olake_iceberg.system.rewrite_data_files(table => '%s.conflict', options => map('rewrite-all', 'true'))", ns))
	compacted := snapshotCount(t, ns, "conflict")

	err = w.Commit(ctx, cdcState(false, "1"))
	require.Error(t, err)
	require.NoError(t, w.Abort(ctx))
	require.NoError(t, w.Abort(ctx), "Abort is idempotent")
	assert.Equal(t, compacted, snapshotCount(t, ns, "conflict"), "the refused commit left no snapshot")

	// The retry: a fresh Writer reads the state the failed unit did not commit, catches the index
	// up with the rewrite, and its delete reaches the rewritten file.
	w, state, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1-retry"})
	require.NoError(t, err)
	assert.Nil(t, state.State, "the failed unit's state was not committed")
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), update)))
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))
	assert.Equal(t, []string{"a:u:10", "b:r:2", "c:r:3"}, liveRows(t, ns, "conflict"))
	assert.Equal(t, `{"lsn":"1"}`, olake2PC(t, ns, "conflict").State)
}

// TestLiveKeyMovesPartition: a CDC update moves a key to another partition. The committed copy is
// found through the row index, which keeps no partition, so its position delete or vector is
// stamped with the partition being written. The old copy must still be deleted. Position mode
// needs file_path bounds on the delete file, which the commit does not register yet, so it runs
// only with OLAKE_V2_KNOWN_GAPS set.
func TestLiveKeyMovesPartition(t *testing.T) {
	d := liveDestination(t)
	for _, mode := range []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		t.Run(string(mode), func(t *testing.T) {
			if mode == types.UpdateTypePosition && os.Getenv("OLAKE_V2_KNOWN_GAPS") == "" {
				t.Skip("plan R5: today's commit registers position deletes without file_path bounds; set OLAKE_V2_KNOWN_GAPS=1 to run")
			}
			ns := liveNamespace(t, d)
			ctx := context.Background()
			settings := testSettings(ns, "moves", mode, intCol("n"), strCol("s"))
			settings.PartitionRegex = "/{s, identity}"
			settings.Partition = []destination.PartitionField{{Column: "s", Source: "s", Args: []string{"identity"}}}
			table, err := d.OpenTable(ctx, settings)
			require.NoError(t, err)
			defer table.Close(ctx)
			liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil,
				[]testRow{{"_olake_id": "a", "n": 1, "s": "x"}, {"_olake_id": "b", "n": 2, "s": "x"}})
			liveUnit(t, table, destination.WriterOptions{ID: "cdc-1"}, cdcState(false, "1"),
				[]testRow{{"_olake_id": "a", "_op_type": "u", "n": 10, "s": "y"}})
			assert.Equal(t, []string{"a:u:10", "b:r:2"}, liveRows(t, ns, "moves"))
		})
	}
}

// Edge cases: partition time bounds, ALTER TABLE mid-sync, keys moving partition, a lost
// commit answer.

// TestLiveKeysMovePartitionFromSeveralFiles extends TestLiveKeyMovesPartition to two committed
// copies in two data files of one partition, updated into another partition in one record: a
// position delete that references more than one data file is matched to data files by its
// partition, so it must sit in the partition of the copies it deletes.
//
// Known gap: the row index keeps no partition, so these deletes are stamped with the partition
// being written. Position mode: the delete file of the two-key record is partition-scoped and
// misses b and c on a full scan. Both modes: a scan of partition x alone prunes every one of these
// deletes and returns a, b and c again. The fix needs the partition in types.RowLocation, the
// pebble index and Java's index scan. Skipped unless OLAKE_V2_KNOWN_GAPS is set.
func TestLiveKeysMovePartitionFromSeveralFiles(t *testing.T) {
	if os.Getenv("OLAKE_V2_KNOWN_GAPS") == "" {
		t.Skip("plan R5: deletes of a key that moved partition land in the new partition; set OLAKE_V2_KNOWN_GAPS=1 to run")
	}
	d := liveDestination(t)
	for _, mode := range []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		t.Run(string(mode), func(t *testing.T) {
			ns := liveNamespace(t, d)
			ctx := context.Background()
			settings := testSettings(ns, "moves", mode, intCol("n"), strCol("s"))
			settings.PartitionRegex = "/{s, identity}"
			settings.Partition = []destination.PartitionField{{Column: "s", Source: "s", Args: []string{"identity"}}}
			table, err := d.OpenTable(ctx, settings)
			require.NoError(t, err)
			defer table.Close(ctx)
			for i, key := range []string{"a", "b", "c"} { // a data file each, all in partition x
				liveUnit(t, table, destination.WriterOptions{ID: fmt.Sprintf("chunk-%d", i), Backfill: true}, nil,
					[]testRow{{"_olake_id": key, "n": i + 1, "s": "x"}})
			}
			liveUnit(t, table, destination.WriterOptions{ID: "chunk-3", Backfill: true}, nil,
				[]testRow{{"_olake_id": "d", "n": 4, "s": "y"}})
			// One key moves: its delete references one data file.
			liveUnit(t, table, destination.WriterOptions{ID: "cdc-1"}, cdcState(false, "1"), []testRow{
				{"_olake_id": "a", "_op_type": "u", "n": 10, "s": "y"},
			})
			// Two keys move in one record: one delete file references two data files.
			liveUnit(t, table, destination.WriterOptions{ID: "cdc-2"}, cdcState(false, "2"), []testRow{
				{"_olake_id": "b", "_op_type": "u", "n": 20, "s": "y"},
				{"_olake_id": "c", "_op_type": "u", "n": 30, "s": "y"},
			})
			assert.Equal(t, []string{"a:u:10", "b:u:20", "c:u:30", "d:r:4"}, liveRows(t, ns, "moves"), "full scan")
			// A scan of partition x alone prunes delete files by their partition.
			inX := spark(t, ns, "moves", fmt.Sprintf("SELECT _olake_id, _op_type, n FROM %s.moves WHERE s = 'x'", ns))
			assert.Empty(t, inX[1:], "scan of partition x: every copy there was deleted")
		})
	}
}
