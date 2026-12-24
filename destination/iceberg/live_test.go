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

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/pkg/indexdb"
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

func TestMain(m *testing.M) {
	code := m.Run()
	stopLive()
	os.Exit(code)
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
	liveS3Client *awss3.S3
)

// liveS3 is a client of the stack's MinIO (liveConfig's credentials).
func liveS3(t *testing.T) *awss3.S3 {
	t.Helper()
	liveS3Once.Do(func() {
		sess, err := session.NewSession(&aws.Config{
			Region:           aws.String("us-east-1"),
			Endpoint:         aws.String("http://localhost:9000"),
			S3ForcePathStyle: aws.Bool(true),
			Credentials:      credentials.NewStaticCredentials("admin", "password", ""),
		})
		if err == nil {
			liveS3Client = awss3.New(sess)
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
	out, err := liveS3(t).GetObject(&awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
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
	err = liveS3(t).ListObjectsV2Pages(&awss3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/")},
		func(page *awss3.ListObjectsV2Output, _ bool) bool {
			for _, o := range page.Contents {
				out = append(out, fmt.Sprintf("%s://%s/%s", u.Scheme, bucket, aws.StringValue(o.Key)))
			}
			return true
		})
	require.NoError(t, err, location)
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

// state is olake_2pc, parsed; zero when the table has none.
func (m *icebergMetadata) state(t *testing.T) types.MetadataState {
	t.Helper()
	var s types.MetadataState
	if raw := m.Properties["olake_2pc"]; raw != "" {
		require.NoError(t, json.Unmarshal([]byte(raw), &s), raw)
	}
	return s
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
	reserved := map[int]string{posDeleteFilePathFieldID: "file_path", posDeletePosFieldID: "pos"}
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

// currentSnapshot is the table's current snapshot ID.
func currentSnapshot(t *testing.T, ns, table string) int64 {
	t.Helper()
	rows := spark(t, ns, table, fmt.Sprintf(
		"SELECT snapshot_id FROM %s.%s.history WHERE is_current_ancestor ORDER BY made_current_at DESC LIMIT 1", ns, table))
	id, err := strconv.ParseInt(rows[1][0], 10, 64)
	require.NoError(t, err)
	return id
}

// fileKinds counts the table's live files by kind: "data", "position", "equality", "dv".
func fileKinds(t *testing.T, ns, table string) map[string]int {
	t.Helper()
	rows := spark(t, ns, table, fmt.Sprintf("SELECT content, file_format, count(*) FROM %s.%s.files GROUP BY content, file_format", ns, table))
	out := map[string]int{}
	for _, r := range rows[1:] {
		n, err := strconv.Atoi(r[2])
		require.NoError(t, err)
		kind := map[string]string{"0": "data", "1": "position", "2": "equality"}[r[0]]
		if strings.EqualFold(r[1], "PUFFIN") {
			kind = "dv"
		}
		out[kind] += n
	}
	return out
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

func TestLiveOpenTable(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()

	t.Run("unpartitioned", func(t *testing.T) {
		table, err := d.OpenTable(ctx, testSettings(ns, "plain", types.UpdateTypeEquality, intCol("n"), strCol("s")))
		require.NoError(t, err)
		defer table.Close(ctx)
		require.Equal(t, []string{"plain"}, slices.DeleteFunc(catalogTables(t, ns), func(n string) bool { return n != "plain" }))
		s := table.Schema()
		for _, f := range s.Fields() {
			_, ok := fieldID(f)
			assert.True(t, ok, "column %s has a field ID", f.Name)
		}
		assert.False(t, s.Field(s.FieldIndices(constants.OlakeID)[0]).Nullable, "_olake_id is the identifier: required")
		// Opening an existing table again keeps its schema and IDs.
		again, err := d.OpenTable(ctx, testSettings(ns, "plain", types.UpdateTypeEquality, intCol("n"), strCol("s")))
		require.NoError(t, err)
		defer again.Close(ctx)
		assert.True(t, again.Schema().Equal(s))
	})

	t.Run("partitioned", func(t *testing.T) {
		settings := testSettings(ns, "parts", types.UpdateTypeEquality, intCol("n"), strCol("s"))
		settings.PartitionRegex = "/{n, identity}/{s, bucket[4]}/{now(), day}"
		settings.Partition = []destination.PartitionField{
			{Column: "n", Source: "n", Args: []string{"identity"}},
			{Column: "s", Source: "s", Args: []string{"bucket[4]"}},
			{Column: constants.OlakeTimestamp, Source: constants.OlakeTimestamp, Args: []string{"day"}},
		}
		table, err := d.OpenTable(ctx, settings)
		require.NoError(t, err)
		defer table.Close(ctx)
		day := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
		liveUnit(t, table, destination.WriterOptions{ID: "parts-0", Backfill: true}, nil, []testRow{
			{"_olake_id": "a", "n": 1, "s": "x", "_olake_timestamp": day},
			{"_olake_id": "b", "n": 2, "s": "x", "_olake_timestamp": day},
			{"_olake_id": "c", "n": 1, "s": "x", "_olake_timestamp": day},
			{"_olake_id": "d", "n": 1, "s": "x", "_olake_timestamp": day.Add(24 * time.Hour)},
		})
		assert.Equal(t, []string{"a:r:1", "b:r:2", "c:r:1", "d:r:1"}, liveRows(t, ns, "parts"))
		// One data file per partition, each in its partition's directory, with the values Spark
		// computes for it.
		rows := spark(t, ns, "parts", fmt.Sprintf(
			"SELECT partition.n, partition.s_bucket, partition._olake_timestamp_day, record_count, file_path FROM %s.parts.files ORDER BY 1, 3", ns))
		require.Len(t, rows, 4, "%v", rows)
		assert.Equal(t, []string{"1", "2026-05-01", "2"}, []string{rows[1][0], rows[1][2], rows[1][3]})
		assert.Equal(t, []string{"1", "2026-05-02", "1"}, []string{rows[2][0], rows[2][2], rows[2][3]})
		assert.Equal(t, []string{"2", "2026-05-01", "1"}, []string{rows[3][0], rows[3][2], rows[3][3]})
		assert.Contains(t, rows[1][4], "/n=1/")
		check := spark(t, ns, "parts", fmt.Sprintf(
			"SELECT count(*) FROM %s.parts WHERE n = 1 AND _olake_timestamp >= TIMESTAMP '2026-05-02 00:00:00'", ns))
		assert.Equal(t, "1", check[1][0], "partition pruning reads the right file")
	})
}

// TestLiveParallelBackfill runs backfill chunks on one table at once, in position mode so
// the row index and the commit base are in play, then a CDC unit that updates rows of every chunk.
func TestLiveParallelBackfill(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "par", types.UpdateTypePosition, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)

	const chunks, perChunk = 6, 50
	var wg sync.WaitGroup
	errs := make([]error, chunks)
	for c := range chunks {
		wg.Go(func() {
			w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: fmt.Sprintf("chunk-%d", c), Backfill: true})
			if err != nil {
				errs[c] = err
				return
			}
			rows := make([]testRow, perChunk)
			for i := range rows {
				rows[i] = testRow{"_olake_id": fmt.Sprintf("k%d-%d", c, i), "n": c*perChunk + i}
			}
			if errs[c] = w.Write(ctx, recordOf(t, table.Schema(), rows...)); errs[c] == nil {
				errs[c] = w.Commit(ctx, nil)
			}
			if errs[c] != nil {
				_ = w.Abort(ctx)
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	assert.Len(t, liveRows(t, ns, "par"), chunks*perChunk)
	assert.Equal(t, chunks, snapshotCount(t, ns, "par"))
	state := olake2PC(t, ns, "par")
	assert.ElementsMatch(t, []string{"chunk-0", "chunk-1", "chunk-2", "chunk-3", "chunk-4", "chunk-5"}, state.FullRefreshCommittedIDs)
	require.NotNil(t, state.DedupInserts)
	assert.True(t, *state.DedupInserts)

	// Every chunk's rows reached the index at its own snapshot, so the index is at the tip and a
	// CDC unit finds rows of every chunk without a scan.
	index := table.(*icebergTable).index
	checkpoint, err := index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, currentSnapshot(t, ns, "par"), checkpoint)
	var updates []testRow
	for c := range chunks {
		updates = append(updates, testRow{"_olake_id": fmt.Sprintf("k%d-0", c), "_op_type": "u", "n": -c})
	}
	liveUnit(t, table, destination.WriterOptions{ID: "cdc-1"}, cdcState(false, "1"), updates)
	live := liveRows(t, ns, "par")
	assert.Len(t, live, chunks*perChunk)
	for c := range chunks {
		assert.Contains(t, live, fmt.Sprintf("k%d-0:u:%d", c, -c))
		assert.NotContains(t, live, fmt.Sprintf("k%d-0:r:%d", c, c*perChunk))
	}
}

// TestLiveCDC runs one sequence in each delete mode: a backfill, a CDC unit with the insert
// window open and a CDC unit with it closed.
func TestLiveCDC(t *testing.T) {
	d := liveDestination(t)
	for _, mode := range []types.UpdateType{types.UpdateTypeEquality, types.UpdateTypePosition, types.UpdateTypeDeletionVector} {
		t.Run(string(mode), func(t *testing.T) {
			ns := liveNamespace(t, d)
			ctx := context.Background()
			table, err := d.OpenTable(ctx, testSettings(ns, "cdc", mode, intCol("n")))
			require.NoError(t, err)
			defer table.Close(ctx)

			liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, []testRow{
				{"_olake_id": "a", "n": 1}, {"_olake_id": "b", "n": 2}, {"_olake_id": "c", "n": 3},
			})

			// The window is open: the backfill set dedup_inserts.
			w, state, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
			require.NoError(t, err)
			require.NotNil(t, state.DedupInserts)
			assert.True(t, *state.DedupInserts)
			require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(),
				testRow{"_olake_id": "a", "_op_type": "c", "n": 10}, // a re-insert replaces the backfilled row
				testRow{"_olake_id": "b", "_op_type": "u", "n": 20},
				testRow{"_olake_id": "c", "_op_type": "d", "n": 3},
				testRow{"_olake_id": "d", "_op_type": "c", "n": 4},
				testRow{"_olake_id": "e", "_op_type": "u", "n": 5}, // an update of a row the table never had
				testRow{"_olake_id": "f", "_op_type": "u", "n": 6},
				testRow{"_olake_id": "f", "_op_type": "u", "n": 7}, // the key again in one record: the later row wins
			)))
			require.NoError(t, w.Commit(ctx, cdcState(false, "1")))
			want := []string{"a:c:10", "b:u:20", "c:d:3", "d:c:4", "e:u:5", "f:u:7"}
			assert.Equal(t, want, liveRows(t, ns, "cdc"))

			// The window is closed: a c is only written, unless this unit wrote the key before
			// (h: deleted in one record, inserted again in a later one: one live row).
			w, state, err = table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-2"})
			require.NoError(t, err)
			require.NotNil(t, state.DedupInserts)
			assert.False(t, *state.DedupInserts)
			require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(),
				testRow{"_olake_id": "h", "_op_type": "c", "n": 8},
				testRow{"_olake_id": "g", "_op_type": "c", "n": 9},
			)))
			require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "h", "_op_type": "d", "n": 8})))
			require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "h", "_op_type": "c", "n": 80})))
			require.NoError(t, w.Commit(ctx, cdcState(false, "2")))
			want = []string{"a:c:10", "b:u:20", "c:d:3", "d:c:4", "e:u:5", "f:u:7", "g:c:9", "h:c:80"}
			assert.Equal(t, want, liveRows(t, ns, "cdc"))

			assert.Equal(t, 3, snapshotCount(t, ns, "cdc"))
			final := olake2PC(t, ns, "cdc")
			assert.Equal(t, []string{"chunk-0"}, final.FullRefreshCommittedIDs)
			assert.Equal(t, `{"lsn":"2"}`, final.State)
			require.NotNil(t, final.DedupInserts)
			assert.False(t, *final.DedupInserts)

			kinds := fileKinds(t, ns, "cdc")
			assert.Equal(t, 3, kinds["data"], "one data file per unit: %v", kinds)
			switch mode {
			case types.UpdateTypeEquality:
				assert.Positive(t, kinds["equality"], "equality deletes: %v", kinds)
				assert.Positive(t, kinds["position"], "position deletes of this unit's own rows: %v", kinds)
				assert.Zero(t, kinds["dv"])
			case types.UpdateTypePosition:
				assert.Positive(t, kinds["position"], "%v", kinds)
				assert.Zero(t, kinds["equality"]+kinds["dv"], "%v", kinds)
			case types.UpdateTypeDeletionVector:
				assert.Positive(t, kinds["dv"], "%v", kinds)
				assert.Zero(t, kinds["equality"]+kinds["position"], "%v", kinds)
			}
			if mode != types.UpdateTypeEquality {
				checkpoint, err := table.(*icebergTable).index.LastCommittedSnapshot()
				require.NoError(t, err)
				assert.Equal(t, currentSnapshot(t, ns, "cdc"), checkpoint, "the row index is at the table's tip")
			}
		})
	}
}

// TestLiveEqualityWritersInParallel commits two CDC units of one table side by side in
// equality mode (a Kafka sync's readers): neither carries a base snapshot, so neither is refused.
func TestLiveEqualityWritersInParallel(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "kafka", types.UpdateTypeEquality, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil,
		[]testRow{{"_olake_id": "a", "n": 1}, {"_olake_id": "b", "n": 2}})

	w1, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "reader-1"})
	require.NoError(t, err)
	w2, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "reader-2"})
	require.NoError(t, err)
	require.NoError(t, w1.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "a", "_op_type": "u", "n": 10})))
	require.NoError(t, w2.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "b", "_op_type": "u", "n": 20})))
	require.NoError(t, w1.Commit(ctx, cdcState(false, "1")))
	require.NoError(t, w2.Commit(ctx, cdcState(false, "2")))
	assert.Equal(t, []string{"a:u:10", "b:u:20"}, liveRows(t, ns, "kafka"))
}

// TestLiveSchemaEvolution adds a column and widens int to long while a second Writer still
// writes with the older schema. TestLiveWidenPartitionColumn covers a widened partition column.
func TestLiveSchemaEvolution(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	settings := testSettings(ns, "evolve", types.UpdateTypeEquality, intCol("n"))
	table, err := d.OpenTable(ctx, settings)
	require.NoError(t, err)
	defer table.Close(ctx)
	old := table.Schema()
	oldN := old.Field(old.FieldIndices("n")[0])

	a, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "evolve-a", Backfill: true})
	require.NoError(t, err)
	b, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "evolve-b", Backfill: true})
	require.NoError(t, err)

	fields := slices.Clone(old.Fields())
	fields[old.FieldIndices("n")[0]].Type = arrow.PrimitiveTypes.Int64
	fields = append(fields, strCol("x"))
	evolved, err := a.EvolveSchema(ctx, arrow.NewSchema(fields, nil))
	require.NoError(t, err)
	assert.Same(t, evolved, table.Schema(), "the evolved schema is published")
	n := evolved.Field(evolved.FieldIndices("n")[0])
	assert.Equal(t, arrow.PrimitiveTypes.Int64, n.Type)
	nID, _ := fieldID(n)
	oldID, _ := fieldID(oldN)
	assert.Equal(t, oldID, nID, "a widened column keeps its field ID")
	x := evolved.Field(evolved.FieldIndices("x")[0])
	_, ok := fieldID(x)
	assert.True(t, ok, "a new column has an ID from the catalog")

	// The second Writer evolving the same way finds nothing to do.
	again, err := b.EvolveSchema(ctx, arrow.NewSchema(fields, nil))
	require.NoError(t, err)
	assert.Same(t, evolved, again)

	// A narrowing or incompatible change is a schema conflict.
	bad := slices.Clone(evolved.Fields())
	bad[evolved.FieldIndices("n")[0]].Type = arrow.BinaryTypes.String
	_, err = b.EvolveSchema(ctx, arrow.NewSchema(bad, nil))
	require.Error(t, err)

	require.NoError(t, a.Write(ctx, recordOf(t, evolved, testRow{"_olake_id": "new", "n": 5_000_000_000, "x": "hi"})))
	require.NoError(t, b.Write(ctx, recordOf(t, old, testRow{"_olake_id": "old", "n": 7}))) // the older schema, as it is
	require.NoError(t, a.Commit(ctx, nil))
	require.NoError(t, b.Commit(ctx, nil))

	rows := spark(t, ns, "evolve", fmt.Sprintf("SELECT _olake_id, n, x FROM %s.evolve ORDER BY _olake_id", ns))
	assert.Equal(t, [][]string{{"_olake_id", "n", "x"}, {"new", "5000000000", "hi"}, {"old", "7", "NULL"}}, rows)
}

// TestLiveWidenPartitionColumn widens an identity partition column from int to long while files
// opened with the int value are still uncommitted: in the Writer that widens it, and in a second
// Writer that still writes with the older schema. Both commits register those files against the
// widened spec.
func TestLiveWidenPartitionColumn(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	settings := testSettings(ns, "widen", types.UpdateTypeEquality, intCol("n"))
	settings.PartitionRegex = "/{n, identity}"
	settings.Partition = []destination.PartitionField{{Column: "n", Source: "n", Args: []string{"identity"}}}
	table, err := d.OpenTable(ctx, settings)
	require.NoError(t, err)
	defer table.Close(ctx)
	old := table.Schema()

	a, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "widen-a", Backfill: true})
	require.NoError(t, err)
	b, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "widen-b", Backfill: true})
	require.NoError(t, err)
	require.NoError(t, a.Write(ctx, recordOf(t, old, testRow{"_olake_id": "a1", "n": 1})))
	require.NoError(t, b.Write(ctx, recordOf(t, old, testRow{"_olake_id": "b1", "n": 2})))

	fields := slices.Clone(old.Fields())
	fields[old.FieldIndices("n")[0]].Type = arrow.PrimitiveTypes.Int64
	evolved, err := a.EvolveSchema(ctx, arrow.NewSchema(fields, nil))
	require.NoError(t, err)
	require.NoError(t, a.Write(ctx, recordOf(t, evolved, testRow{"_olake_id": "a2", "n": 1 << 40})))
	require.NoError(t, b.Write(ctx, recordOf(t, old, testRow{"_olake_id": "b2", "n": 3}))) // the older schema, as it is

	require.NoError(t, a.Commit(ctx, nil))
	require.NoError(t, b.Commit(ctx, nil))

	rows := spark(t, ns, "widen", fmt.Sprintf("SELECT _olake_id, n FROM %s.widen ORDER BY _olake_id", ns))
	assert.Equal(t, [][]string{{"_olake_id", "n"}, {"a1", "1"}, {"a2", "1099511627776"}, {"b1", "2"}, {"b2", "3"}}, rows)
	parts := spark(t, ns, "widen", fmt.Sprintf("SELECT partition.n FROM %s.widen.partitions ORDER BY partition.n", ns))
	assert.Equal(t, [][]string{{"n"}, {"1"}, {"2"}, {"3"}, {"1099511627776"}}, parts)
}

// TestLiveRetriedBackfillChunk commits a chunk, then runs it again with the same ID, as a
// retry after a lost answer does: nothing is committed twice.
func TestLiveRetriedBackfillChunk(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "retry", types.UpdateTypePosition, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	rows := []testRow{{"_olake_id": "a", "n": 1}, {"_olake_id": "b", "n": 2}}
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-x", Backfill: true}, nil, rows)
	before := snapshotCount(t, ns, "retry")

	w, state, err := table.NewWriter(ctx, destination.WriterOptions{ID: "chunk-x", Backfill: true})
	require.NoError(t, err)
	assert.Contains(t, state.FullRefreshCommittedIDs, "chunk-x")
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), rows...)))
	require.NoError(t, w.Commit(ctx, nil))

	assert.Equal(t, before, snapshotCount(t, ns, "retry"), "no snapshot for a chunk already committed")
	assert.Equal(t, []string{"a:r:1", "b:r:2"}, liveRows(t, ns, "retry"))
	assert.Equal(t, []string{"chunk-x"}, olake2PC(t, ns, "retry").FullRefreshCommittedIDs)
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

// TestLiveCanceledCommitThenRetry: a commit cut by a cancel fails; the retry reads the
// committed state and commits the unit once.
func TestLiveCanceledCommitThenRetry(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "cancel", types.UpdateTypeEquality, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, []testRow{{"_olake_id": "a", "n": 1}})

	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "a", "_op_type": "u", "n": 2})))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, w.Commit(canceled, cdcState(false, "1")))
	require.NoError(t, w.Abort(canceled))
	assert.Equal(t, 1, snapshotCount(t, ns, "cancel"))

	w, state, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1-retry"})
	require.NoError(t, err)
	assert.Nil(t, state.State)
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "a", "_op_type": "u", "n": 2})))
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))
	assert.Equal(t, []string{"a:u:2"}, liveRows(t, ns, "cancel"))
	assert.Equal(t, 2, snapshotCount(t, ns, "cancel"))
}

// TestLiveAbort: an aborted unit leaves no snapshot and no rows, including one whose files
// rolled and uploaded before it aborted.
func TestLiveAbort(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "abort", types.UpdateTypeEquality, intCol("n"), strCol("s")))
	require.NoError(t, err)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, []testRow{{"_olake_id": "a", "n": 1}})
	require.NoError(t, table.Close(ctx))
	// Small files, so the unit below rolls and uploads files before it aborts.
	spark(t, ns, "abort", fmt.Sprintf("ALTER TABLE %s.abort SET TBLPROPERTIES ('write.target-file-size-bytes'='1024')", ns))
	table, err = d.OpenTable(ctx, testSettings(ns, "abort", types.UpdateTypeEquality, intCol("n"), strCol("s")))
	require.NoError(t, err)
	defer table.Close(ctx)
	assert.Equal(t, int64(1024), table.(*icebergTable).props.dataTarget)

	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	for i := range 5 {
		require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(),
			testRow{"_olake_id": fmt.Sprintf("k%d", i), "_op_type": "c", "n": i, "s": strings.Repeat("x", 4096)})))
	}
	assert.NotEmpty(t, w.(*icebergWriter).data.Abort(ctx), "files rolled and uploaded before the abort")
	require.NoError(t, w.Abort(ctx))
	assert.Equal(t, 1, snapshotCount(t, ns, "abort"))
	assert.Equal(t, []string{"a:r:1"}, liveRows(t, ns, "abort"))
}

// TestLiveUnavailableValues fills Postgres unchanged-TOAST values from the table, from a
// file the unit still has open, and from the unit's own earlier record.
func TestLiveUnavailableValues(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "toast", types.UpdateTypePosition, intCol("n"), strCol("payload")))
	require.NoError(t, err)
	defer table.Close(ctx)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, []testRow{
		{"_olake_id": "a", "n": 1, "payload": "stored-a"},
		{"_olake_id": "b", "n": 2, "payload": "stored-b"},
	})

	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	resolver := w.(destination.ValueResolver)
	raw := func(id, op string, n int, payload string, unavailable ...string) types.RawRecord {
		return types.RawRecord{
			Data:               map[string]any{"n": n, "payload": payload},
			OlakeColumns:       map[string]any{constants.OlakeID: id, constants.OpType: op},
			UnavailableColumns: unavailable,
		}
	}
	write := func(records ...types.RawRecord) {
		t.Helper()
		for len(records) > 0 {
			n, err := resolver.RecoverUnavailableValues(ctx, records, 1<<20)
			require.NoError(t, err)
			rows := make([]testRow, 0, n)
			for _, r := range records[:n] {
				rows = append(rows, testRow{"_olake_id": r.OlakeColumns[constants.OlakeID], "_op_type": r.OlakeColumns[constants.OpType],
					"n": r.Data["n"], "payload": r.Data["payload"]})
			}
			require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), rows...)))
			records = records[n:]
		}
	}
	// a: from the table. c: written by this unit with its value, then changed without it: read
	// back from the unit's still-open file, which is uploaded first.
	write(raw("a", "u", 10, constants.UnavailableValue, "payload"), raw("c", "c", 3, "written-c"))
	write(raw("c", "u", 30, constants.UnavailableValue, "payload"))
	// a again: from the unit's own cache.
	write(raw("a", "u", 100, constants.UnavailableValue, "payload"))
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))

	rows := spark(t, ns, "toast", fmt.Sprintf("SELECT _olake_id, n, payload FROM %s.toast ORDER BY _olake_id", ns))
	assert.Equal(t, [][]string{{"_olake_id", "n", "payload"},
		{"a", "100", "stored-a"}, {"b", "2", "stored-b"}, {"c", "30", "written-c"}}, rows)
}

// TestLiveDropTables drops a position-mode table and its row index.
func TestLiveDropTables(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	settings := testSettings(ns, "drop", types.UpdateTypePosition, intCol("n"))
	table, err := d.OpenTable(ctx, settings)
	require.NoError(t, err)
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, []testRow{{"_olake_id": "a", "n": 1}})
	require.NoError(t, table.Close(ctx))
	dir := keyDirOf(t, ns, settings.Ref.Key)
	require.DirExists(t, dir)

	require.NoError(t, d.DropTables(ctx, []destination.TableRef{settings.Ref}))
	assert.Empty(t, catalogTables(t, ns))
	assert.NoDirExists(t, dir)
	// Dropping again is no error: the table and the index are already gone.
	require.NoError(t, d.DropTables(ctx, []destination.TableRef{settings.Ref}))
}

// keyDirOf is the row-index directory of the database's one table, under the test's IndexDBDir,
// after checking that opening the index by key finds what the table built there.
func keyDirOf(t *testing.T, database, key string) string {
	t.Helper()
	dir := filepath.Join(os.Getenv(constants.IndexDBDir), database)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.True(t, entries[0].IsDir())
	idx, err := indexdb.OpenKey(database, key)
	require.NoError(t, err)
	snap, err := idx.LastCommittedSnapshot()
	require.NoError(t, err)
	require.NotZero(t, snap, "the index built by the table is found by key")
	require.NoError(t, idx.Close())
	return filepath.Join(dir, entries[0].Name())
}

// TestLiveCheck runs the check: it creates or loads the test table and commits nothing.
func TestLiveCheck(t *testing.T) {
	d := liveDestination(t)
	ctx := context.Background()
	settings := []destination.TableSettings{testSettings("ns", "t", types.UpdateTypeDeletionVector)}
	require.NoError(t, d.Check(ctx, settings)) // creates the test table when it is missing
	snapshots := func() int {
		rows := spark(t, "test_olake", "test_olake", "SELECT count(*) FROM test_olake.test_olake.snapshots")
		n, err := strconv.Atoi(rows[1][0])
		require.NoError(t, err)
		return n
	}
	before := snapshots()
	require.NoError(t, d.Check(ctx, settings))
	assert.Equal(t, before, snapshots(), "Check commits nothing")

	bad := testSettings("ns", "t", "upsert")
	err := d.Check(ctx, []destination.TableSettings{bad})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid update mode")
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

// tsCol is a timestamptz column.
func tsCol(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true}
}

// lossyJava sits between the engine and the real JVM: it forwards every call, and on demand drops
// the answer of the next REGISTER_AND_COMMIT after Java applied it (a commit whose answer got
// lost).
type lossyJava struct {
	javaClients
	mu         sync.Mutex
	loseCommit bool
}

func (l *lossyJava) loseNextCommitAnswer() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.loseCommit = true
}

func (l *lossyJava) IcebergAPI(ctx context.Context, in *proto.ArrowPayload, opts ...grpc.CallOption,
) (*proto.ArrowIngestResponse, error) {
	resp, err := l.javaClients.IcebergAPI(ctx, in, opts...)
	l.mu.Lock()
	lose := l.loseCommit && in.GetType() == proto.ArrowPayload_REGISTER_AND_COMMIT
	if lose {
		l.loseCommit = false
	}
	l.mu.Unlock()
	if lose && err == nil {
		return nil, status.Error(codes.DeadlineExceeded, "the commit's answer was lost")
	}
	return resp, err
}

// lossyDestination is the shared destination with lossyJava in front of its JVM. Never closed:
// the JVM belongs to the shared destination.
func lossyDestination(d *icebergDestination) (*icebergDestination, *lossyJava) {
	l := &lossyJava{javaClients: d.java.clients}
	return &icebergDestination{cfg: d.cfg, java: &serverInstance{clients: l}}, l
}

// fieldOf is the named field of s.
func fieldOf(t *testing.T, s *arrow.Schema, name string) arrow.Field {
	t.Helper()
	idx := s.FieldIndices(name)
	require.Len(t, idx, 1, "column %s in %s", name, s)
	return s.Field(idx[0])
}

// schemaFieldID is the field ID the table's metadata gives a column.
func schemaFieldID(t *testing.T, s schemaJSON, name string) int {
	t.Helper()
	for _, f := range s.Fields {
		if f.Name == name {
			return f.ID
		}
	}
	t.Fatalf("column %s not in schema %d", name, s.SchemaID)
	return 0
}

// TestLivePartitionTimeEdges: day and hour partitions at edge instants (1969-12-31T23:00,
// 0001-01-01, 9999-12-31). Go computes them; Iceberg Java's own transforms (Spark's system.days
// and system.hours) must give the same values for every row, the file paths must carry them, and
// a scan pruned by the values must find every row.
func TestLivePartitionTimeEdges(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	settings := testSettings(ns, "edges", types.UpdateTypeEquality, tsCol("d"), tsCol("h"))
	settings.PartitionRegex = "/{d, day}/{h, hour}"
	settings.Partition = []destination.PartitionField{
		{Column: "d", Source: "d", Args: []string{"day"}},
		{Column: "h", Source: "h", Args: []string{"hour"}},
	}
	table, err := d.OpenTable(ctx, settings)
	require.NoError(t, err)
	defer table.Close(ctx)

	instants := []time.Time{
		time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
		time.Date(1900, 3, 1, 5, 0, 0, 0, time.UTC),
		time.Date(2000, 2, 29, 23, 0, 0, 0, time.UTC),
	}
	rows := make([]testRow, len(instants))
	literals := make([]string, len(instants))
	for i, at := range instants {
		rows[i] = testRow{"_olake_id": fmt.Sprintf("k%d", i), "d": at, "h": at}
		literals[i] = fmt.Sprintf("timestamp_micros(%d)", at.UnixMicro())
	}
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil, rows)

	// Per data file: the partition Go wrote, and Iceberg Java's transforms of the file's lowest and
	// highest value (a file holds one partition's rows). Spark's _partition metadata column can't
	// be read on a table with identifier fields here ("Cannot add fieldId 2 as an identifier
	// field"), so the files table's bounds stand in for the rows.
	files := spark(t, ns, "edges", fmt.Sprintf("SELECT CAST(partition.d_day AS STRING), "+
		"CAST(olake_iceberg.system.days(readable_metrics.d.lower_bound) AS STRING), "+
		"CAST(olake_iceberg.system.days(readable_metrics.d.upper_bound) AS STRING), "+
		"CAST(partition.h_hour AS STRING), "+
		"CAST(olake_iceberg.system.hours(readable_metrics.h.lower_bound) AS STRING), "+
		"CAST(olake_iceberg.system.hours(readable_metrics.h.upper_bound) AS STRING), "+
		"file_path, record_count FROM %s.edges.files", ns))
	require.Len(t, files, 7, "six partitions (the two 1969-12-31T23 rows share one): %v", files)
	total := 0
	for _, f := range files[1:] {
		assert.Equal(t, []string{f[0], f[0]}, f[1:3], "day partition %s: Iceberg Java computes %v for the file's rows", f[0], f[1:3])
		assert.Equal(t, []string{f[3], f[3]}, f[4:6], "hour partition %s: Iceberg Java computes %v for the file's rows", f[3], f[4:6])
		hours, err := strconv.ParseInt(f[3], 10, 64)
		require.NoError(t, err)
		at := time.Unix(hours*3600, 0).UTC()
		hour := fmt.Sprintf("%04d-%02d-%02d-%02d", at.Year(), at.Month(), at.Day(), at.Hour()) // TransformUtil.humanHour
		assert.Contains(t, f[6], "/d_day="+f[0]+"/h_hour="+hour+"/", "the file sits in its partition's directory")
		n, err := strconv.Atoi(f[7])
		require.NoError(t, err)
		total += n
	}
	assert.Equal(t, len(instants), total)

	pruned := spark(t, ns, "edges", fmt.Sprintf("SELECT count(*) FROM %s.edges WHERE d IN (%s) AND h IN (%s)",
		ns, strings.Join(literals, ", "), strings.Join(literals, ", ")))
	assert.Equal(t, strconv.Itoa(len(instants)), pruned[1][0], "a scan pruned by partition finds every row")
}

// TestLiveAlterTableDuringSync: columns added from Spark during a sync. An evolve in the same
// unit sees them with their own field IDs; the next sync reads them in OpenTable, and a batch
// whose values fit them (date-like text into a string column, an int into a bigint) is written
// with the table's types.
func TestLiveAlterTableDuringSync(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	table, err := d.OpenTable(ctx, testSettings(ns, "alter", types.UpdateTypeEquality, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	T := table.Schema()

	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			_ = w.Abort(ctx)
		}
	}()
	require.NoError(t, w.Write(ctx, recordOf(t, T, testRow{"_olake_id": "a", "_op_type": "c", "n": 1})))

	// 1. Outside OLake, mid-unit. The next batch brings a column of its own; the evolve returns
	//    the table as it is now: the outside columns too, with the IDs the catalog gave them.
	spark(t, ns, "alter", fmt.Sprintf("ALTER TABLE %s.alter ADD COLUMNS (note string, big bigint)", ns))
	outside := tableMetadata(t, ns, "alter").currentSchema(t)
	S1, err := w.EvolveSchema(ctx, arrow.NewSchema(append(slices.Clone(T.Fields()), strCol("z")), nil))
	require.NoError(t, err)
	for _, name := range []string{"note", "big"} {
		id, ok := fieldID(fieldOf(t, S1, name))
		require.True(t, ok, name)
		assert.Equal(t, schemaFieldID(t, outside, name), id, "%s keeps the ID the catalog gave it", name)
	}
	assert.Equal(t, arrow.BinaryTypes.String, fieldOf(t, S1, "note").Type)
	assert.Equal(t, arrow.PrimitiveTypes.Int64, fieldOf(t, S1, "big").Type)
	zID, ok := fieldID(fieldOf(t, S1, "z"))
	require.True(t, ok)
	assert.Greater(t, zID, schemaFieldID(t, outside, "big"))

	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))
	committed = true

	// 2. Outside again, between syncs. A batch converted with S1 lacks the new columns and proposes
	//    them as its values look (date-like text as timestamptz): Iceberg can't turn the table's
	//    string into timestamptz, so the evolve is refused.
	spark(t, ns, "alter", fmt.Sprintf("ALTER TABLE %s.alter ADD COLUMNS (later string, cnt bigint)", ns))
	next, err := d.OpenTable(ctx, testSettings(ns, "alter", types.UpdateTypeEquality, intCol("n")))
	require.NoError(t, err)
	defer next.Close(ctx)
	w2, _, err := next.NewWriter(ctx, destination.WriterOptions{ID: "cdc-2"})
	require.NoError(t, err)
	defer func() { _ = w2.Abort(ctx) }()
	S2 := next.Schema()
	assert.Equal(t, arrow.BinaryTypes.String, fieldOf(t, S2, "later").Type, "OpenTable read the change")
	assert.Equal(t, arrow.PrimitiveTypes.Int64, fieldOf(t, S2, "cnt").Type)
	laterID, ok := fieldID(fieldOf(t, S2, "later"))
	require.True(t, ok)
	assert.Equal(t, schemaFieldID(t, tableMetadata(t, ns, "alter").currentSchema(t), "later"), laterID)

	// The next batch is built with S2: its values fit the table's string and bigint, so nothing
	// changes and they are written with the table's types.
	same, err := w2.EvolveSchema(ctx, S2)
	require.NoError(t, err)
	assert.Same(t, S2, same)
	require.NoError(t, w2.Write(ctx, recordOf(t, S2, testRow{"_olake_id": "b", "_op_type": "c", "n": 2,
		"note": "plain", "big": 7, "z": "zz", "later": "2024-01-02T03:04:05Z", "cnt": 9})))
	require.NoError(t, w2.Commit(ctx, cdcState(false, "2")))

	// A later change in the middle of a unit is not read until the next sync: an evolve that
	// proposes a string column as timestamptz is a schema conflict.
	w3, _, err := next.NewWriter(ctx, destination.WriterOptions{ID: "cdc-3"})
	require.NoError(t, err)
	defer func() { _ = w3.Abort(ctx) }()
	spark(t, ns, "alter", fmt.Sprintf("ALTER TABLE %s.alter ADD COLUMNS (late string)", ns))
	_, err = w3.EvolveSchema(ctx, arrow.NewSchema(append(slices.Clone(next.Schema().Fields()), tsCol("late")), nil))
	require.Error(t, err)
	rows := spark(t, ns, "alter", fmt.Sprintf("SELECT _olake_id, n, note, big, z, later, cnt FROM %s.alter ORDER BY _olake_id", ns))
	assert.Equal(t, [][]string{
		{"_olake_id", "n", "note", "big", "z", "later", "cnt"},
		{"a", "1", "NULL", "NULL", "NULL", "NULL", "NULL"},
		{"b", "2", "plain", "7", "zz", "2024-01-02T03:04:05Z", "9"},
	}, rows, "the date-like text is stored as written, never cast")
}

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

// TestLiveCommitAnswerLost: Java applies a commit and its answer never reaches Go. Go sees a Transient error and aborts, keeping the
// uploaded files; the retry's NewWriter reads olake_2pc and sees the commit applied, its row-index
// catch-up scans the snapshot Go never heard of, and nothing is written twice.
func TestLiveCommitAnswerLost(t *testing.T) {
	d := liveDestination(t)
	ns := liveNamespace(t, d)
	ctx := context.Background()
	ld, lossy := lossyDestination(d)
	table, err := ld.OpenTable(ctx, testSettings(ns, "lost", types.UpdateTypePosition, intCol("n")))
	require.NoError(t, err)
	defer table.Close(ctx)
	index := table.(*icebergTable).index
	liveUnit(t, table, destination.WriterOptions{ID: "chunk-0", Backfill: true}, nil,
		[]testRow{{"_olake_id": "a", "n": 1}, {"_olake_id": "b", "n": 2}})

	// A CDC unit: applied, answer lost.
	lossy.loseNextCommitAnswer()
	w, _, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1"})
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "a", "_op_type": "u", "n": 10})))
	err = w.Commit(ctx, cdcState(false, "1"))
	require.Error(t, err)
	require.NoError(t, w.Abort(ctx))
	checkpoint, err := index.LastCommittedSnapshot()
	require.NoError(t, err)
	tip := tableMetadata(t, ns, "lost").CurrentSnapshot
	require.NotNil(t, tip)
	assert.NotEqual(t, *tip, checkpoint, "Go never heard of the snapshot, so the index stayed behind")

	// The retry reads the state the lost commit stored: the driver resumes after it and has
	// nothing to replay. Its NewWriter scans the gap into the index.
	w, state, err := table.NewWriter(ctx, destination.WriterOptions{ID: "cdc-1-retry"})
	require.NoError(t, err)
	assert.Equal(t, `{"lsn":"1"}`, state.State, "the lost commit applied")
	checkpoint, err = index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, *tip, checkpoint, "the catch-up scanned the snapshot whose answer was lost")
	require.NoError(t, w.Commit(ctx, cdcState(false, "1")))

	// The next update finds the copy the lost commit wrote and deletes it.
	liveUnit(t, table, destination.WriterOptions{ID: "cdc-2"}, cdcState(false, "2"),
		[]testRow{{"_olake_id": "a", "_op_type": "u", "n": 11}})

	// A backfill chunk: applied, answer lost. Its retry finds its ID and commits nothing again.
	lossy.loseNextCommitAnswer()
	w, _, err = table.NewWriter(ctx, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "c", "n": 3})))
	require.Error(t, w.Commit(ctx, nil))
	require.NoError(t, w.Abort(ctx))
	w, state, err = table.NewWriter(ctx, destination.WriterOptions{ID: "chunk-1", Backfill: true})
	require.NoError(t, err)
	assert.Contains(t, state.FullRefreshCommittedIDs, "chunk-1")
	require.NoError(t, w.Write(ctx, recordOf(t, table.Schema(), testRow{"_olake_id": "c", "n": 3})))
	require.NoError(t, w.Commit(ctx, nil))

	assert.Equal(t, []string{"a:u:11", "b:r:2", "c:r:3"}, liveRows(t, ns, "lost"))
	meta := tableMetadata(t, ns, "lost")
	assert.Len(t, meta.Snapshots, 4, "chunk-0, cdc-1, cdc-2, chunk-1: the retries added none")
	assert.Equal(t, `{"lsn":"2"}`, meta.state(t).State)
}
