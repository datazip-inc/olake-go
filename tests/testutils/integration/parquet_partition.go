package integration

import (
	"context"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// ParquetPartitionYear stands, in a ParquetPartitionCase folder, for the year a {now(),,YYYY} block
// writes: the sync's own clock, which a case cannot spell out.
const ParquetPartitionYear = "<YYYY>"

// ParquetPartitionCase is a driver's Parquet partition-path scenario: the partition regex its
// stream gets, and per sync the folders, relative to the table folder, that the sync must write
// its files to. A folder is the regex filled in with one row's values, so the folders pin down
// what the writer does with each kind of block.
type ParquetPartitionCase struct {
	Regex string
	// FullRefresh, Insert, Update and Delete are the folders of the files each sync adds; Update
	// follows evolve-schema, and an empty list means the sync adds no file.
	FullRefresh, Insert, Update, Delete []string
}

// TestParquetPartition syncs the handler's one table into a partitioned Parquet layout through the
// suite's CDC steps: a full refresh, an insert, evolve-schema plus an update, and a delete. The
// table's files are deleted before each sync, so the files after it are the ones it wrote: they must
// sit in exactly the case's folders and hold the step's rows with the expected values and column
// types. The table's own filter and excluded columns stay on.
func (th *TestHandler) TestParquetPartition(t *testing.T, pc ParquetPartitionCase) {
	ctx := t.Context()
	specs := th.TableSpecs()
	require.Len(t, specs, 1, "the parquet partition suite drives one table")
	key := specs[0].TableKey
	th.Tables[key].ParquetPartitionRegex = pc.Regex // the handler owns its copy of the table
	spec := th.TableSpecs()[0]
	testTable := th.TableName(key)

	th.resetTable(ctx, t, "parquet") // renders the catalog with the case's regex
	require.NoError(t, th.updateStreamsConfig("cdc"), "failed to set sync mode cdc in the catalog")
	require.NoError(t, testutils.DeleteParquetTable(t, th.DestinationDB, testTable), "failed to reset the parquet table")

	steps := th.CDCSteps()
	stepFolders := [][]string{pc.FullRefresh, pc.Insert, pc.Update, pc.Delete} // in the order of CDCSteps
	require.Len(t, stepFolders, len(steps), "the parquet partition suite names the folders of every CDC step")
	// Each sync continues from the state the previous one wrote, so stop at the first failure.
	for i, step := range steps {
		if passed := t.Run(step.Name, func(t *testing.T) {
			require.NoError(t, testutils.DeleteParquetFiles(t, th.DestinationDB, testTable), "failed to delete the parquet files before %s", step.Name)
			if step.Operation == "cdc_update" {
				th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
			}
			if step.Operation != "" {
				th.ExecuteQuery(ctx, t, th.TestConfig, step.Operation)
			}
			started := time.Now().UTC()
			require.NoError(t, testutils.RunSync(ctx, t, th.TestConfig, parquetS3DestinationFile, step.UseState), "%s sync failed", step.Name)
			if time.Now().UTC().Year() != started.Year() {
				t.Skipf("the %s sync ran across New Year, so the year its now() block wrote is ambiguous", step.Name)
			}

			expected := make([]string, 0, len(stepFolders[i]))
			for _, folder := range stepFolders[i] {
				expected = append(expected, strings.ReplaceAll(folder, ParquetPartitionYear, strconv.Itoa(started.Year())))
			}
			slices.Sort(expected)
			require.Equal(t, expected, th.parquetPartitionFolders(ctx, t, testTable),
				"the %s sync wrote its files to other partition folders than %s names", step.Name, pc.Regex)

			th.verifyTable(t, spec, testTable, "parquet", step.Operation, step.OpSymbol, step.Expected[key], step.UseState)
		}); !passed {
			t.Logf("stopping after %q failed; the remaining syncs depend on the state it did not write", step.Name)
			break
		}
	}

	if testutils.KeepTestData() {
		t.Logf("keeping %s source data and parquet files as (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return
	}
	if err := testutils.DeleteParquetTable(t, th.DestinationDB, testTable); err != nil {
		t.Logf("cleanup: failed to delete the parquet table: %v", err)
	}
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
}

// parquetPartitionFolders lists the folders that hold the table's parquet data files, relative to
// the table folder, each once and sorted.
func (th *TestHandler) parquetPartitionFolders(ctx context.Context, t *testing.T, testTable string) []string {
	t.Helper()
	client, err := testutils.NewMinIOClient()
	require.NoError(t, err)
	objects, err := testutils.ListParquetObjects(ctx, client, th.DestinationDB, testTable)
	require.NoError(t, err, "failed to list the parquet files of %s/%s", th.DestinationDB, testTable)
	folders := []string{}
	for _, object := range objects {
		_, file, found := strings.Cut(object.Key, "/"+testTable+"/")
		require.Truef(t, found, "%s is not in the folder of %s", object.Key, testTable)
		folders = append(folders, path.Dir(file))
	}
	slices.Sort(folders)
	return slices.Compact(folders)
}
