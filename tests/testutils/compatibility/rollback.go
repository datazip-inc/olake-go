package compatibility

// The two directions a job moves between the baseline and the candidate.
//
// upgrade (RunBackwardCompatibility): a pipeline the baseline built moves to the candidate and must
// go on as the baseline would have.
//
// rollback (RunRollbackCompatibility) is the way back: the candidate writes the initial load and the
// first stateful sync, then the job returns to the baseline, which must continue the candidate's
// state, olake_2pc, Parquet metadata.json and tables as if it had written them itself. The first sync
// back on the baseline follows a candidate run of the same case killed as it committed, whose state
// is lost as a killed run's is, so the baseline also has to recover from what the candidate left.
// With this build's destination as the candidate, it checks that pinning the previous release
// image is a working rollback.
//
// In both, the reference side runs every case on the baseline, and the destinations are compared
// after every case once the second side has run one on the candidate.

import (
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"golang.org/x/mod/semver"
)

// direction is how the second side moves a job between the baseline and the candidate.
type direction struct {
	// side names the second side's subtest.
	side string
	// versions is the image the second side runs each case on.
	versions func(cases []syncCase, baseline, candidate string) []string
	// killBeforeRollback runs the first case back on the baseline first on the candidate, killed as
	// it commits; the baseline then runs the case on the state the killed run started from.
	killBeforeRollback bool
	// describe words the second side's run for the failure report.
	describe func(baseline, candidate string) string
}

// upgradeDirection loads on the baseline and hands every stateful sync to the candidate.
var upgradeDirection = direction{
	side: "upg",
	versions: func(cases []syncCase, baseline, candidate string) []string {
		versions := make([]string, len(cases))
		for i, c := range cases {
			versions[i] = testutils.Ternary(c.useState, candidate, baseline).(string)
		}
		return versions
	},
	describe: func(baseline, candidate string) string {
		return fmt.Sprintf("the stateless load on %s, every sync after it on %s", baseline, candidate)
	},
}

// rollbackDirection runs the load and the first stateful sync on the candidate (only the load when
// the scenario has just one stateful sync), then every sync after them back on the baseline.
var rollbackDirection = direction{
	side: "rbk",
	versions: func(cases []syncCase, baseline, candidate string) []string {
		onCandidate := min(2, len(cases)-1)
		versions := make([]string, len(cases))
		for i := range cases {
			versions[i] = testutils.Ternary(i < onCandidate, candidate, baseline).(string)
		}
		return versions
	},
	killBeforeRollback: true,
	describe: func(baseline, candidate string) string {
		return fmt.Sprintf("the load and the first stateful sync on %[2]s, every sync after them back on %[1]s; "+
			"the first sync back on %[1]s follows a run of the same case on %[2]s killed as it committed, its state discarded", baseline, candidate)
	},
}

// RunRollbackCompatibility runs one driver's scenarios the rollback way (see the file comment) against
// OLAKE_COMPATIBILITY_TEST_BASELINE when set, else the newest release: rolling back means returning
// to the release a job ran before the upgrade, and an older one never read state this new.
func (th *TestHandler) RunRollbackCompatibility(t *testing.T) {
	th.runDirection(t, rollbackDirection, getRollbackBaselines)
}

// getRollbackBaselines is the env override alone, else the newest release tag in the repo.
func getRollbackBaselines(t *testing.T, _ string) ([]string, error) {
	t.Helper()
	if spec := os.Getenv(compatibilityBaselineEnvVar); spec != "" {
		return []string{spec}, nil
	}
	root, err := testutils.RepoRoot()
	if err != nil {
		return nil, err
	}
	out, err := exec.Command("git", "-C", root, "tag", "--list", "v*").Output()
	if err != nil {
		return nil, fmt.Errorf("failed to list the release tags: %w", err)
	}
	newest := ""
	for tag := range strings.FieldsSeq(string(out)) {
		if semver.IsValid(tag) && semver.Prerelease(tag) == "" && semver.Compare(tag, newest) > 0 {
			newest = tag
		}
	}
	if newest == "" {
		return nil, fmt.Errorf("no release tag in %s to roll back to; set %s", root, compatibilityBaselineEnvVar)
	}
	t.Logf("compatibility: rolling back to %s, the newest release", newest)
	return []string{newest}, nil
}

// runKilledThenRecovered is the first sync back on the baseline: the case runs on the candidate (the
// side's current image) and is killed as it commits, the state file goes back to what that run
// started from -- a killed run's state never reaches the next one -- and the baseline runs the case
// again over whatever the killed run left in the destination. The case's source changes are made
// once, before the killed run.
//
// The switch's discover runs first, before those changes, as every other switch's does
// (performOlakeVersionUpgrade before prepareCase in runSync): a discover after the case's
// evolve-schema would widen this side's catalog while the reference side, which never switches,
// keeps the one it started with, and the two would then write different column types.
func runKilledThenRecovered(t *testing.T, cfg *testutils.TestConfig, group compatibilityGroup, c syncCase, baseline string) {
	t.Helper()
	candidate := cfg.DriverVersion
	performOlakeVersionUpgrade(t, cfg, baseline)
	cfg.DriverVersion = candidate // the killed run is the candidate's, on the catalog the baseline just wrote
	require.NoError(t, testutils.SaveStateFile(cfg), "failed to save the state the killed run starts from")
	prepareCase(t, cfg, group, c)

	t.Logf("running the %q sync on %s, to be killed as it commits", c.operation, cfg.GetDriverImage())
	args := testutils.SyncArgs(cfg, c.useState, group.destinationFile, "--destination-database-prefix", cfg.UniqueID())
	killed, code, out, err := testutils.RunOlakeUntil(t.Context(), t, cfg, killPoint(group.destination), args...)
	switch {
	case killed:
		t.Logf("killed the %q sync on %s as it committed (exit %d)", c.operation, cfg.GetDriverImage(), code)
	case err == nil && code == 0:
		// Only reached when the commit line never appeared: the run is then a completed one whose
		// state is lost, which the baseline must recover from just the same.
		t.Logf("the %q sync on %s finished before the kill point appeared; discarding its state as a killed run's", c.operation, cfg.GetDriverImage())
	default:
		t.Fatalf("the %q sync on %s failed before the kill point: %s", c.operation, cfg.GetDriverImage(), testutils.RenderOlakeFailure(code, err, out))
	}
	require.NoError(t, testutils.RestoreStateFile(cfg), "failed to restore the state the killed run started from")

	cfg.DriverVersion = baseline
	syncOnly(t, cfg, group, c)
}

var (
	// icebergCommitLines are the Java writer's logs of a committed unit, in each form a release
	// writes. The thread is the first group.
	icebergCommitLines = []*regexp.Regexp{
		regexp.MustCompile(`Thread (\S+): (?:no files to commit, )?committed `),
		regexp.MustCompile(`committed \d+ data files and \d+ delete files for thread: (\S+)`),
		regexp.MustCompile(`No files to commit for thread: (\S+), committed`),
	}
	// rowsWrittenLine is the log of a Thread that handed its rows to the writer, just before it
	// closes and commits. Older releases log the same line.
	rowsWrittenLine = regexp.MustCompile(`Thread\[\S+\]: successfully wrote [1-9]\d* records`)
)

// killPoint is where runKilledThenRecovered kills a sync of destination. Iceberg: the Java writer's
// log of a committed unit -- the table then holds the unit's rows and olake_2pc while the run's
// state is lost, the window 2PC recovery exists for. The destination check's own commit is not it.
// Parquet logs nothing at its commit, so the line that the rows were written, just before the files
// upload and commit.
func killPoint(destination string) func(line string) bool {
	if destination != "iceberg" {
		return rowsWrittenLine.MatchString
	}
	return func(line string) bool {
		for _, commit := range icebergCommitLines {
			if m := commit.FindStringSubmatch(line); m != nil && !strings.HasSuffix(m[1], "_check") {
				return true
			}
		}
		return false
	}
}
