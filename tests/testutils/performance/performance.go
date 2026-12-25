package performance

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const icebergDestinationFile = "iceberg_s3_destination.json"

const (
	// BenchmarkThreshold is the share of the recorded average RPS a run must reach to pass.
	BenchmarkThreshold = 0.9
	maxRPSHistorySize  = 5
)

const (
	// DebugDirEnv names the folder a run copies its debug output into: the olake logs, the stats
	// samples, the state and the catalog. CI uploads it as an artifact. Unset, nothing is kept.
	DebugDirEnv = "OLAKE_PERF_DEBUG_DIR"
	// statsSampleInterval is how often a debug run records the sync's stats.json.
	statsSampleInterval = 10 * time.Second
)

// TestHandler is one driver's benchmark: the streams it reads and the config that names where they live.
type TestHandler struct {
	*testutils.TestConfig
	BackfillStreams []string
	CDCStreams      []string

	// debugDir is the value of DebugDirEnv; empty means no debug output is kept.
	debugDir string
}

// validate checks the fields the benchmark itself needs; NewTestConfig has already validated the
// TestConfig by the time one reaches here.
func (th *TestHandler) validate(t *testing.T) {
	t.Helper()
	require.NotNil(t, th.TestConfig, "performance.TestHandler.TestConfig is not set")
	// A benchmark with nothing to read still reports a rate, and it is the rate of doing nothing.
	require.Falsef(t, len(th.BackfillStreams) == 0 && len(th.CDCStreams) == 0,
		"performance.TestHandler declares neither BackfillStreams nor CDCStreams")
	// TODO: assert BackfillStreams and CDCStreams are disjoint. GetBackfillStreamsFromCDC derives
	// one from the other by trimming "_cdc", so a CDC stream without that suffix passes through
	// unchanged and is counted on both sides of the ratio.
}

// GetBackfillStreamsFromCDC derives the backfill stream names from the CDC ones,
// e.g. "demo_cdc" -> "demo".
func GetBackfillStreamsFromCDC(cdcStreams []string) []string {
	backfillStreams := []string{}
	for _, stream := range cdcStreams {
		backfillStreams = append(backfillStreams, strings.TrimSuffix(stream, "_cdc"))
	}
	return backfillStreams
}

// TestPerformance benchmarks the driver against the instances its source config names: a backfill
// sync first, then a CDC one for the drivers that declare CDC streams. Each phase is asserted
// against the RPS history committed for the driver, then appended to it.
//
// The phases run in sequence rather than parallel: they share the source, the state file and the
// destination, and a benchmark that races another sync measures the contention, not the driver.
func (th *TestHandler) TestPerformance(t *testing.T) {
	th.validate(t)
	ctx := t.Context()

	// Registered after the working directory's own cleanup, so it runs first and the files still exist.
	if th.debugDir = os.Getenv(DebugDirEnv); th.debugDir != "" {
		t.Cleanup(func() { th.saveDebugFiles(t) })
	}

	// The CDC configuration a previous run left behind (a slot holding its own WAL, a binlog
	// position) is what the next backfill would have to read past, so start from a clean one.
	if th.Driver == string(constants.Postgres) || th.Driver == string(constants.MySQL) {
		th.ExecuteQuery(ctx, t, th.TestConfig, "reset_cdc_config")
		t.Log("CDC config reset completed")
	}

	if passed := t.Run("Backfill", func(t *testing.T) {
		if err := th.runBackfill(ctx, t); err != nil {
			t.Fatalf("backfill benchmark failed: %s", err)
		}
	}); !passed {
		t.Log("stopping after the backfill phase failed; the CDC phase reads the state it did not write")
		return
	}

	if len(th.CDCStreams) == 0 {
		return
	}
	t.Run("CDC", func(t *testing.T) {
		if err := th.runCDC(ctx, t); err != nil {
			t.Fatalf("cdc benchmark failed: %s", err)
		}
	})
}

// runBackfill measures a full read of BackfillStreams.
func (th *TestHandler) runBackfill(ctx context.Context, t *testing.T) error {
	if err := th.discoverStreams(ctx, th.BackfillStreams); err != nil {
		return err
	}

	// MySQL derives its chunk plan from InnoDB statistics, which drift between runs; seed the
	// committed plan instead so every benchmark measures the same split.
	usePreChunkedState := th.Driver == string(constants.MySQL)
	if usePreChunkedState {
		if err := testutils.CopyFile(th.GetFilePath("performance_state.json"), th.GetFilePath("state.json")); err != nil {
			return fmt.Errorf("failed to seed the pre-chunked state: %s", err)
		}
	}

	defer testutils.TrackPhaseTiming(t, th.Driver, "backfill sync")()
	if out, err := th.timedSync(ctx, t, "backfill", usePreChunkedState); err != nil {
		return fmt.Errorf("backfill sync failed: %s\n%s", err, out)
	}

	return th.recordRPS(t, true)
}

// runCDC measures a read of the changes bulk_cdc_data_insert leaves behind. The stateless sync
// before it is what puts the driver's CDC cursor ahead of them.
func (th *TestHandler) runCDC(ctx context.Context, t *testing.T) error {
	th.ExecuteQuery(ctx, t, th.TestConfig, "setup_cdc")

	if err := th.discoverStreams(ctx, th.CDCStreams); err != nil {
		return err
	}

	if code, out, err := th.runOlake(ctx, testutils.SyncArgs(th.TestConfig, false, icebergDestinationFile, th.destinationPrefix()...)...); err != nil || code != 0 {
		return fmt.Errorf("failed to write the initial CDC state: %s\n%s", err, out)
	}

	th.ExecuteQuery(ctx, t, th.TestConfig, "bulk_cdc_data_insert")

	defer testutils.TrackPhaseTiming(t, th.Driver, "cdc sync")()
	if out, err := th.timedSync(ctx, t, "cdc", true); err != nil {
		return fmt.Errorf("cdc sync failed: %s\n%s", err, out)
	}

	return th.recordRPS(t, false)
}

// discoverStreams runs discover and selects the streams the phase measures, so the benchmark reads
// the same catalog a deployed sync would build for itself.
func (th *TestHandler) discoverStreams(ctx context.Context, streams []string) error {
	code, out, err := th.runOlake(ctx, testutils.DiscoverArgs(th.destinationPrefix()...)...)
	if err != nil || code != 0 {
		return fmt.Errorf("discover failed: %s\n%s", err, out)
	}
	selections := make([]testutils.StreamSelection, 0, len(streams))
	for _, name := range streams {
		selections = append(selections, testutils.StreamSelection{Name: name})
	}
	if err := testutils.UpdateSelectedStreams(th.TestConfig, th.Namespace, selections); err != nil {
		return fmt.Errorf("failed to select %s: %s", strings.Join(streams, ", "), err)
	}
	return nil
}

// destinationPrefix names the destination database every phase writes into.
func (th *TestHandler) destinationPrefix() []string {
	return []string{"--destination-database-prefix", fmt.Sprintf("performance_%s", th.Driver)}
}

// runOlake runs the driver image with host networking so the benchmark reaches the external
// instances directly, exactly as a deployed sync would. A run still going after SyncTimeout is
// killed and reported as a failure.
func (th *TestHandler) runOlake(ctx context.Context, olakeArgs ...string) (int, []byte, error) {
	name := fmt.Sprintf("olake-perf-%s", th.Driver)
	_ = exec.Command("docker", "rm", "-f", name).Run()

	runCtx, cancel := context.WithTimeout(ctx, testutils.SyncTimeout)
	defer cancel()

	args := testutils.DockerRunArgs(th.TestConfig, []string{"--network", "host", "--name", name}, olakeArgs)
	out, err := exec.CommandContext(runCtx, "docker", args...).CombinedOutput()
	if runCtx.Err() == context.DeadlineExceeded {
		_ = exec.Command("docker", "kill", name).Run()
		return -1, out, fmt.Errorf("olake %s of driver %s timed out after %s", olakeArgs[0], th.Driver, testutils.SyncTimeout)
	}
	return testutils.DockerExitResult(out, err, olakeArgs[0])
}

// timedSync runs a sync bounded by SyncTimeout. Hitting the window is expected -- this is a bounded
// throughput measurement, not a completeness one -- so the still-running container is stopped and
// whatever it managed reads out of stats.json. The previous sync's stats.json is removed first: a
// sync writes it only on its stats ticker, so one that never reports would otherwise be credited
// with the last phase's rate.
func (th *TestHandler) timedSync(ctx context.Context, t *testing.T, phase string, useState bool) ([]byte, error) {
	// Named, so a sync that outlives its window can be stopped rather than hunted for.
	name := fmt.Sprintf("olake-perf-%s", th.Driver)
	_ = exec.Command("docker", "rm", "-f", name).Run() // drop any stale container from a previous run
	_ = os.Remove(th.GetFilePath("stats.json"))

	timedCtx, cancel := context.WithTimeout(ctx, testutils.SyncTimeout)
	defer cancel()

	if th.debugDir != "" {
		var sampler sync.WaitGroup
		sampler.Go(func() { th.sampleStats(timedCtx, t, phase) })
		// Runs before cancel, so the sampler is stopped and done before timedSync returns.
		defer sampler.Wait()
		defer cancel()
	}

	olakeArgs := testutils.SyncArgs(th.TestConfig, useState, icebergDestinationFile, th.destinationPrefix()...)
	args := testutils.DockerRunArgs(th.TestConfig, []string{"--network", "host", "--name", name}, olakeArgs)
	out, err := exec.CommandContext(timedCtx, "docker", args...).CombinedOutput()
	logChunkStarts(t, phase, out)
	if timedCtx.Err() == context.DeadlineExceeded {
		_ = exec.Command("docker", "kill", name).Run()
		if _, statErr := os.Stat(th.GetFilePath("stats.json")); statErr != nil {
			return out, fmt.Errorf("sync of driver %s was killed after %s without reporting any stats", th.Driver, testutils.SyncTimeout)
		}
		return out, nil
	}

	code, out, err := testutils.DockerExitResult(out, err, "sync")
	if err != nil {
		return out, err
	}
	if code != 0 {
		return out, testutils.RenderOlakeFailure(code, nil, nil)
	}
	return out, nil
}

// chunkStartPattern matches the line a backfill thread logs when it starts a chunk, and captures the stream.
var chunkStartPattern = regexp.MustCompile(`created writer for chunk .* of stream (\S+)`)

// logChunkStarts logs how many chunks each stream started during the phase. Streams share one pool
// of connections, so a stream that started no chunks was locked out of the pool for the whole window.
func logChunkStarts(t *testing.T, phase string, out []byte) {
	started := map[string]int{}
	for _, match := range chunkStartPattern.FindAllSubmatch(out, -1) {
		started[string(match[1])]++
	}
	if len(started) == 0 {
		return
	}
	streams := slices.Sorted(maps.Keys(started))
	parts := make([]string, 0, len(streams))
	for _, stream := range streams {
		parts = append(parts, fmt.Sprintf("%s=%d", stream, started[stream]))
	}
	t.Logf("%s chunks started per stream: %s", phase, strings.Join(parts, ", "))
}

// sampleStats appends the sync's stats.json to stats_<phase>.jsonl every statsSampleInterval until
// ctx ends. The reported rate is an average since the sync started, so the samples show whether a
// slow run was slow from the start or slowed down during the window.
func (th *TestHandler) sampleStats(ctx context.Context, t *testing.T, phase string) {
	samplesPath := th.GetFilePath(fmt.Sprintf("stats_%s.jsonl", phase))
	ticker := time.NewTicker(statsSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats, err := os.ReadFile(th.GetFilePath("stats.json"))
			if err != nil {
				continue // the sync has not reported yet
			}
			line := fmt.Sprintf("{\"at\":%q,\"stats\":%s}\n", time.Now().UTC().Format(time.RFC3339), bytes.TrimSpace(stats))
			if err := appendFile(samplesPath, line); err != nil {
				t.Logf("failed to record a %s stats sample: %s", phase, err)
				return
			}
		}
	}
}

// appendFile appends line to the file at path, creating it if needed.
func appendFile(path, line string) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.WriteString(line); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

// saveDebugFiles copies the parts of the working directory that are safe to publish into
// debugDir/<driver>: the olake logs, the stats samples, the state and the catalog. The source and
// destination configs stay behind, because they hold credentials and the artifact is public.
func (th *TestHandler) saveDebugFiles(t *testing.T) {
	target := filepath.Join(th.debugDir, th.Driver)
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Logf("failed to create debug dir %s: %s", target, err)
		return
	}
	if err := os.CopyFS(filepath.Join(target, "logs"), os.DirFS(th.GetFilePath("logs"))); err != nil {
		t.Logf("failed to copy the olake logs: %s", err)
	}
	samples, _ := filepath.Glob(th.GetFilePath("stats_*.jsonl"))
	files := append(samples, th.GetFilePath("state.json"), th.GetFilePath(testutils.AvailableStreamsFile), th.GetFilePath(testutils.SelectedStreamsFile))
	for _, file := range files {
		if _, err := os.Stat(file); err != nil {
			continue
		}
		if err := testutils.CopyFile(file, filepath.Join(target, filepath.Base(file))); err != nil {
			t.Logf("failed to copy %s: %s", filepath.Base(file), err)
		}
	}
	t.Logf("debug output saved to %s", target)
}

// recordRPS asserts the rate the phase just wrote to stats.json against the driver's history, then
// appends it. A driver with no history yet passes and seeds it, which is how a new one is onboarded.
func (th *TestHandler) recordRPS(t *testing.T, isBackfill bool) error {
	rps, err := th.syncedRPS()
	if err != nil {
		return err
	}

	benchmarks, err := loadBenchmarks(th.GetFixturePath("benchmarks.json"))
	if err != nil {
		return err
	}
	averageRPS, observations := benchmarks.stats(isBackfill)
	mode := testutils.Ternary(isBackfill, "backfill", "cdc").(string)
	t.Logf("%s %s: currentRPS %.2f, averageRPS %.2f, observations %d", th.Driver, mode, rps, averageRPS, observations)

	if observations == 0 {
		t.Logf("no benchmarks recorded for %s %s yet, seeding the history with this run", th.Driver, mode)
	} else {
		require.GreaterOrEqualf(t, rps, BenchmarkThreshold*averageRPS,
			"%s %s performance below benchmark: %.2f rps against an average of %.2f", th.Driver, mode, rps, averageRPS)
	}

	return benchmarks.record(isBackfill, rps)
}

// syncedRPS reads the rate the last sync reported, which it writes to stats.json as "<rps> rps".
func (th *TestHandler) syncedRPS() (float64, error) {
	var stats SyncSpeed
	if err := testutils.UnmarshalFile(th.GetFilePath("stats.json"), &stats, false); err != nil {
		return 0, err
	}
	rps, err := testutils.ParseFloat64(strings.Split(stats.Speed, " ")[0])
	if err != nil {
		return 0, fmt.Errorf("failed to read the RPS out of %q: %s", stats.Speed, err)
	}
	return rps, nil
}

// SyncSpeed is the shape of the stats.json a sync writes; its Speed reads "<rps> rps".
type SyncSpeed struct {
	Speed string `json:"Speed"`
}

// history stores the RPS values and the last updated time for a given mode.
type history struct {
	RPS       []float64 `json:"rps"`
	UpdatedAt time.Time `json:"updated_at"`
}

// benchmarkStore stores the benchmark RPS history for backfill and CDC modes.
type benchmarkStore struct {
	Backfill history `json:"backfill"`
	CDC      history `json:"cdc"`
	FilePath string  `json:"-"`
}

// initializes the benchmark store with the given path and loads the stored benchmarks data from the file.
func loadBenchmarks(path string) (*benchmarkStore, error) {
	store := &benchmarkStore{
		Backfill: history{
			RPS:       make([]float64, 0, maxRPSHistorySize),
			UpdatedAt: time.Now().UTC(),
		},
		CDC: history{
			RPS:       make([]float64, 0, maxRPSHistorySize),
			UpdatedAt: time.Now().UTC(),
		},
		FilePath: path,
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

// load loads the stored benchmarks data from the file.
func (s *benchmarkStore) load() error {
	if err := testutils.UnmarshalFile(s.FilePath, s, false); err != nil {
		if _, statErr := os.Stat(s.FilePath); os.IsNotExist(statErr) {
			// Missing file is acceptable, it will be created when the first RPS is recorded.
			return nil
		}
		return fmt.Errorf("failed to load rps benchmarks from file %s: %s", s.FilePath, err)
	}

	return nil
}

// record records a new benchmark RPS value for the given driver and mode, and persists it to the file.
func (s *benchmarkStore) record(isBackfill bool, rps float64) error {
	rpsValues := testutils.Ternary(isBackfill, s.Backfill.RPS, s.CDC.RPS).([]float64)

	rpsValues = append(rpsValues, rps)

	// Truncate history to maintain a rolling window of the last maxRPSHistorySize values.
	if len(rpsValues) > maxRPSHistorySize {
		rpsValues = rpsValues[1:]
	}

	if isBackfill {
		s.Backfill.RPS = rpsValues
		s.Backfill.UpdatedAt = time.Now().UTC()
	} else {
		s.CDC.RPS = rpsValues
		s.CDC.UpdatedAt = time.Now().UTC()
	}

	return testutils.FileLoggerWithPath(s, s.FilePath)
}

// stats returns the average RPS and count of past RPS values for the given driver and mode.
// The count cannot exceed maxRPSHistorySize.
func (s *benchmarkStore) stats(isBackfill bool) (averageRPS float64, observations int) {
	rpsValues := testutils.Ternary(isBackfill, s.Backfill.RPS, s.CDC.RPS).([]float64)

	if len(rpsValues) == 0 {
		// No benchmarks recorded for this mode yet.
		return 0, 0
	}

	return testutils.Average(rpsValues), len(rpsValues)
}
