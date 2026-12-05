package memory

import (
	"context"
	"fmt"
	"math"
	"os/exec"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const (
	syncTimeout                 = 15 * time.Minute
	icebergDestinationFile      = "iceberg_s3_destination.json"
	icebergArrowDestinationFile = "iceberg_s3_destination_arrow.json"

	// maxThreads is the source's max_threads every memory limit is measured with.
	// for toast it's set to one thread to keep the memory limit more predictable.
	maxThreads = 2

	// LimitBuffer is the headroom over the peak in the limit suggested when the MinPeakShare check fails.
	LimitBuffer = 0.35
	// MinPeakShare is the share of its limit a sync's peak must exceed: at or under it the limit is too loose.
	MinPeakShare = 0.60
)

// TestHandler is one memory case: syncs of the table the driver has seeded, each in a container capped
// at a hardcoded limit.
type TestHandler struct {
	*testutils.TestConfig
	SyncMode               string
	UseArrowWriter         bool
	BackfillMemoryLimitMiB int
	ChangesMemoryLimitMiB  int
	Toast                  bool
}

// TestMemory runs all the backfill at backfill limit, and the sync with state with changes limit.
func (th *TestHandler) TestMemory(t *testing.T) {
	ctx := t.Context()

	err := testutils.EditJSONFile(th.GetFilePath("source.json"), func(source map[string]any) error {
		source["max_threads"] = testutils.Ternary(th.Toast, 1, maxThreads)
		return nil
	})
	require.NoError(t, err, "failed to set max_threads in source.json")

	code, out, err := testutils.RunOlake(ctx, t, th.TestConfig, testutils.DiscoverArgs()...)
	if err != nil || code != 0 {
		t.Fatal(testutils.RenderOlakeFailure(code, err, out))
	}
	err = th.Catalog().Edit(func(doc map[string]any) error {
		entry := testutils.SelectedStreamEntry(doc, th.Namespace, th.GetTableName())
		entry["sync_mode"] = th.SyncMode
		if th.SyncMode == "incremental" {
			entry["cursor_field"] = th.CursorField
		}
		return nil
	})
	require.NoErrorf(t, err, "failed to set sync_mode %s", th.SyncMode)

	if !t.Run("Backfill", func(t *testing.T) { th.runCappedSync(ctx, t, false, th.BackfillMemoryLimitMiB) }) {
		return
	}
	if th.SyncMode == "full_refresh" {
		return
	}

	th.ExecuteQuery(ctx, t, th.TestConfig, testutils.Ternary(th.Toast, "memory_toast_update", "memory_update").(string))
	t.Run("Changes", func(t *testing.T) { th.runCappedSync(ctx, t, true, th.ChangesMemoryLimitMiB) })
}

// runCappedSync runs one sync with --memory and --memory-swap both at limitMiB, so going over it is an OOM kill.
func (th *TestHandler) runCappedSync(ctx context.Context, t *testing.T, useState bool, limitMiB int) {
	name := th.UniqueID()

	limit := fmt.Sprintf("%dm", limitMiB)
	// --memory and --memory-swap are used to cap the container's memory usage.
	flags := []string{"--add-host", "host.docker.internal:host-gateway", "--name", name, "--rm=false", "-d",
		"--memory", limit, "--memory-swap", limit}
	destination := testutils.Ternary(th.UseArrowWriter, icebergArrowDestinationFile, icebergDestinationFile).(string)
	syncArgs := testutils.SyncArgs(th.TestConfig, useState, destination)
	// --rm=false keeps the stopped container for the reads below; removing it frees the name for the next sync.
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	out, err := exec.CommandContext(ctx, "docker", testutils.DockerRunArgs(th.TestConfig, flags, syncArgs)...).CombinedOutput()
	require.NoErrorf(t, err, "failed to start the sync container %s: %s", name, out)

	var running, oomKilled bool
	var exitCode, peakMiB int
	deadline := time.Now().Add(syncTimeout)
	for {
		peakMiB = max(peakMiB, workingSetMiB(name))
		state, err := exec.Command("docker", "inspect", "-f", "{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}", name).Output()
		require.NoErrorf(t, err, "failed to inspect the sync container %s", name)
		_, err = fmt.Sscan(string(state), &running, &oomKilled, &exitCode)
		require.NoErrorf(t, err, "failed to read the state of the sync container %s: %q", name, state)
		if !running || oomKilled || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Logged on every outcome: the peaks of many runs are what the limit and its margins are set from.
	t.Logf("sync %s peaked at %d MiB, %.1f%% of its %d MiB limit (oom killed: %t)",
		t.Name(), peakMiB, 100*float64(peakMiB)/float64(limitMiB), limitMiB, oomKilled)

	logs, err := exec.Command("docker", "logs", name).CombinedOutput()
	require.NoErrorf(t, err, "failed to read the logs of the sync container %s", name)
	require.Falsef(t, oomKilled, "sync of driver %s went over its memory limit of %d MiB: a process in the container was OOM-killed\n%s",
		th.Driver, limitMiB, logs)
	require.Falsef(t, running, "sync of driver %s did not finish within %s\n%s", th.Driver, syncTimeout, logs)
	if exitCode != 0 {
		t.Fatal(testutils.RenderOlakeFailure(exitCode, nil, logs))
	}

	require.Greaterf(t, float64(peakMiB), MinPeakShare*float64(limitMiB),
		"sync of driver %s peaked at %d MiB, at or under %.0f%% of its %d MiB limit: set the limit to %d MiB",
		th.Driver, peakMiB, MinPeakShare*100, limitMiB, int(math.Ceil(float64(peakMiB)*(1+LimitBuffer))))
}

// workingSetMiB reads the container's working set
func workingSetMiB(name string) int {
	out, err := exec.Command("docker", "exec", name, "sh", "-c",
		"cat /sys/fs/cgroup/memory.current; grep '^inactive_file ' /sys/fs/cgroup/memory.stat").Output()
	if err != nil {
		return 0
	}
	var current, inactive int64
	if _, err := fmt.Sscanf(string(out), "%d\ninactive_file %d", &current, &inactive); err != nil {
		return 0
	}
	// Drop the file cache the kernel frees before an OOM kill, and convert bytes to MiB.
	return int((current - inactive) >> 20)
}
