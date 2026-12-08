package logger

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
)

// Init writes to whatever os.Stdout is when it runs, so swapping it there captures every line.
// The previous logger comes back when t ends, so later tests log as before.
func initLoggerForTest(t *testing.T, s3Mode bool) (string, func() string) {
	t.Helper()
	configFolder := t.TempDir()
	previousFolder := viper.Get(constants.ConfigFolder)
	viper.Set(constants.ConfigFolder, configFolder)
	stdoutPath := filepath.Join(t.TempDir(), "stdout.log")
	stdout, err := os.Create(stdoutPath)
	require.NoError(t, err)
	previousStdout, previousLogger := os.Stdout, logger
	os.Stdout = stdout
	Init(s3Mode)
	os.Stdout = previousStdout
	t.Cleanup(func() {
		logger = previousLogger
		viper.Set(constants.ConfigFolder, previousFolder)
		_ = stdout.Close()
	})
	return configFolder, func() string {
		data, err := os.ReadFile(stdoutPath)
		require.NoError(t, err)
		return string(data)
	}
}

func jsonLogLinesForTest(t *testing.T, output string) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		entry := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(line), &entry), "log line %q", line)
		entries = append(entries, entry)
	}
	return entries
}

func assertLoggedForTest(t *testing.T, output, wantLevel string, wantMessage any) {
	t.Helper()
	entries := jsonLogLinesForTest(t, output)
	require.Len(t, entries, 1)
	assert.Equal(t, wantLevel, entries[0]["level"])
	assert.Equal(t, wantMessage, entries[0]["message"])
}

func TestInit(t *testing.T) {
	testCases := []struct {
		name         string
		s3Mode       bool
		log          func()
		wantStdout   []map[string]any
		wantConsole  []string
		wantLogFile  []map[string]any
		wantNoLogDir bool
	}{
		{
			name:   "s3 job writes numbered json lines to stdout only",
			s3Mode: true,
			log: func() {
				Info("first")
				Warn("second")
			},
			wantStdout: []map[string]any{
				{"level": "info", "message": "first", "seq": float64(1)},
				{"level": "warn", "message": "second", "seq": float64(2)},
			},
			wantNoLogDir: true,
		},
		{
			name: "local sync writes the console and the log file",
			log: func() {
				Info("synced")
				Error("failed")
			},
			wantConsole: []string{
				"\x1b[32mINFO\x1b[0m synced",
				"\x1b[31mERROR\x1b[0m failed",
			},
			wantLogFile: []map[string]any{
				{"level": "info", "message": "synced"},
				{"level": "error", "message": "failed"},
			},
		},
		{
			name: "console colors debug and warn",
			log: func() {
				Debug("probing")
				Warn("slow")
			},
			wantConsole: []string{
				"\x1b[36mDEBUG\x1b[0m probing",
				"\x1b[33mWARN\x1b[0m slow",
			},
			wantLogFile: []map[string]any{
				{"level": "debug", "message": "probing"},
				{"level": "warn", "message": "slow"},
			},
		},
		{
			name: "structured message is json on the console and in the file",
			log: func() {
				Info(map[string]any{"type": "STATE"})
			},
			wantConsole: []string{
				`{"type":"STATE"}`,
			},
			wantLogFile: []map[string]any{
				{"level": "info", "message": map[string]any{"type": "STATE"}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFolder, stdout := initLoggerForTest(t, tc.s3Mode)

			tc.log()

			if tc.wantStdout != nil {
				entries := jsonLogLinesForTest(t, stdout())
				require.Len(t, entries, len(tc.wantStdout))
				for i, want := range tc.wantStdout {
					for key, value := range want {
						assert.Equal(t, value, entries[i][key], "line %d %s", i, key)
					}
				}
			}
			for _, want := range tc.wantConsole {
				assert.Contains(t, stdout(), want)
			}
			if tc.wantNoLogDir {
				assert.NoDirExists(t, filepath.Join(configFolder, "logs"))
			}
			if tc.wantLogFile != nil {
				logFiles, err := filepath.Glob(filepath.Join(configFolder, "logs", "sync_*", "olake.log"))
				require.NoError(t, err)
				require.Len(t, logFiles, 1)
				data, err := os.ReadFile(logFiles[0])
				require.NoError(t, err)
				entries := jsonLogLinesForTest(t, string(data))
				require.Len(t, entries, len(tc.wantLogFile))
				for i, want := range tc.wantLogFile {
					for key, value := range want {
						assert.Equal(t, value, entries[i][key], "line %d %s", i, key)
					}
				}
			}
		})
	}
}

func TestInfo(t *testing.T) {
	testCases := []struct {
		name         string
		values       []any
		wantMessage  any
		wantContains []string
	}{
		{
			name:        "text is the message",
			values:      []any{"sync started"},
			wantMessage: "sync started",
		},
		{
			name:        "structured value stays a json object",
			values:      []any{map[string]any{"type": "SPEC", "spec": map[string]any{"title": "Postgres"}}},
			wantMessage: map[string]any{"type": "SPEC", "spec": map[string]any{"title": "Postgres"}},
		},
		{
			name:         "every value is written",
			values:       []any{"rows synced:", 42},
			wantContains: []string{"rows synced:", "42"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Info(tc.values...)

			if tc.wantContains == nil {
				assertLoggedForTest(t, stdout(), "info", tc.wantMessage)
				return
			}
			entries := jsonLogLinesForTest(t, stdout())
			require.Len(t, entries, 1)
			assert.Equal(t, "info", entries[0]["level"])
			message, isText := entries[0]["message"].(string)
			require.True(t, isText)
			for _, want := range tc.wantContains {
				assert.Contains(t, message, want)
			}
		})
	}
}

func TestInfof(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "synced %d rows of %s",
			args:        []any{10, "users"},
			wantMessage: "synced 10 rows of users",
		},
		{
			name:        "format without verbs",
			format:      "sync finished",
			wantMessage: "sync finished",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Infof(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "info", tc.wantMessage)
		})
	}
}

func TestDebug(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "chunk boundaries computed",
			wantMessage: "chunk boundaries computed",
		},
		{
			name:        "error prints its text",
			value:       errors.New("stats table empty"),
			wantMessage: "stats table empty",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Debug(tc.value)

			assertLoggedForTest(t, stdout(), "debug", tc.wantMessage)
		})
	}
}

func TestDebugf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "chunk %d of %d",
			args:        []any{1, 4},
			wantMessage: "chunk 1 of 4",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Debugf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "debug", tc.wantMessage)
		})
	}
}

func TestWarn(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "retrying",
			wantMessage: "retrying",
		},
		{
			name:        "error prints its text",
			value:       errors.New("connection reset"),
			wantMessage: "connection reset",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Warn(tc.value)

			assertLoggedForTest(t, stdout(), "warn", tc.wantMessage)
		})
	}
}

func TestWarnf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "retry %d of %d for %s",
			args:        []any{2, 5, "users"},
			wantMessage: "retry 2 of 5 for users",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Warnf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "warn", tc.wantMessage)
		})
	}
}

func TestError(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "writer failed",
			wantMessage: "writer failed",
		},
		{
			name:        "error prints its text",
			value:       errors.New("commit conflict"),
			wantMessage: "commit conflict",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Error(tc.value)

			assertLoggedForTest(t, stdout(), "error", tc.wantMessage)
		})
	}
}

func TestErrorf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "failed to read %s: %s",
			args:        []any{"users", errors.New("EOF")},
			wantMessage: "failed to read users: EOF",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Errorf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "error", tc.wantMessage)
		})
	}
}

func TestStatsLogger(t *testing.T) {
	testCases := []struct {
		name          string
		threads       int64
		recordsToSync int64
		syncedRecords int64
		bytesRead     int64
		wantEstimate  bool
	}{
		{
			name:          "progress with records left has an estimate",
			threads:       3,
			recordsToSync: 100,
			syncedRecords: 40,
			bytesRead:     2048,
			wantEstimate:  true,
		},
		{
			name:          "nothing synced yet has no estimate",
			threads:       1,
			recordsToSync: 100,
			syncedRecords: 0,
			bytesRead:     0,
			wantEstimate:  false,
		},
		{
			name:          "more synced than counted has no estimate",
			threads:       1,
			recordsToSync: 10,
			syncedRecords: 40,
			bytesRead:     512,
			wantEstimate:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFolder, stdout := initLoggerForTest(t, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			StatsLogger(ctx, func() (int64, int64, int64, int64) {
				return tc.threads, tc.recordsToSync, tc.syncedRecords, tc.bytesRead
			})

			var stats map[string]any
			require.Eventually(t, func() bool {
				data, err := os.ReadFile(filepath.Join(configFolder, "stats.json"))
				return err == nil && json.Unmarshal(data, &stats) == nil
			}, 10*time.Second, 20*time.Millisecond)
			cancel()
			require.Eventually(t, func() bool {
				return strings.Contains(stdout(), "Monitoring stopped")
			}, 5*time.Second, 20*time.Millisecond)

			assert.Equal(t, float64(tc.threads), stats["Writer Threads"])
			assert.Equal(t, float64(tc.syncedRecords), stats["Synced Records"])
			assert.Equal(t, float64(tc.bytesRead), stats["Bytes Read"])
			assert.Regexp(t, `^\d+\.\d{2} rps$`, stats["Speed"])
			assert.Regexp(t, `^\d+\.\d{2}$`, stats["Seconds Elapsed"])
			if tc.wantEstimate {
				assert.Regexp(t, `^\d+\.\d{2} s$`, stats["Estimated Remaining Time"])
			} else {
				assert.Equal(t, "Not Determined", stats["Estimated Remaining Time"])
			}
		})
	}
}

func TestSetupAndStartProcess(t *testing.T) {
	testCases := []struct {
		name            string
		command         []string
		wantErr         string
		wantErrContains string
	}{
		{
			name:    "ready line on stdout",
			command: []string{"sh", "-c", "echo 'Server started on port 50051'; exec sleep 30"},
		},
		{
			name:    "ready line on stderr",
			command: []string{"sh", "-c", "echo 'INFO server started on port 50051' >&2; exec sleep 30"},
		},
		{
			name:    "exit before ready names the status and the first stderr line",
			command: []string{"sh", "-c", "echo 'loading catalog'; echo 'Error: catalog unreachable' >&2; sleep 1; exit 3"},
			wantErr: "failed to start iceberg writer: iceberg-writer exited before ready: exit status 3: Error: catalog unreachable",
		},
		{
			name:    "clean exit before ready",
			command: []string{"sh", "-c", "exit 0"},
			wantErr: "failed to start iceberg writer: iceberg-writer exited before ready",
		},
		{
			name:            "binary that cannot start",
			command:         []string{filepath.Join(t.TempDir(), "olake-iceberg-java-writer")},
			wantErrContains: "failed to start process: fork/exec",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(tc.command[0], tc.command[1:]...)
			t.Cleanup(func() {
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
			})

			err := SetupAndStartProcess("iceberg-writer", cmd)

			switch {
			case tc.wantErr != "":
				assert.EqualError(t, err, tc.wantErr)
			case tc.wantErrContains != "":
				assert.ErrorContains(t, err, tc.wantErrContains)
			default:
				require.NoError(t, err)
			}
		})
	}
}
