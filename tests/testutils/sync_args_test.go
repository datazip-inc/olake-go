package testutils

import (
	"slices"
	"testing"
)

func TestSyncArgsDestinationBufferSize(t *testing.T) {
	const flag = "--destination-buffer-size"

	// Unset: no flag, olake keeps its default.
	if args := SyncArgs(&TestConfig{}, false, "destination.json"); slices.Contains(args, flag) {
		t.Fatalf("unset size passed %s: %v", flag, args)
	}

	// Set: the flag and its value are passed once, for every sync of the config.
	cfg := &TestConfig{}
	WithDestinationBufferSize(50)(cfg)
	args := SyncArgs(cfg, true, "destination.json", "--destination-database-prefix", "p")
	i := slices.Index(args, flag)
	if i < 0 || i+1 >= len(args) || args[i+1] != "50" {
		t.Fatalf("size 50 not passed as %s 50: %v", flag, args)
	}
	if slices.Index(args[i+1:], flag) >= 0 {
		t.Fatalf("%s passed twice: %v", flag, args)
	}

	// Zero or negative leaves the default.
	WithDestinationBufferSize(-1)(cfg)
	if args := SyncArgs(cfg, false, "destination.json"); slices.Contains(args, flag) {
		t.Fatalf("negative size passed %s: %v", flag, args)
	}
}

func TestSyncArgsBackfillChunkSize(t *testing.T) {
	const flag = "--backfill-chunk-size-mb"

	// Unset: no flag, olake keeps its default.
	if args := SyncArgs(&TestConfig{}, false, "destination.json"); slices.Contains(args, flag) {
		t.Fatalf("unset size passed %s: %v", flag, args)
	}

	// Set: the flag and its value are passed once.
	cfg := &TestConfig{}
	WithBackfillChunkSizeMB(1)(cfg)
	args := SyncArgs(cfg, true, "destination.json", "--destination-database-prefix", "p")
	i := slices.Index(args, flag)
	if i < 0 || i+1 >= len(args) || args[i+1] != "1" {
		t.Fatalf("size 1 not passed as %s 1: %v", flag, args)
	}
	if slices.Index(args[i+1:], flag) >= 0 {
		t.Fatalf("%s passed twice: %v", flag, args)
	}

	// Zero or negative leaves the default.
	for _, size := range []int64{0, -1} {
		WithBackfillChunkSizeMB(size)(cfg)
		if args := SyncArgs(cfg, false, "destination.json"); slices.Contains(args, flag) {
			t.Fatalf("size %d passed %s: %v", size, flag, args)
		}
	}
}

func TestClearArgs(t *testing.T) {
	args := ClearArgs(&TestConfig{}, "destination.json", "--destination-database-prefix", "p")
	if len(args) == 0 || args[0] != "clear-destination" {
		t.Fatalf("clear does not run the clear-destination command: %v", args)
	}
	for _, want := range []string{"--destination", ContainerPath("destination.json"), "--state", ContainerPath("state.json"), "--destination-database-prefix", "p"} {
		if !slices.Contains(args, want) {
			t.Fatalf("clear args lack %q: %v", want, args)
		}
	}
}
