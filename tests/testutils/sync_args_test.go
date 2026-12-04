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
