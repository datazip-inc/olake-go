//go:build !linux

package telemetry

// filesystemID has no trusted filesystem ID to give outside Linux.
func filesystemID(string) (fsType uint32, fsid uint64, ok bool) {
	return 0, 0, false
}
