//go:build linux

package telemetry

import "syscall"

// filesystemID returns the type and ID of the filesystem holding path.
func filesystemID(path string) (fsType uint32, fsid uint64, ok bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, false
	}
	// Type is int64 on most platforms and int32 on 32-bit ones.
	return uint32(st.Type), uint64(uint32(st.Fsid.X__val[0]))<<32 | uint64(uint32(st.Fsid.X__val[1])), true //nolint:gosec // bit patterns, not quantities
}
