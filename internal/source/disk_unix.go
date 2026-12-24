//go:build !windows

package source

import (
	"fmt"
	"syscall"
)

func diskSpaceStats(dir string) (freeBytes, totalBytes uint64, err error) {
	if dir == "" {
		return 0, 0, fmt.Errorf("empty directory path")
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	if st.Bsize <= 0 {
		return 0, 0, fmt.Errorf("invalid filesystem block size %d", st.Bsize)
	}
	bsize := uint64(st.Bsize)
	return uint64(st.Bavail) * bsize, uint64(st.Blocks) * bsize, nil
}
