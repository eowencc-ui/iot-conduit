//go:build windows

package source

import (
	"fmt"
	"syscall"
	"unsafe"
)

var (
	modKernel32Disk         = syscall.NewLazyDLL("kernel32.dll")
	procGetDiskFreeSpaceExW = modKernel32Disk.NewProc("GetDiskFreeSpaceExW")
)

func diskSpaceStats(dir string) (freeBytes, totalBytes uint64, err error) {
	if dir == "" {
		return 0, 0, fmt.Errorf("empty directory path")
	}
	ptr, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	var freeAvail, total, totalFree uint64
	r1, _, callErr := procGetDiskFreeSpaceExW.Call(
		uintptr(unsafe.Pointer(ptr)),
		uintptr(unsafe.Pointer(&freeAvail)),
		uintptr(unsafe.Pointer(&total)),
		uintptr(unsafe.Pointer(&totalFree)),
	)
	if r1 == 0 {
		if callErr != nil && callErr != syscall.Errno(0) {
			return 0, 0, callErr
		}
		return 0, 0, fmt.Errorf("GetDiskFreeSpaceExW failed for %s", dir)
	}
	return freeAvail, total, nil
}
