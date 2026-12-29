package fsstate

import (
	"errors"
	"runtime"
	"syscall"
)

// IsDiskFull recognizes both POSIX and native Windows disk-full errors.
func IsDiskFull(err error) bool {
	if errors.Is(err, syscall.ENOSPC) {
		return true
	}
	if runtime.GOOS == "windows" {
		const (
			handleDiskFull = syscall.Errno(39)
			diskFull       = syscall.Errno(112)
		)
		return errors.Is(err, diskFull) || errors.Is(err, handleDiskFull)
	}
	return false
}
