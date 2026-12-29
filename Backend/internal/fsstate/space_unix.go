//go:build linux || darwin

package fsstate

import (
	"math"
	"os"
	"syscall"
)

// AvailableBytes reports space available to the caller on the opened file's
// filesystem. A false result means the estimate is unavailable.
func AvailableBytes(file *os.File) (uint64, bool) {
	var stat syscall.Statfs_t
	if err := syscall.Fstatfs(int(file.Fd()), &stat); err != nil {
		return 0, false
	}
	size := blockSize(stat)
	if size == 0 || stat.Bavail > math.MaxUint64/size {
		return 0, false
	}
	return stat.Bavail * size, true
}
