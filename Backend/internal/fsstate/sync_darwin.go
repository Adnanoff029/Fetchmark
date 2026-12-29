package fsstate

import (
	"errors"
	"os"
	"syscall"
)

// SyncFile requests a device flush after the ordinary filesystem sync on macOS.
func SyncFile(file *os.File) error {
	if err := file.Sync(); err != nil {
		return err
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var flushErr syscall.Errno
	if err := raw.Control(func(fd uintptr) {
		_, _, flushErr = syscall.Syscall(syscall.SYS_FCNTL, fd, syscall.F_FULLFSYNC, 0)
	}); err != nil {
		return err
	}
	if flushErr == 0 || errors.Is(flushErr, syscall.ENOTSUP) || errors.Is(flushErr, syscall.EINVAL) {
		return nil // The filesystem sync succeeded even when a device flush is unavailable.
	}
	return &os.PathError{Op: "full sync", Path: file.Name(), Err: flushErr}
}
