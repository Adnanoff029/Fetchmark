//go:build windows

package fsstate

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"
)

var (
	kernel32           = syscall.NewLazyDLL("kernel32.dll")
	lockFileEx         = kernel32.NewProc("LockFileEx")
	moveFileEx         = kernel32.NewProc("MoveFileExW")
	getDiskFreeSpaceEx = kernel32.NewProc("GetDiskFreeSpaceExW")
)

func AvailableBytes(file *os.File) (uint64, bool) {
	dir, err := longPath(filepath.Dir(file.Name()))
	if err != nil {
		return 0, false
	}
	var available uint64
	ok, _, _ := getDiskFreeSpaceEx.Call(uintptr(unsafe.Pointer(dir)), uintptr(unsafe.Pointer(&available)), 0, 0)
	return available, ok != 0
}

func lockDirectory(path string, exclusive bool) (io.Closer, error) {
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var info syscall.ByHandleFileInformation
	err = syscall.GetFileInformationByHandle(syscall.Handle(dir.Fd()), &info)
	dir.Close()
	if err != nil {
		return nil, err
	}

	// Windows byte-range locks need a file. Key the coordination file by
	// directory identity so path aliases use the same lock for this user.
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	lockDir := filepath.Join(cache, "GoDownloader", "locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		return nil, err
	}
	name := fmt.Sprintf("%08x-%08x%08x.lock", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow)
	file, err := os.OpenFile(filepath.Join(lockDir, name), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}

	const failImmediately = 1
	const exclusiveLock = 2
	flags := uintptr(failImmediately)
	if exclusive {
		flags |= exclusiveLock
	}
	var overlap syscall.Overlapped
	result, _, callErr := lockFileEx.Call(file.Fd(), flags, 0, 1, 0, uintptr(unsafe.Pointer(&overlap)))
	if result == 0 {
		file.Close()
		const lockViolation = syscall.Errno(33)
		if errors.Is(callErr, lockViolation) {
			return nil, ErrDirectoryInUse
		}
		return nil, callErr
	}
	return file, nil
}

func ReplaceFile(oldPath, newPath string) error {
	from, err := longPath(oldPath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	to, err := longPath(newPath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	const replaceExisting = 1
	const writeThrough = 8
	result, _, callErr := moveFileEx.Call(uintptr(unsafe.Pointer(from)), uintptr(unsafe.Pointer(to)), replaceExisting|writeThrough)
	if result == 0 {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: callErr}
	}
	return nil
}

func longPath(path string) (*uint16, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	switch {
	case strings.HasPrefix(abs, `\\?\`):
	case strings.HasPrefix(abs, `\\`):
		abs = `\\?\UNC\` + abs[2:]
	default:
		abs = `\\?\` + abs
	}
	return syscall.UTF16PtrFromString(abs)
}

// Windows does not use directory fsync. Snapshot replacement requests
// write-through and file data is flushed through File.Sync.
func SyncDirectory(string) error { return nil }
func SyncRoot(*os.Root) error    { return nil }
