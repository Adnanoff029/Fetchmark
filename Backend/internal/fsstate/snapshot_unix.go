//go:build unix

package fsstate

import (
	"errors"
	"os"
	"syscall"
)

// ProtectSnapshot restricts an already opened snapshot to the owner's
// existing read and write permissions.
func ProtectSnapshot(file *os.File, info os.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Nlink != 1 {
		return errors.New("snapshot must have exactly one link")
	}
	mode := info.Mode().Perm()
	if mode&0o177 == 0 {
		return nil
	}
	return file.Chmod(mode & 0o600)
}
