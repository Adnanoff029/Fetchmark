//go:build darwin || linux || dragonfly || freebsd || netbsd || openbsd || illumos

package fsstate

import (
	"errors"
	"io"
	"os"
	"syscall"
)

func lockDirectory(path string, exclusive bool) (io.Closer, error) {
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	mode := syscall.LOCK_SH
	if exclusive {
		mode = syscall.LOCK_EX
	}
	for {
		err = syscall.Flock(int(dir.Fd()), mode|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		dir.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrDirectoryInUse
		}
		return nil, err
	}
	return dir, nil
}
