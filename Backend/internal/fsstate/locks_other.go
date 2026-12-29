//go:build !darwin && !linux && !dragonfly && !freebsd && !netbsd && !openbsd && !illumos && !windows

package fsstate

import (
	"errors"
	"io"
)

func lockDirectory(string, bool) (io.Closer, error) {
	return nil, errors.New("persistent directory locking is unsupported on this platform")
}
