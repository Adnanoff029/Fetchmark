// Package fsstate handles filesystem ownership and durable namespace changes.
package fsstate

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
)

// ErrDirectoryInUse indicates another backend owns an overlapping directory.
var ErrDirectoryInUse = errors.New("data directory is already in use by a backend")

// DirectoryLocks holds advisory locks until Close or process exit.
type DirectoryLocks struct {
	handles []io.Closer
}

// LockDirectories takes exclusive locks on the requested canonical directories
// and shared locks on their ancestors. This also rejects overlapping subtrees
// while allowing unrelated sibling directories to be used simultaneously.
func LockDirectories(paths ...string) (*DirectoryLocks, error) {
	modes := make(map[string]bool)
	for _, path := range paths {
		modes[path] = true
		for current := path; ; {
			parent := filepath.Dir(current)
			if parent == current {
				break
			}
			if _, exists := modes[parent]; !exists {
				modes[parent] = false
			}
			current = parent
		}
	}

	dirs := make([]string, 0, len(modes))
	for dir := range modes {
		if !exclusivelyCovered(dir, modes) {
			dirs = append(dirs, dir)
		}
	}
	slices.Sort(dirs)

	locks := &DirectoryLocks{}
	for _, dir := range dirs {
		handle, err := lockDirectory(dir, modes[dir])
		if err != nil {
			return nil, errors.Join(fmt.Errorf("lock %q: %w", dir, err), locks.Close())
		}
		locks.handles = append(locks.handles, handle)
	}
	return locks, nil
}

func exclusivelyCovered(dir string, modes map[string]bool) bool {
	for parent := filepath.Dir(dir); parent != dir; parent = filepath.Dir(dir) {
		if modes[parent] {
			return true
		}
		dir = parent
	}
	return false
}

func (locks *DirectoryLocks) Close() error {
	var err error
	for i := len(locks.handles) - 1; i >= 0; i-- {
		err = errors.Join(err, locks.handles[i].Close())
	}
	locks.handles = nil
	return err
}
