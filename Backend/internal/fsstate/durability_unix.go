//go:build !windows

package fsstate

import "os"

func ReplaceFile(oldPath, newPath string) error { return os.Rename(oldPath, newPath) }

func SyncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return SyncFile(dir)
}

func SyncRoot(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return SyncFile(dir)
}
