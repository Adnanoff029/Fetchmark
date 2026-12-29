package fsstate

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLockDirectoriesAllowsSiblingsAndRejectsSubtreeOverlap(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(root, "first")
	second := filepath.Join(root, "second")
	nested := filepath.Join(first, "nested")
	for _, dir := range []string{nested, second} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := LockDirectories(first, nested)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	sibling, err := LockDirectories(second)
	if err != nil {
		t.Fatalf("sibling directory could not be locked: %v", err)
	}
	defer sibling.Close()
	for _, dir := range []string{first, nested, root} {
		locks, err := LockDirectories(dir)
		if locks != nil {
			locks.Close()
		}
		if !errors.Is(err, ErrDirectoryInUse) {
			t.Errorf("lock %q returned %v, want ErrDirectoryInUse", dir, err)
		}
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := LockDirectories(nested)
	if err != nil {
		t.Fatalf("released directory could not be locked: %v", err)
	}
	defer again.Close()
}
