package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
)

const (
	temporarySnapshotPrefix = ".snapshot-"
	temporarySnapshotSuffix = ".tmp"
)

// IsTemporarySnapshotFilename reports whether a base name matches the store's temporary files.
func IsTemporarySnapshotFilename(name string) bool {
	return strings.HasPrefix(name, temporarySnapshotPrefix) && strings.HasSuffix(name, temporarySnapshotSuffix)
}

// CommittedError indicates that replacement is visible but its directory sync
// failed. Callers must preserve any files needed by either snapshot version.
type CommittedError struct{ Err error }

func (e *CommittedError) Error() string {
	return "snapshot replaced but directory sync failed: " + e.Err.Error()
}
func (e *CommittedError) Unwrap() error { return e.Err }

// WasReplaced reports whether a failed save had already replaced the snapshot.
func WasReplaced(err error) bool {
	var committed *CommittedError
	return errors.As(err, &committed)
}

// Save writes the snapshot to a temporary file before replacing path.
func Save(path string, snapshot Snapshot) error {
	return save(path, snapshot, fsstate.SyncDirectory)
}

func save(path string, snapshot Snapshot, syncDirectory func(string) error) error {
	if snapshot.Version != SnapshotVersion {
		return fmt.Errorf("unsupported snapshot version %d", snapshot.Version)
	}

	tempFile, err := os.CreateTemp(filepath.Dir(path), temporarySnapshotPrefix+"*"+temporarySnapshotSuffix)
	if err != nil {
		return fmt.Errorf("create temporary snapshot: %w", err)
	}
	tempPath := tempFile.Name()
	defer os.Remove(tempPath)
	defer tempFile.Close()

	info, err := tempFile.Stat()
	if err != nil {
		return fmt.Errorf("inspect temporary snapshot: %w", err)
	}
	if err := fsstate.ProtectSnapshot(tempFile, info); err != nil {
		return fmt.Errorf("protect temporary snapshot: %w", err)
	}
	if err := json.NewEncoder(tempFile).Encode(snapshot); err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}
	if err := fsstate.SyncFile(tempFile); err != nil {
		return fmt.Errorf("sync temporary snapshot: %w", err)
	}
	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close temporary snapshot: %w", err)
	}
	if err := fsstate.ReplaceFile(tempPath, path); err != nil {
		return fmt.Errorf("replace snapshot: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return &CommittedError{Err: err}
	}
	return nil
}
