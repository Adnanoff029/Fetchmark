package store

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestSaveReplacesSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	first := Snapshot{Version: SnapshotVersion}
	if err := Save(path, first); err != nil {
		t.Fatal(err)
	}
	want := Snapshot{
		Version: SnapshotVersion,
		Jobs: []JobRecord{
			{ID: "first", Status: model.StatusQueued},
			{ID: "second", Status: model.StatusQueued},
		},
		Queue: []string{"second", "first"},
	}
	if err := Save(path, want); err != nil {
		t.Fatal(err)
	}

	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded snapshot = %+v, want %+v", got, want)
	}
}

func TestSnapshotKeepsURLPrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), SnapshotFilename)
	want := Snapshot{
		Version: SnapshotVersion,
		Jobs: []JobRecord{{
			ID: "job", Status: model.StatusPaused, SourceURL: "https://example.com/file?token=private",
			Checkpoint: &CheckpointRecord{ResponseURL: "https://example.com/next?key=private"},
		}},
	}
	if err := Save(path, want); err != nil {
		t.Fatal(err)
	}
	checkPrivate := func() {
		t.Helper()
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o077 != 0 {
			t.Errorf("snapshot permissions = %o, want owner only", info.Mode().Perm())
		}
	}
	if runtime.GOOS != "windows" {
		checkPrivate()
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("loading changed the saved URLs")
	}
	if runtime.GOOS != "windows" {
		checkPrivate()
	}
}

func TestLoadDoesNotChangeLinkedFiles(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "other")
	if err := os.WriteFile(target, []byte(`{"version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, link := range []func(string, string) error{os.Symlink, os.Link} {
		path := filepath.Join(t.TempDir(), SnapshotFilename)
		if err := link(target, path); err != nil {
			t.Skipf("link unavailable: %v", err)
		}
		if _, err := Load(path); err == nil {
			t.Error("accepted a linked snapshot")
		}
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o644 {
			t.Error("loading changed the target file's permissions")
		}
	}
}

func TestSaveEncodingFailurePreservesSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "jobs.json")
	want := Snapshot{Version: SnapshotVersion}
	if err := Save(path, want); err != nil {
		t.Fatal(err)
	}
	bad := Snapshot{
		Version: SnapshotVersion,
		Jobs:    []JobRecord{{CreatedAt: time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)}},
	}
	if err := Save(path, bad); err == nil {
		t.Fatal("Save accepted a timestamp that JSON cannot encode")
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded snapshot = %+v, want %+v", got, want)
	}
	checkSnapshotTempFiles(t, dir)
}

func TestSaveRenameFailureReturnsError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "jobs.json")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}

	err := Save(path, Snapshot{Version: SnapshotVersion})
	var renameErr *os.LinkError
	if !errors.As(err, &renameErr) {
		t.Fatalf("Save error = %v, want a wrapped rename error", err)
	}
	checkSnapshotTempFiles(t, dir)
}

func TestSaveReportsVisibleReplacementWhenDirectorySyncFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "jobs.json")
	if err := Save(path, Snapshot{Version: SnapshotVersion}); err != nil {
		t.Fatal(err)
	}
	want := Snapshot{Version: SnapshotVersion, Jobs: []JobRecord{{ID: "saved", Status: model.StatusPaused}}}
	syncFailure := errors.New("directory sync failed")
	err := save(path, want, func(parent string) error {
		if parent != dir {
			t.Errorf("directory sync path = %q, want %q", parent, dir)
		}
		return syncFailure
	})
	if !WasReplaced(err) || !errors.Is(err, syncFailure) {
		t.Fatalf("save error = %v, want a wrapped directory sync error after replacement", err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("visible snapshot = %+v, want %+v", got, want)
	}
	checkSnapshotTempFiles(t, dir)
}

func checkSnapshotTempFiles(t *testing.T, dir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, ".snapshot-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("temporary snapshots left behind: %v", matches)
	}
}
