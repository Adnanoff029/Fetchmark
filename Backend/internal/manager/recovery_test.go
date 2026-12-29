package manager

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestNewManagerFromSnapshotRestoresFIFO(t *testing.T) {
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{
			{ID: "a", Status: model.StatusQueued},
			{ID: "b", Status: model.StatusQueued},
			{ID: "interrupted", Status: model.StatusDownloading},
			{ID: "finished", Status: model.StatusCompleted},
		},
		Queue: []string{"b", "a"},
	}
	manager, err := NewManagerFromSnapshot(1, nil, t.TempDir(), time.Second, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Shutdown()

	snapshot.Queue[0] = "changed"
	if !slices.Equal(manager.queue, []string{"b", "a"}) {
		t.Errorf("queue = %v, want [b a]", manager.queue)
	}
	for id, want := range map[string]model.Status{
		"a":           model.StatusQueued,
		"b":           model.StatusQueued,
		"interrupted": model.StatusPaused,
		"finished":    model.StatusCompleted,
	} {
		state := manager.registry[id]
		if state == nil {
			t.Errorf("job %q is missing from the registry", id)
			continue
		}
		if got := state.Snapshot().Status; got != want {
			t.Errorf("job %q status = %q, want %q", id, got, want)
		}
	}
}

func TestNewManagerFromSnapshotRejectsInvalidQueue(t *testing.T) {
	snapshot := store.Snapshot{Version: store.SnapshotVersion, Queue: []string{"missing"}}
	manager, err := NewManagerFromSnapshot(1, nil, t.TempDir(), time.Second, snapshot)
	if manager != nil || err == nil || !strings.Contains(err.Error(), `unknown job "missing"`) {
		t.Fatalf("got manager %v and error %v, want an invalid queue error", manager, err)
	}
}

func TestNewManagerFromSnapshotReportsMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	snapshot := store.Snapshot{Version: store.SnapshotVersion}
	manager, err := NewManagerFromSnapshot(1, nil, dir, time.Second, snapshot)
	if manager != nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got manager %v and error %v, want a missing directory error", manager, err)
	}
}

func TestRestoreJobs(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	queued := store.CheckpointRecord{PartialPath: ".download-queued.part", WrittenBytes: 2}
	active := store.CheckpointRecord{
		PartialPath:  ".download-active.part",
		WrittenBytes: 3,
		TotalBytes:   12,
		TotalKnown:   true,
		IfRange:      `"v1"`,
		ResponseURL:  "https://example.com/active",
	}
	if err := os.WriteFile(filepath.Join(dir, queued.PartialPath), []byte("ab"), 0o600); err != nil {
		t.Fatal(err)
	}
	activePartial := filepath.Join(dir, active.PartialPath)
	if err := os.WriteFile(activePartial, []byte("abcTAIL"), 0o600); err != nil {
		t.Fatal(err)
	}
	const shortPartial = ".download-short.part"
	if err := os.WriteFile(filepath.Join(dir, shortPartial), []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}

	createdAt := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	updatedAt := createdAt.Add(time.Second)
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Queue:   []string{"queued"},
		Jobs: []store.JobRecord{
			{ID: "queued", Destination: "queued.bin", Status: model.StatusQueued, Checkpoint: &queued},
			{
				ID: "active", SourceURL: active.ResponseURL, Destination: "active.bin",
				Status: model.StatusDownloading, CreatedAt: createdAt, UpdatedAt: updatedAt, Checkpoint: &active,
			},
			{
				ID: "pausing", Destination: "pausing.bin", Status: model.StatusPausing,
				Checkpoint: &store.CheckpointRecord{PartialPath: ".download-missing.part", WrittenBytes: 2},
			},
			{
				ID: "short", Destination: "short.bin", Status: model.StatusPaused,
				Checkpoint: &store.CheckpointRecord{PartialPath: shortPartial, WrittenBytes: 2},
			},
		},
	}
	got, err := restoreJobs(root, snapshot)
	if err != nil {
		t.Fatal(err)
	}

	queuedCheckpoint := model.ResumeCheckpoint(queued)
	activeCheckpoint := model.ResumeCheckpoint(active)
	total := active.TotalBytes
	want := []model.Download{
		{
			ID: "queued", Destination: "queued.bin", Status: model.StatusQueued,
			DownloadedBytes: 2, Checkpoint: &queuedCheckpoint,
		},
		{
			ID: "active", SourceURL: active.ResponseURL, Destination: "active.bin", Status: model.StatusPaused,
			CreatedAt: createdAt, UpdatedAt: updatedAt, DownloadedBytes: 3, TotalBytes: &total, Checkpoint: &activeCheckpoint,
		},
		{ID: "pausing", Destination: "pausing.bin", Status: model.StatusPaused},
		{ID: "short", Destination: "short.bin", Status: model.StatusPaused},
	}
	if len(got) != len(want) {
		t.Fatalf("restored %d jobs, want %d", len(got), len(want))
	}
	for i, job := range got {
		if !reflect.DeepEqual(job, want[i]) {
			t.Errorf("restored job %q = %+v, want %+v", job.ID, job, want[i])
		}
	}
	if data, err := os.ReadFile(activePartial); err != nil || string(data) != "abcTAIL" {
		t.Errorf("partial after startup recovery = %q, error = %v, want the untouched partial", data, err)
	}
}

func TestRestoreJobsReportsCheckpointErrorWithJobID(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	snapshot := store.Snapshot{Version: store.SnapshotVersion, Jobs: []store.JobRecord{
		{ID: "completed", Destination: "completed.bin", Status: model.StatusCompleted},
		{
			ID: "invalid", Destination: "../outside.bin", Status: model.StatusPaused,
			Checkpoint: &store.CheckpointRecord{PartialPath: ".download-invalid.part", WrittenBytes: 1},
		},
	}}
	got, err := restoreJobs(root, snapshot)
	if err == nil || !strings.Contains(err.Error(), `restore download "invalid"`) {
		t.Fatalf("restoreJobs error = %v, want error identifying the invalid job", err)
	}
	if got != nil {
		t.Fatalf("restoreJobs returned jobs after an error: %+v", got)
	}
}

func TestOpenPersistentManagerRecoversPendingPublication(t *testing.T) {
	const (
		partial  = ".download-pending.part"
		final    = "result.bin"
		payload  = "verified"
		conflict = "occupied"
	)
	for _, tc := range []struct {
		name        string
		alreadyLink bool
		conflict    bool
		badDigest   bool
	}{
		{name: "staged partial alone"},
		{name: "published hard link", alreadyLink: true},
		{name: "unrelated destination", conflict: true},
		{name: "corrupted staged partial", badDigest: true},
		{name: "corrupted published link", alreadyLink: true, badDigest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(t.TempDir(), "jobs.json")
			partialPath := filepath.Join(dir, partial)
			finalPath := filepath.Join(dir, final)
			if err := os.WriteFile(partialPath, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.alreadyLink {
				if err := os.Link(partialPath, finalPath); err != nil {
					t.Fatal(err)
				}
			}
			if tc.conflict {
				if err := os.WriteFile(finalPath, []byte(conflict), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			digest := model.SHA256Digest(sha256.Sum256([]byte(payload)))
			if tc.badDigest {
				digest[0] ^= 1
			}
			snapshot := store.Snapshot{
				Version: store.SnapshotVersion,
				Jobs: []store.JobRecord{{
					ID: "publishing", Destination: final, Status: model.StatusDownloading,
					ExpectedSHA256:     &digest,
					Checkpoint:         &store.CheckpointRecord{PartialPath: partial, WrittenBytes: 4},
					PendingPublication: &store.PublicationRecord{PartialPath: partial, Size: int64(len(payload))},
				}},
			}
			if err := store.Save(path, snapshot); err != nil {
				t.Fatal(err)
			}
			m, err := OpenPersistentManager(path, 1, nil, dir, time.Second, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Shutdown()

			wantStatus, wantFinal := model.StatusCompleted, payload
			if tc.conflict {
				wantStatus, wantFinal = model.StatusFailed, conflict
			}
			saved, err := store.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			job := saved.Jobs[0]
			if tc.badDigest {
				wantStatus = model.StatusFailed
			}
			pending := tc.conflict || tc.badDigest
			if job.Status != wantStatus || job.Checkpoint != nil || (job.PendingPublication != nil) != pending {
				t.Fatalf("saved recovery record = %+v, want %q and pending publication = %t", job, wantStatus, pending)
			}
			restored := m.registry[job.ID].Snapshot()
			if restored.Status != wantStatus || restored.ExpectedSHA256 == nil || *restored.ExpectedSHA256 != digest {
				t.Errorf("manager job = %+v, want status %q and saved digest", restored, wantStatus)
			}
			if tc.badDigest && !tc.alreadyLink {
				if _, err := os.Lstat(finalPath); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("unexpected publication on mismatch: %v", err)
				}
			} else if data, err := os.ReadFile(finalPath); err != nil || string(data) != wantFinal {
				t.Errorf("final file = %q, error = %v, want %q", data, err, wantFinal)
			}
			if pending {
				if data, err := os.ReadFile(partialPath); err != nil || string(data) != payload {
					t.Errorf("partial after conflict = %q, error = %v, want %q", data, err, payload)
				}
			} else if _, err := os.Lstat(partialPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("partial after saved completion = %v, want os.ErrNotExist", err)
			}
		})
	}
}

func TestRecoverPublicationsKeepsBothLinksWhenSaveFails(t *testing.T) {
	dir := t.TempDir()
	const partial = ".download-pending.part"
	partialPath := filepath.Join(dir, partial)
	if err := os.WriteFile(partialPath, []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "publishing", Destination: "result.bin", Status: model.StatusDownloading,
			PendingPublication: &store.PublicationRecord{PartialPath: partial, Size: 4},
		}},
	}
	missingSnapshotPath := filepath.Join(t.TempDir(), "missing", "jobs.json")
	if err := recoverPublications(missingSnapshotPath, dir, &snapshot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery error = %v, want a failed snapshot write", err)
	}
	partialInfo, partialErr := os.Lstat(partialPath)
	finalInfo, finalErr := os.Lstat(filepath.Join(dir, "result.bin"))
	if partialErr != nil || finalErr != nil || !os.SameFile(partialInfo, finalInfo) {
		t.Errorf("recovery lost a hard link, partial error = %v, final error = %v", partialErr, finalErr)
	}
}
