package manager

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestPersistentManagerSavesLifecycle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			switch request.URL.Path {
			case "/active":
				body := io.MultiReader(strings.NewReader("data"), readFunc(func([]byte) (int, error) {
					<-request.Context().Done()
					return 0, request.Context().Err()
				}))
				return &http.Response{
					StatusCode: http.StatusOK, Body: io.NopCloser(body), ContentLength: 8,
					Header: http.Header{"Etag": {`"v1"`}},
				}, nil
			case "/b":
				select {
				case <-release:
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				case <-request.Context().Done():
					return nil, request.Context().Err()
				}
			default:
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			}
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Second, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		events, unsubscribe := m.Subscribe()
		defer unsubscribe()

		load := func(queue ...string) map[string]store.JobRecord {
			t.Helper()
			snapshot, err := store.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(snapshot.Queue, queue) {
				t.Fatalf("saved queue = %v, want %v", snapshot.Queue, queue)
			}
			jobs := make(map[string]store.JobRecord, len(snapshot.Jobs))
			for _, job := range snapshot.Jobs {
				jobs[job.ID] = job
			}
			return jobs
		}

		digest := model.SHA256Digest{0x1a, 0xbc}
		if err := m.EnqueueWithSHA256("active", "https://example.com/active", "active.bin", &digest); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"b", "a"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if got := load("b", "a")["active"].Status; got != model.StatusDownloading {
			t.Fatalf("saved active status = %q, want downloading", got)
		}

		if err := m.Pause("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		job := load("a")["active"]
		if job.Status != model.StatusPaused || job.Checkpoint == nil ||
			job.Checkpoint.WrittenBytes != 4 || job.Checkpoint.IfRange != `"v1"` {
			t.Fatalf("saved paused job = %+v, checkpoint = %+v", job, job.Checkpoint)
		}
		checkTransferEvents(t, events, transferExpectation{"active", model.StatusPaused, 4})
		snapshot, err := store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		restored, err := NewManagerFromSnapshot(1, client, dir, time.Second, snapshot)
		if err != nil {
			t.Fatal(err)
		}
		restored.Shutdown()
		if restored.registry["active"] == nil {
			t.Fatal("active job is missing after recovery")
		}
		restoredJob := restored.registry["active"].Snapshot()
		if job.ExpectedSHA256 == nil || *job.ExpectedSHA256 != digest ||
			restoredJob.ExpectedSHA256 == nil || *restoredJob.ExpectedSHA256 != digest {
			t.Fatal("checksum was lost during pause or recovery")
		}
		if restoredJob.DownloadedBytes != 4 || !slices.Equal(restored.queue, []string{"a"}) {
			t.Fatalf("reopened job = %+v, queue = %v", restoredJob, restored.queue)
		}

		if err := m.Resume("active"); err != nil {
			t.Fatal(err)
		}
		if got := load("a", "active")["active"].Status; got != model.StatusQueued {
			t.Fatalf("saved resumed status = %q, want queued", got)
		}
		m.mu.Lock()
		copied := m.snapshotLocked()
		m.mu.Unlock()
		copied.Queue[0] = "changed"
		if !slices.Equal(m.queue, []string{"a", "active"}) {
			t.Fatalf("changing the snapshot changed the manager queue: %v", m.queue)
		}
		if err := m.Cancel("active"); err != nil {
			t.Fatal(err)
		}
		if job := load("a")["active"]; job.Status != model.StatusCanceled || job.Checkpoint != nil {
			t.Fatalf("saved canceled job = %+v", job)
		}

		close(release)
		synctest.Wait()
		jobs := load()
		if jobs["b"].Status != model.StatusCompleted || jobs["a"].Status != model.StatusFailed {
			t.Fatalf("saved worker outcomes = %q and %q, want completed and failed", jobs["b"].Status, jobs["a"].Status)
		}
		if jobs["b"].PendingPublication != nil {
			t.Errorf("completed job retained the pending publication: %+v", jobs["b"].PendingPublication)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "b.bin" {
			t.Errorf("download directory after finalization = %v, want only b.bin", entries)
		}
	})
}

func TestPersistentManagerShutdownPreservesActiveDownload(t *testing.T) {
	const (
		sourceURL = "https://example.com/active"
		partial   = ".download-active.part"
		validator = `"v1"`
	)
	for _, test := range []struct {
		name       string
		resume     bool
		wantPrefix string
	}{
		{name: "fresh transfer", wantPrefix: "abcd"},
		{name: "ranged transfer", resume: true, wantPrefix: "abcdefgh"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(t.TempDir(), "jobs.json")
			if test.resume {
				if err := os.WriteFile(filepath.Join(dir, partial), []byte("abcd"), 0o600); err != nil {
					t.Fatal(err)
				}
				snapshot := store.Snapshot{
					Version: store.SnapshotVersion,
					Jobs: []store.JobRecord{{
						ID: "active", SourceURL: sourceURL, Destination: "active.bin", Status: model.StatusPaused,
						Checkpoint: &store.CheckpointRecord{
							PartialPath: partial, WrittenBytes: 4, TotalBytes: 12, TotalKnown: true,
							IfRange: validator, ResponseURL: sourceURL,
						},
					}},
				}
				if err := store.Save(path, snapshot); err != nil {
					t.Fatal(err)
				}
			}

			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{}, 1)
				stopping := make(chan error, 1)
				client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
					if request.URL.Path != "/active" {
						t.Errorf("unexpected download request for %q", request.URL.Path)
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
					}
					chunk := "abcd"
					response := &http.Response{
						StatusCode: http.StatusOK, ContentLength: 12,
						Header: http.Header{"Etag": {validator}},
					}
					if test.resume {
						if got := request.Header.Get("Range"); got != "bytes=4-" {
							t.Errorf("Range = %q, want bytes=4-", got)
						}
						chunk = "efgh"
						response.StatusCode = http.StatusPartialContent
						response.ContentLength = 8
						response.Header.Set("Content-Range", "bytes 4-11/12")
					}
					response.Body = io.NopCloser(io.MultiReader(strings.NewReader(chunk), readFunc(func([]byte) (int, error) {
						<-request.Context().Done()
						stopping <- context.Cause(request.Context())
						<-release
						return 0, request.Context().Err()
					})))
					return response, nil
				})}
				m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, 5*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer m.Shutdown()
				defer close(release)
				events, unsubscribe := m.Subscribe()
				defer unsubscribe()
				if test.resume {
					err = m.Resume("active")
				} else {
					err = m.Enqueue("active", sourceURL, "active.bin")
				}
				if err != nil {
					t.Fatal(err)
				}
				wantQueue := []string{"b", "a"}
				for _, id := range wantQueue {
					if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				wantOffset := int64(len(test.wantPrefix))
				if job := m.registry["active"].Snapshot(); job.Status != model.StatusDownloading || job.DownloadedBytes != wantOffset {
					t.Fatalf("job before shutdown = %+v, want downloading at byte %d", job, wantOffset)
				}

				done := make(chan struct{})
				go func() {
					m.Shutdown()
					close(done)
				}()
				synctest.Wait()
				select {
				case cause := <-stopping:
					if !errors.Is(cause, download.ErrPauseRequested) {
						t.Errorf("shutdown cause = %v, want a pause request", cause)
					}
				default:
					t.Error("shutdown did not signal the worker")
				}
				select {
				case <-done:
					t.Error("shutdown returned before the worker finished")
				default:
				}
				release <- struct{}{}
				<-done
				checkTransferEvents(t, events, transferExpectation{"active", model.StatusPaused, wantOffset})

				restored, err := OpenPersistentManager(path, 1, client, dir, time.Minute, 5*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer restored.Shutdown()
				if !slices.Equal(restored.queue, wantQueue) {
					t.Errorf("restored queue = %v, want %v", restored.queue, wantQueue)
				}
				state := restored.registry["active"]
				if state == nil {
					t.Fatal("active job missing after restart")
				}
				job := state.Snapshot()
				checkpoint := job.Checkpoint
				if job.Status != model.StatusPaused || job.DownloadedBytes != wantOffset ||
					checkpoint == nil || checkpoint.WrittenBytes != wantOffset || checkpoint.IfRange != validator {
					t.Fatalf("job after restart = %+v, checkpoint = %+v", job, checkpoint)
				}
				data, err := os.ReadFile(filepath.Join(dir, checkpoint.PartialPath))
				if err != nil || string(data) != test.wantPrefix {
					t.Errorf("retained partial = %q, error = %v, want %q", data, err, test.wantPrefix)
				}
			})
		})
	}
}

func TestDeletePersistsRemovalAndKeepsCompletedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	output := filepath.Join(dir, "file.bin")
	if err := os.WriteFile(output, []byte("complete"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{
			{ID: "done", Status: model.StatusCompleted, Destination: "file.bin"},
			{ID: "other", Status: model.StatusCanceled},
		},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}
	m, err := OpenPersistentManager(path, 1, nil, dir, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	events, unsubscribe := m.Subscribe()
	defer unsubscribe()
	if err := m.Delete("done"); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("delete published %d events, want one", len(events))
	}
	if got := <-events; got != (Event{Kind: EventDeleted, DownloadID: "done"}) {
		t.Fatalf("delete event = %+v, want deleted for done", got)
	}
	if _, found := m.Get("done"); found {
		t.Fatal("deleted job still present in registry")
	}
	saved, err := store.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Jobs) != 1 || saved.Jobs[0].ID != "other" {
		t.Fatalf("jobs after deletion = %+v, want only other", saved.Jobs)
	}
	if data, err := os.ReadFile(output); err != nil || string(data) != "complete" {
		t.Fatalf("completed file = %q, error = %v", data, err)
	}
}

func TestPersistentManagerRollsBackOnSaveFailure(t *testing.T) {
	dir := t.TempDir()
	metadata := filepath.Join(dir, "metadata")
	backup := filepath.Join(dir, "backup")
	if err := os.Mkdir(metadata, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(metadata, "jobs.json")
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{
			{ID: "a", Status: model.StatusQueued},
			{ID: "b", Status: model.StatusQueued},
			{ID: "paused", Status: model.StatusPaused},
			{ID: "failed", Status: model.StatusFailed},
		},
		Queue: []string{"b", "a"},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}
	m, err := OpenPersistentManager(path, 1, nil, t.TempDir(), time.Second, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	events, unsubscribe := m.Subscribe()
	defer unsubscribe()
	if err := os.Rename(metadata, backup); err != nil {
		t.Fatal(err)
	}

	if err := m.Enqueue("new", "https://example.com/new", "new.bin"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("enqueue error = %v, want os.ErrNotExist", err)
	}
	if err := m.Cancel("b"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancel error = %v, want os.ErrNotExist", err)
	}
	if err := m.Resume("paused"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("resume error = %v, want os.ErrNotExist", err)
	}
	total := int64(100)
	m.registry["failed"].UpdateProgress(40, &total)
	before, _ := m.Get("failed")
	if err := m.Retry("failed"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry error = %v, want os.ErrNotExist", err)
	}
	after, _ := m.Get("failed")
	if after.DownloadedBytes != before.DownloadedBytes || after.TotalBytes == nil || *after.TotalBytes != total ||
		!after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("retry rollback = %+v, want %+v", after, before)
	}
	original := m.registry["failed"]
	if err := m.Delete("failed"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("delete error = %v, want os.ErrNotExist", err)
	}
	if m.registry["failed"] != original {
		t.Fatal("failed delete did not restore the original record")
	}
	if err := m.StartQueued(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("start queued error = %v, want os.ErrNotExist", err)
	}
	if len(events) != 0 {
		t.Fatalf("rolled-back changes published an event: %+v", <-events)
	}
	if len(m.activeCancels) != 0 || m.registry["new"] != nil || !slices.Equal(m.queue, snapshot.Queue) {
		t.Fatalf("state after rollback has %d active jobs, %d records, queue %v", len(m.activeCancels), len(m.registry), m.queue)
	}
	for _, job := range snapshot.Jobs {
		if got := m.registry[job.ID].Snapshot().Status; got != job.Status {
			t.Errorf("status of %q after rollback = %q, want %q", job.ID, got, job.Status)
		}
	}
	if err := os.Rename(backup, metadata); err != nil {
		t.Fatal(err)
	}
	if err := m.Cancel("b"); err != nil {
		t.Fatalf("retry cancellation: %v", err)
	}
	saved, err := store.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(saved.Queue, []string{"a"}) {
		t.Errorf("saved queue after retry = %v, want [a]", saved.Queue)
	}
}

func TestPersistentManagerSavesActiveCheckpointAndRetries(t *testing.T) {
	const checkpointInterval = 2 * time.Second
	dir := t.TempDir()
	stateDir := t.TempDir()
	metadata := filepath.Join(stateDir, "metadata")
	backup := filepath.Join(stateDir, "backup")
	if err := os.Mkdir(metadata, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(metadata, "jobs.json")

	synctest.Test(t, func(t *testing.T) {
		chunks := make(chan string)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			return checkpointResponse(request, chunks, 20), nil
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, checkpointInterval)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		if err := m.Enqueue("active", "https://example.com/active", "active.bin"); err != nil {
			t.Fatal(err)
		}

		load := func(path string) store.JobRecord {
			t.Helper()
			snapshot, err := store.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(snapshot.Jobs) != 1 {
				t.Fatalf("saved %d jobs, want one", len(snapshot.Jobs))
			}
			return snapshot.Jobs[0]
		}
		advance := func(chunk string) {
			time.Sleep(checkpointInterval)
			chunks <- chunk
			synctest.Wait()
		}

		chunks <- "abcd"
		synctest.Wait()
		if saved := load(path); saved.Checkpoint != nil {
			t.Fatalf("checkpoint saved before the configured interval: %+v", saved.Checkpoint)
		}
		advance("efgh")
		job := load(path)
		if job.Status != model.StatusDownloading || job.Checkpoint == nil || job.Checkpoint.WrittenBytes != 8 {
			t.Fatalf("first active snapshot = %+v, checkpoint = %+v", job, job.Checkpoint)
		}

		if err := os.Rename(metadata, backup); err != nil {
			t.Fatal(err)
		}
		advance("ijkl")
		live := m.registry["active"].Snapshot()
		if live.Status != model.StatusDownloading || live.DownloadedBytes != 12 ||
			live.Checkpoint == nil || live.Checkpoint.WrittenBytes != 8 {
			t.Fatalf("job after save failure = %+v, checkpoint = %+v", live, live.Checkpoint)
		}
		if saved := load(filepath.Join(backup, "jobs.json")); saved.Checkpoint == nil || saved.Checkpoint.WrittenBytes != 8 {
			t.Fatalf("checkpoint after failed save = %+v, want 8 bytes", saved.Checkpoint)
		}

		if err := os.Rename(backup, metadata); err != nil {
			t.Fatal(err)
		}
		advance("mnop")
		if saved := load(path); saved.Status != model.StatusDownloading || saved.Checkpoint == nil || saved.Checkpoint.WrittenBytes != 16 {
			t.Fatalf("snapshot after retry = %+v, checkpoint = %+v", saved, saved.Checkpoint)
		}
		chunks <- "qrst"
		close(chunks)
		synctest.Wait()
		if saved := load(path); saved.Status != model.StatusCompleted || saved.Checkpoint != nil {
			t.Fatalf("finished snapshot = %+v, checkpoint = %+v", saved, saved.Checkpoint)
		}
	})
}

func TestPersistentManagerCancelsFallbackAfterCheckpoint(t *testing.T) {
	const checkpointInterval = 2 * time.Second
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	const sourceURL = "https://example.com/active"
	const oldPartial = ".download-old.part"
	if err := os.WriteFile(filepath.Join(dir, oldPartial), []byte("old!"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "active", SourceURL: sourceURL, Destination: "active.bin", Status: model.StatusPaused,
			Checkpoint: &store.CheckpointRecord{
				PartialPath: oldPartial, WrittenBytes: 4, TotalBytes: 12, TotalKnown: true,
				IfRange: `"v1"`, ResponseURL: sourceURL,
			},
		}},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		chunks := make(chan string)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			if got := request.Header.Get("Range"); got != "bytes=4-" {
				t.Errorf("Range = %q, want bytes=4-", got)
			}
			return checkpointResponse(request, chunks, 12), nil
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, checkpointInterval)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		if err := m.Resume("active"); err != nil {
			t.Fatal(err)
		}
		chunks <- "abcd"
		synctest.Wait()
		time.Sleep(checkpointInterval)
		chunks <- "efgh"
		synctest.Wait()

		job := m.registry["active"].Snapshot()
		if job.Checkpoint == nil || job.Checkpoint.PartialPath == oldPartial || job.Checkpoint.WrittenBytes != 8 {
			t.Fatalf("checkpoint after fallback = %+v, want 8 bytes in a new partial", job.Checkpoint)
		}
		if err := m.Cancel("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Fatalf("files after cancellation = %v, want none", files)
		}
	})
}

func TestPersistentManagerResetsRangeCheckpointBeforeFallback(t *testing.T) {
	const (
		sourceURL          = "https://example.com/active"
		partial            = ".download-active.part"
		checkpointInterval = 2 * time.Second
	)
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	partialPath := filepath.Join(dir, partial)
	if err := os.WriteFile(partialPath, []byte("abcd"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "active", SourceURL: sourceURL, Destination: "active.bin", Status: model.StatusPaused,
			Checkpoint: &store.CheckpointRecord{
				PartialPath: partial, WrittenBytes: 4, TotalBytes: 16, TotalKnown: true,
				IfRange: `"v2"`, ResponseURL: sourceURL,
			},
		}},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		chunks := make(chan string)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			if request.Header.Get("Range") != "" {
				response := checkpointResponse(request, chunks, 12)
				response.StatusCode = http.StatusPartialContent
				response.Header.Set("Content-Range", "bytes 4-15/16")
				return response, nil
			}
			saved, err := store.Load(path)
			if err != nil {
				return nil, err
			}
			if checkpoint := saved.Jobs[0].Checkpoint; checkpoint == nil || checkpoint.WrittenBytes != 4 {
				t.Errorf("saved checkpoint at fallback = %+v, want 4 bytes", checkpoint)
			}
			return &http.Response{
				StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("abcdefghijklmnop")),
				ContentLength: 16,
			}, nil
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, checkpointInterval)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		if err := m.Resume("active"); err != nil {
			t.Fatal(err)
		}
		chunks <- "efgh"
		synctest.Wait()
		time.Sleep(checkpointInterval)
		chunks <- "ijkl"
		synctest.Wait()

		saved, err := store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		job := saved.Jobs[0]
		if job.Status != model.StatusDownloading || job.Checkpoint == nil || job.Checkpoint.WrittenBytes != 12 {
			t.Fatalf("saved resumed job = %+v, checkpoint = %+v", job, job.Checkpoint)
		}
		close(chunks)
		synctest.Wait()
		saved, err = store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		if job := saved.Jobs[0]; job.Status != model.StatusCompleted || job.Checkpoint != nil {
			t.Fatalf("saved job after fallback = %+v, checkpoint = %+v", job, job.Checkpoint)
		}
	})
}

func checkpointResponse(request *http.Request, chunks <-chan string, size int64) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Etag": {`"v2"`}}, ContentLength: size,
		Body: io.NopCloser(readFunc(func(data []byte) (int, error) {
			select {
			case chunk, ok := <-chunks:
				if !ok {
					return 0, io.EOF
				}
				return copy(data, chunk), nil
			case <-request.Context().Done():
				return 0, request.Context().Err()
			}
		})),
	}
}
