package manager

import (
	"crypto/sha256"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestPersistentParallelCheckpointAndResume(t *testing.T) {
	const source = "https://example.com/file"
	const interval = 2 * time.Second
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), store.SnapshotFilename)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.Header.Get("Range") {
			case "bytes=0-0":
				return parallelResponse("bytes 0-0/10", "a", `"v1"`), nil
			case "bytes=7-9":
				select {
				case <-release:
					return parallelResponse("bytes 7-9/10", "hij", `"v1"`), nil
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
			case "bytes=0-3":
				// Leave unverified bytes in the partial before the last range finishes.
				response := parallelResponse("bytes 0-3/10", "", `"v1"`)
				response.ContentLength = 4
				response.Body = io.NopCloser(io.MultiReader(strings.NewReader("xx"), readFunc(func([]byte) (int, error) {
					<-r.Context().Done()
					return 0, r.Context().Err()
				})))
				return response, nil
			case "bytes=4-6":
				<-r.Context().Done()
				return nil, r.Context().Err()
			default:
				t.Errorf("unexpected initial range %q", r.Header.Get("Range"))
				return nil, io.ErrUnexpectedEOF
			}
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, interval)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		if err := m.ConfigureParallelWorkers(3); err != nil {
			t.Fatal(err)
		}
		digest := model.SHA256Digest(sha256.Sum256([]byte("abcdefghij")))
		if err := m.EnqueueWithSHA256("job", source, "file", &digest); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(interval)
		close(release)
		synctest.Wait()

		snapshot, err := store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		job := snapshot.Jobs[0]
		saved := job.Checkpoint
		if job.Status != model.StatusDownloading || saved == nil || saved.RangeCount != 3 ||
			saved.CompletedMask != 0b100 || saved.WrittenBytes != 3 || saved.TotalBytes != 10 ||
			saved.IfRange != `"v1"` || saved.ResponseURL != source {
			t.Fatalf("unexpected active checkpoint: %+v", saved)
		}
		data, err := os.ReadFile(filepath.Join(dir, saved.PartialPath))
		if err != nil || len(data) != 10 || string(data[:2]) != "xx" || string(data[7:]) != "hij" {
			t.Fatalf("partial = %q, err = %v", data, err)
		}
		m.Shutdown()

		resumeClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Range") != "bytes=0-0" && r.Header.Get("If-Range") != `"v1"` {
				t.Error("missing saved validator")
			}
			switch r.Header.Get("Range") {
			case "bytes=0-0":
				return parallelResponse("bytes 0-0/10", "a", `"v1"`), nil
			case "bytes=0-3":
				return parallelResponse("bytes 0-3/10", "abcd", `"v1"`), nil
			case "bytes=4-6":
				return parallelResponse("bytes 4-6/10", "efg", `"v1"`), nil
			default:
				t.Errorf("unexpected resume range %q", r.Header.Get("Range"))
				return nil, io.ErrUnexpectedEOF
			}
		})}
		restored, err := OpenPersistentManager(path, 1, resumeClient, dir, time.Minute, interval)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Shutdown()
		if err := restored.ConfigureParallelWorkers(2); err != nil {
			t.Fatal(err)
		}
		if job, ok := restored.Get("job"); !ok || job.Status != model.StatusPaused || job.DownloadedBytes != 3 {
			t.Fatalf("unexpected restored job: %+v", job)
		}
		if err := restored.Resume("job"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if job, ok := restored.Get("job"); !ok || job.Status != model.StatusCompleted || job.Checkpoint != nil {
			t.Fatalf("unexpected completed job: %+v", job)
		}
		data, err = os.ReadFile(filepath.Join(dir, "file"))
		if err != nil || string(data) != "abcdefghij" {
			t.Fatalf("result = %q, err = %v", data, err)
		}
		if _, err := os.Stat(filepath.Join(dir, saved.PartialPath)); !os.IsNotExist(err) {
			t.Fatalf("partial remained after publication: %v", err)
		}
	})
}

func parallelResponse(contentRange, body, validator string) *http.Response {
	return &http.Response{
		StatusCode:    http.StatusPartialContent,
		Header:        http.Header{"Content-Range": {contentRange}, "Etag": {validator}},
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(strings.NewReader(body)),
	}
}

func TestPersistentParallelChangedValidator(t *testing.T) {
	const source = "https://example.com/file"
	const partial = ".download-old.part"
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), store.SnapshotFilename)
	if err := os.WriteFile(filepath.Join(dir, partial), []byte(".......hij"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "job", Status: model.StatusPaused, SourceURL: source, Destination: "file",
			Checkpoint: &store.CheckpointRecord{
				PartialPath: partial, TotalBytes: 10, TotalKnown: true, WrittenBytes: 3,
				RangeCount: 3, CompletedMask: 0b100, IfRange: `"v1"`, ResponseURL: source,
			},
		}},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.Header.Get("Range") {
			case "bytes=0-0":
				return parallelResponse("bytes 0-0/10", "A", `"v2"`), nil
			case "":
				current, err := store.Load(path)
				if err != nil || current.Jobs[0].Checkpoint == nil || current.Jobs[0].Checkpoint.WrittenBytes != 0 {
					t.Errorf("old checkpoint still active at fallback: %+v, err = %v", current, err)
				}
				if _, err := os.Stat(filepath.Join(dir, partial)); !os.IsNotExist(err) {
					t.Errorf("old partial remained at fallback: %v", err)
				}
				return &http.Response{StatusCode: http.StatusOK, ContentLength: 10,
					Body: io.NopCloser(strings.NewReader("ABCDEFGHIJ"))}, nil
			default:
				t.Errorf("unexpected range after validator change: %q", r.Header.Get("Range"))
				return nil, io.ErrUnexpectedEOF
			}
		})}
		m, err := OpenPersistentManager(path, 1, client, dir, time.Second, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Shutdown()
		if err := m.ConfigureParallelWorkers(3); err != nil {
			t.Fatal(err)
		}
		if err := m.Resume("job"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		data, err := os.ReadFile(filepath.Join(dir, "file"))
		if err != nil || string(data) != "ABCDEFGHIJ" {
			t.Fatalf("result = %q, err = %v", data, err)
		}
	})
}
