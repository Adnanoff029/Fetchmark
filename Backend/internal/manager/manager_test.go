package manager

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestEnqueueRegistersJobsInFIFOOrder(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	ids := []string{"job-b", "job-a"}
	for _, id := range ids {
		sourceURL := "https://example.com/" + id
		destination := id + ".bin"
		if err := m.enqueue(id, sourceURL, destination); err != nil {
			t.Fatalf("enqueue %q: %v", id, err)
		}

		state := m.registry[id]
		if state == nil {
			t.Fatalf("job %q missing from registry", id)
		}
		job := state.Snapshot()
		if job.ID != id || job.SourceURL != sourceURL || job.Destination != destination || job.Status != model.StatusQueued {
			t.Errorf("unexpected queued job: %+v", job)
		}
		if job.CreatedAt.IsZero() || !job.CreatedAt.Equal(job.UpdatedAt) {
			t.Errorf("expected matching initial timestamps, got CreatedAt=%v and UpdatedAt=%v", job.CreatedAt, job.UpdatedAt)
		}
	}
	if !slices.Equal(m.queue, ids) {
		t.Errorf("queue = %v, want %v", m.queue, ids)
	}
}

func TestEnqueueRejectsDuplicateWithoutChangingQueue(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	ids := []string{"job-a", "job-b"}
	for _, id := range ids {
		if err := m.enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
			t.Fatalf("enqueue %q: %v", id, err)
		}
	}

	if err := m.Enqueue("job-a", "https://example.com/replacement", "replacement.bin"); err == nil {
		t.Error("expected duplicate enqueue to fail")
	}
	if !slices.Equal(m.queue, ids) {
		t.Errorf("queue after duplicate = %v, want %v", m.queue, ids)
	}
	state := m.registry["job-a"]
	if state == nil {
		t.Fatal("original job missing after duplicate enqueue")
	}
	job := state.Snapshot()
	if job.SourceURL != "https://example.com/job-a" || job.Destination != "job-a.bin" {
		t.Errorf("duplicate enqueue changed the original job: %+v", job)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestEnqueueStartsNextDownloadWhenSlotOpens(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		requests := make(chan string, 3)
		finish := make(chan struct{}, 1)
		defer close(finish)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			requests <- request.URL.Path
			<-finish
			status := http.StatusOK
			if request.URL.Path == "/b" {
				status = http.StatusNotFound
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("data")), ContentLength: 4}, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		for _, id := range []string{"a", "b", "c"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatalf("enqueue %q: %v", id, err)
			}
		}

		for _, id := range []string{"a", "b", "c"} {
			synctest.Wait()
			if len(requests) != 1 {
				t.Fatalf("requests awaiting release = %d, want 1", len(requests))
			}
			if path := <-requests; path != "/"+id {
				t.Fatalf("started %q, want /%s", path, id)
			}
			if status := m.registry[id].Snapshot().Status; status != model.StatusDownloading {
				t.Errorf("job %q status = %q, want downloading", id, status)
			}
			finish <- struct{}{}
		}

		synctest.Wait()
		for id, want := range map[string]model.Status{"a": model.StatusCompleted, "b": model.StatusFailed, "c": model.StatusCompleted} {
			if got := m.registry[id].Snapshot().Status; got != want {
				t.Errorf("job %q status = %q, want %q", id, got, want)
			}
		}
		if len(m.activeCancels) != 0 || len(m.queue) != 0 {
			t.Errorf("after finishing all jobs, active = %d and queue = %v", len(m.activeCancels), m.queue)
		}
	})
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

func TestCancelCleansPartialAndLeavesOtherJobsRunning(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		finish := make(chan struct{})
		defer close(finish)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			var body io.Reader = strings.NewReader("data")
			size := int64(4)
			switch request.URL.Path {
			case "/active":
				size = 8
				body = io.MultiReader(body, readFunc(func([]byte) (int, error) {
					select {
					case <-request.Context().Done():
						return 0, request.Context().Err()
					case <-finish:
						return 0, io.EOF
					}
				}))
			case "/unrelated":
				select {
				case <-request.Context().Done():
					return nil, request.Context().Err()
				case <-finish:
				}
			case "/queued":
				t.Error("canceled queued job sent an HTTP request")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body), ContentLength: size}, nil
		})}

		m := NewManager(2, client, dir, time.Second)
		for _, id := range []string{"active", "unrelated", "queued", "next"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatalf("enqueue %q: %v", id, err)
			}
		}
		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.DownloadedBytes != 4 || job.Status != model.StatusDownloading {
			t.Fatalf("expected active job with a partial file, got %+v", job)
		}
		for _, id := range []string{"queued", "active"} {
			if err := m.Cancel(id); err != nil {
				t.Fatalf("cancel %q: %v", id, err)
			}
		}
		synctest.Wait()
		for id, want := range map[string]model.Status{
			"active": model.StatusCanceled, "unrelated": model.StatusDownloading,
			"queued": model.StatusCanceled, "next": model.StatusCompleted,
		} {
			if got := m.registry[id].Snapshot().Status; got != want {
				t.Errorf("job %q status = %q, want %q", id, got, want)
			}
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 1 || files[0].Name() != "next.bin" {
			t.Errorf("files after cancellation = %v, want only next.bin", files)
		}
	})
	if data, err := os.ReadFile(filepath.Join(dir, "unrelated.bin")); err != nil || string(data) != "data" {
		t.Errorf("unrelated transfer output = %q, error = %v", data, err)
	}
}

func TestShutdownWaitsForActiveWorker(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		canceled := make(chan struct{})
		finish := make(chan struct{}, 1)
		defer close(finish)
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			if request.URL.Path != "/active" {
				t.Errorf("unexpected HTTP request for %q", request.URL.Path)
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			}
			body := io.MultiReader(strings.NewReader("data"), readFunc(func([]byte) (int, error) {
				<-request.Context().Done()
				close(canceled)
				<-finish
				return 0, request.Context().Err()
			}))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body), ContentLength: 8}, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		for _, id := range []string{"active", "queued"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatalf("enqueue %q: %v", id, err)
			}
		}
		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.Status != model.StatusDownloading || job.DownloadedBytes != 4 {
			t.Fatalf("expected a download with four bytes written, got %+v", job)
		}

		done := make(chan struct{})
		go func() {
			m.Shutdown()
			close(done)
		}()
		synctest.Wait()
		select {
		case <-canceled:
		default:
			t.Error("shutdown did not cancel the active transfer")
		}
		select {
		case <-done:
			t.Error("shutdown returned before the worker could clean up")
		default:
		}
		if err := m.Enqueue("late", "https://example.com/late", "late.bin"); err == nil {
			t.Error("shutdown should reject new jobs")
		}

		finish <- struct{}{}
		<-done
		if got := m.registry["active"].Snapshot().Status; got != model.StatusCanceled {
			t.Errorf("active job status = %q, want canceled", got)
		}
		if got := m.registry["queued"].Snapshot().Status; got != model.StatusQueued {
			t.Errorf("waiting job status = %q, want queued", got)
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 0 {
			t.Errorf("files left after shutdown = %v, want an empty directory", files)
		}
	})
}
