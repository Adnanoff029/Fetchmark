package manager

import (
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

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestDeleteRejectsProtectedRecords(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	if err := m.Delete("missing"); !errors.Is(err, ErrDownloadNotFound) {
		t.Fatalf("delete missing download: got %v, want ErrDownloadNotFound", err)
	}
	m.registry["queued"] = model.NewDownloadState(model.Download{ID: "queued", Status: model.StatusQueued})
	m.queue = []string{"queued"}
	m.registry["paused"] = model.NewDownloadState(model.Download{ID: "paused", Status: model.StatusPaused})
	m.registry["failed"] = model.NewDownloadState(model.Download{ID: "failed", Status: model.StatusFailed})
	m.publications["failed"] = model.PendingPublication{PartialPath: ".download-test.part", Size: 4}
	for _, id := range []string{"queued", "paused", "failed"} {
		if err := m.Delete(id); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("delete %q: got %v, want ErrInvalidState", id, err)
		}
		if _, found := m.Get(id); !found {
			t.Errorf("delete removed protected job %q", id)
		}
	}
	if !slices.Equal(m.queue, []string{"queued"}) || m.publications["failed"].Size != 4 {
		t.Fatal("rejected deletion changed the queue or pending publication")
	}
}

func TestListOrdersByCreationTimeThenID(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	created := time.Now()
	for _, job := range []model.Download{
		{ID: "a", CreatedAt: created},
		{ID: "c", CreatedAt: created.Add(time.Second)},
		{ID: "b", CreatedAt: created.Add(time.Second)},
	} {
		m.registry[job.ID] = model.NewDownloadState(job)
	}

	var ids []string
	for _, job := range m.List() {
		ids = append(ids, job.ID)
	}
	want := []string{"b", "c", "a"}
	if !slices.Equal(ids, want) {
		t.Fatalf("List IDs = %v, want %v", ids, want)
	}
}

func TestEnqueueRegistersJobsInFIFOOrder(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	ids := []string{"job-b", "job-a"}
	for _, id := range ids {
		sourceURL := "https://example.com/" + id
		destination := id + ".bin"
		if err := m.enqueue(model.Download{ID: id, SourceURL: sourceURL, Destination: destination}); err != nil {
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
		if err := m.enqueue(model.Download{ID: id, SourceURL: "https://example.com/" + id, Destination: id + ".bin"}); err != nil {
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

func TestCancelRejectsMissingAndCompletedDownloads(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	if err := m.Cancel("missing"); !errors.Is(err, ErrDownloadNotFound) {
		t.Fatalf("cancel missing download: got %v, want ErrDownloadNotFound", err)
	}
	m.registry["done"] = model.NewDownloadState(model.Download{ID: "done", Status: model.StatusCompleted})
	if err := m.Cancel("done"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("cancel completed download: got %v, want ErrInvalidState", err)
	}
	if job, _ := m.Get("done"); job.Status != model.StatusCompleted {
		t.Fatalf("completed job changed to %q", job.Status)
	}
}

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
		events, unsubscribe := m.Subscribe()
		defer unsubscribe()
		for _, id := range []string{"active", "unrelated", "queued", "next"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatalf("enqueue %q: %v", id, err)
			}
		}
		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.DownloadedBytes != 4 || job.Status != model.StatusDownloading {
			t.Fatalf("expected active job with a partial file, got %+v", job)
		}
		for _, id := range []string{"queued", "queued", "active"} {
			if err := m.Cancel(id); err != nil {
				t.Fatalf("cancel %q: %v", id, err)
			}
		}
		synctest.Wait()
		canceled := make(map[string]int)
		for len(events) > 0 {
			event := <-events
			if event.Kind == EventStatus && event.Status == model.StatusCanceled {
				canceled[event.DownloadID]++
			}
		}
		if len(canceled) != 2 || canceled["queued"] != 1 || canceled["active"] != 1 {
			t.Fatalf("canceled events = %v, want one each for queued and active", canceled)
		}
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

func TestPauseRejectsMissingAndQueuedDownloads(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	if err := m.Pause("missing"); !errors.Is(err, ErrDownloadNotFound) {
		t.Fatalf("pause missing download: got %v, want ErrDownloadNotFound", err)
	}
	if err := m.enqueue(model.Download{ID: "waiting", SourceURL: "https://example.com/file", Destination: "file.bin"}); err != nil {
		t.Fatal(err)
	}
	if err := m.Pause("waiting"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("pause queued download: got %v, want ErrInvalidState", err)
	}
}

func TestPauseRetainsPartialAndStartsNextJob(t *testing.T) {
	dir := t.TempDir()
	const chunk = "data"
	const etag = `"v1"`
	synctest.Test(t, func(t *testing.T) {
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			var body io.Reader = strings.NewReader(chunk)
			size := int64(len(chunk))
			if request.URL.Path == "/active" {
				size *= 2
				body = io.MultiReader(body, readFunc(func([]byte) (int, error) {
					<-request.Context().Done()
					return 0, request.Context().Err()
				}))
			}
			return &http.Response{
				StatusCode:    http.StatusOK,
				Header:        http.Header{"Etag": {etag}},
				Body:          io.NopCloser(body),
				ContentLength: size,
			}, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		defer m.Shutdown()
		events, unsubscribe := m.Subscribe()
		defer unsubscribe()
		for _, id := range []string{"active", "next"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatalf("enqueue %q: %v", id, err)
			}
		}

		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.Status != model.StatusDownloading || job.DownloadedBytes != int64(len(chunk)) {
			t.Fatalf("expected active job with one chunk written, got %+v", job)
		}
		if got := m.registry["next"].Snapshot().Status; got != model.StatusQueued {
			t.Fatalf("next job status = %q before pause, want queued", got)
		}
		if err := m.Pause("active"); err != nil {
			t.Fatal(err)
		}

		synctest.Wait()
		job := m.registry["active"].Snapshot()
		checkpoint := job.Checkpoint
		if job.Status != model.StatusPaused || checkpoint == nil {
			t.Fatalf("expected paused job with a checkpoint, got %+v", job)
		}
		if !filepath.IsLocal(checkpoint.PartialPath) || checkpoint.WrittenBytes != int64(len(chunk)) ||
			!checkpoint.TotalKnown || checkpoint.TotalBytes != 2*int64(len(chunk)) || checkpoint.IfRange != etag {
			t.Fatalf("unexpected checkpoint: %+v", checkpoint)
		}
		if data, err := os.ReadFile(filepath.Join(dir, checkpoint.PartialPath)); err != nil || string(data) != chunk {
			t.Errorf("retained data = %q, error = %v, want %q", data, err, chunk)
		}
		if _, err := os.Stat(filepath.Join(dir, job.Destination)); !os.IsNotExist(err) {
			t.Errorf("stat paused job destination: %v, want file not found", err)
		}
		if got := m.registry["next"].Snapshot().Status; got != model.StatusCompleted {
			t.Errorf("next job status = %q after pause, want completed", got)
		}
		checkTransferEvents(t, events,
			transferExpectation{"active", model.StatusPaused, int64(len(chunk))},
			transferExpectation{"next", model.StatusCompleted, int64(len(chunk))},
		)
	})
}

func TestRetryStartsFreshTransferAfterFailure(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts++
			if r.Header.Get("Range") != "" {
				t.Errorf("attempt %d sent a range request", attempts)
			}
			body := "complete"
			if attempts == 1 {
				body = "part"
			}
			return &http.Response{
				StatusCode: http.StatusOK, ContentLength: 8, Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		defer m.Shutdown()
		if err := m.Enqueue("job", "https://example.com/file", "file.bin"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if job, _ := m.Get("job"); job.Status != model.StatusFailed {
			t.Fatalf("first attempt = %+v, want failed", job)
		}
		if err := m.Retry("job"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if job, _ := m.Get("job"); job.Status != model.StatusCompleted || attempts != 2 {
			t.Fatalf("retry = %+v after %d attempts, want completed after two attempts", job, attempts)
		}
		if data, err := os.ReadFile(filepath.Join(dir, "file.bin")); err != nil || string(data) != "complete" {
			t.Fatalf("retried file = %q, error = %v", data, err)
		}
	})
}

func TestRetryQueuesFailedDownloadOnce(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	if err := m.enqueue(model.Download{ID: "waiting", SourceURL: "https://example.com/file", Destination: "file.bin"}); err != nil {
		t.Fatal(err)
	}
	total := int64(100)
	m.registry["failed"] = model.NewDownloadState(model.Download{
		ID: "failed", Status: model.StatusFailed, DownloadedBytes: 40, TotalBytes: &total,
	})
	if err := m.Resume("failed"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("resume failed job: got %v, want ErrInvalidState", err)
	}
	// Inspect the FIFO before scheduling can claim its first job.
	if err := m.requeue("failed", model.StatusFailed); err != nil {
		t.Fatal(err)
	}
	if err := m.Retry("failed"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("repeated retry: got %v, want ErrInvalidState", err)
	}
	if !slices.Equal(m.queue, []string{"waiting", "failed"}) {
		t.Fatalf("queue = %v, want [waiting failed]", m.queue)
	}
	job, _ := m.Get("failed")
	if job.Status != model.StatusQueued || job.DownloadedBytes != 0 || job.TotalBytes != nil {
		t.Fatalf("unexpected retry state: %+v", job)
	}
}

func TestRetryRejectsPendingPublication(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	m.registry["failed"] = model.NewDownloadState(model.Download{ID: "failed", Status: model.StatusFailed})
	m.publications["failed"] = model.PendingPublication{PartialPath: ".download-test.part", Size: 4}
	if err := m.Retry("failed"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("retry with pending publication: got %v, want ErrInvalidState", err)
	}
	job, _ := m.Get("failed")
	if job.Status != model.StatusFailed || len(m.queue) != 0 || m.publications["failed"].Size != 4 {
		t.Fatalf("retry changed the failed job or its pending publication: %+v", job)
	}
}

func TestResumeRejectsMissingAndQueuedDownloads(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	if err := m.Resume("missing"); !errors.Is(err, ErrDownloadNotFound) {
		t.Fatalf("resume missing download: got %v, want ErrDownloadNotFound", err)
	}
	if err := m.enqueue(model.Download{ID: "waiting", SourceURL: "https://example.com/file", Destination: "file.bin"}); err != nil {
		t.Fatal(err)
	}
	if err := m.Resume("waiting"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("resume queued download: got %v, want ErrInvalidState", err)
	}
	if !slices.Equal(m.queue, []string{"waiting"}) {
		t.Fatalf("queue after rejected resume = %v, want [waiting]", m.queue)
	}
}

func TestResumeRejectsClosedManager(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	m.Shutdown()
	if err := m.Resume("missing"); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("resume after shutdown: got %v, want ErrManagerClosed", err)
	}
}

func TestResumeQueuesAndCanPauseAgain(t *testing.T) {
	dir := t.TempDir()
	const etag = `"v1"`
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{}, 1)
		var ranges []string
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/next" {
				select {
				case <-release:
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
			}
			rangeHeader := r.Header.Get("Range")
			ranges = append(ranges, rangeHeader)
			if rangeHeader != "" && r.Header.Get("If-Range") != etag {
				t.Errorf("If-Range = %q, want %q", r.Header.Get("If-Range"), etag)
			}
			response := &http.Response{Header: http.Header{"Etag": {etag}}}
			var body io.Reader
			switch rangeHeader {
			case "":
				response.StatusCode, response.ContentLength = http.StatusOK, 12
				body = strings.NewReader("abcd")
			case "bytes=4-":
				response.StatusCode, response.ContentLength = http.StatusPartialContent, 8
				response.Header.Set("Content-Range", "bytes 4-11/12")
				body = strings.NewReader("efgh")
			case "bytes=8-":
				response.StatusCode, response.ContentLength = http.StatusPartialContent, 4
				response.Header.Set("Content-Range", "bytes 8-11/12")
				response.Body = io.NopCloser(strings.NewReader("ijkl"))
				return response, nil
			default:
				t.Errorf("unexpected range %q", rangeHeader)
				return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody}, nil
			}
			response.Body = io.NopCloser(io.MultiReader(body, readFunc(func([]byte) (int, error) {
				<-r.Context().Done()
				return 0, r.Context().Err()
			})))
			return response, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		defer m.Shutdown()
		for _, id := range []string{"active", "next"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if err := m.Pause("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		first := m.registry["active"].Snapshot()
		if first.Status != model.StatusPaused || first.Checkpoint == nil || first.Checkpoint.WrittenBytes != 4 {
			t.Fatalf("unexpected first pause: %+v", first)
		}
		if err := m.Resume("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := m.registry["active"].Snapshot().Status; got != model.StatusQueued {
			t.Fatalf("resumed job status with occupied slot = %q, want queued", got)
		}
		if err := m.Resume("active"); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("repeated resume: got %v, want ErrInvalidState", err)
		}
		if !slices.Equal(m.queue, []string{"active"}) {
			t.Fatalf("queue after repeated resume = %v, want [active]", m.queue)
		}
		release <- struct{}{}
		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.Status != model.StatusDownloading || job.DownloadedBytes != 8 {
			t.Fatalf("expected resumed job at byte 8, got %+v", job)
		}
		if err := m.Resume("active"); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("resume with active worker: got %v, want ErrInvalidState", err)
		}
		if err := m.Pause("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		second := m.registry["active"].Snapshot()
		if second.Status != model.StatusPaused || second.Checkpoint == nil || second.Checkpoint.WrittenBytes != 8 ||
			second.Checkpoint.PartialPath != first.Checkpoint.PartialPath {
			t.Fatalf("unexpected second pause: %+v", second)
		}
		partialPath := filepath.Join(dir, second.Checkpoint.PartialPath)
		if data, err := os.ReadFile(partialPath); err != nil || string(data) != "abcdefgh" {
			t.Fatalf("second partial = %q, error = %v", data, err)
		}

		if err := m.Resume("active"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if job := m.registry["active"].Snapshot(); job.Status != model.StatusCompleted || job.Checkpoint != nil || job.DownloadedBytes != 12 {
			t.Errorf("unexpected completed job: %+v", job)
		}
		if !slices.Equal(ranges, []string{"", "bytes=4-", "bytes=8-"}) {
			t.Errorf("ranges = %q, want fresh GET followed by requests for bytes 4 and 8", ranges)
		}
		if data, err := os.ReadFile(filepath.Join(dir, "active.bin")); err != nil || string(data) != "abcdefghijkl" {
			t.Errorf("completed file = %q, error = %v", data, err)
		}
		if _, err := os.Stat(partialPath); !os.IsNotExist(err) {
			t.Errorf("stat completed partial = %v, want file not found", err)
		}
	})
}

func TestCancelPausedRemovesCheckpointAndPartial(t *testing.T) {
	dir := t.TempDir()
	partial := filepath.Join(dir, ".download-test.part")
	if err := os.WriteFile(partial, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := NewManager(1, nil, dir, time.Second)
	state := model.NewDownloadState(model.Download{
		ID: "paused", Destination: "file", Status: model.StatusPaused,
		Checkpoint: &model.ResumeCheckpoint{PartialPath: filepath.Base(partial), WrittenBytes: 4},
	})
	m.registry["paused"] = state
	if err := m.Cancel("paused"); err != nil {
		t.Fatal(err)
	}
	if job := state.Snapshot(); job.Status != model.StatusCanceled || job.Checkpoint != nil {
		t.Errorf("unexpected canceled job: %+v", job)
	}
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Errorf("stat canceled partial = %v, want file not found", err)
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
