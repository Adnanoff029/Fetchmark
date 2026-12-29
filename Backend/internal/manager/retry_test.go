package manager

import (
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestRetryBackoff(t *testing.T) {
	tests := []struct {
		name         string
		retryNumber  int
		initialDelay time.Duration
		maxDelay     time.Duration
		want         time.Duration
	}{
		{"first retry", 1, time.Second, 30 * time.Second, time.Second},
		{"second retry", 2, time.Second, 30 * time.Second, 2 * time.Second},
		{"fifth retry", 5, time.Second, 30 * time.Second, 16 * time.Second},
		{"cap", 6, time.Second, 30 * time.Second, 30 * time.Second},
		{"after cap", 100, time.Second, 30 * time.Second, 30 * time.Second},
		{"custom delays", 3, 250 * time.Millisecond, time.Second, time.Second},
		{"custom cap", 3, 250 * time.Millisecond, 750 * time.Millisecond, 750 * time.Millisecond},
		{"overflow", 2, 1 << 62, math.MaxInt64, math.MaxInt64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := retryBackoff(tt.retryNumber, tt.initialDelay, tt.maxDelay)
			if got != tt.want {
				t.Errorf("retryBackoff(%d, %v, %v) = %v, want %v", tt.retryNumber, tt.initialDelay, tt.maxDelay, got, tt.want)
			}
		})
	}
}

func TestRetryJitter(t *testing.T) {
	const backoff = 4 * time.Second
	for range 100 {
		delay := retryJitter(backoff)
		if delay < 2*time.Second || delay > backoff {
			t.Fatalf("retryJitter(%v) = %v, want between 2s and 4s", backoff, delay)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	const maxDelay = 30 * time.Second
	tests := []struct {
		name  string
		value string
		want  time.Duration
		valid bool
	}{
		{"seconds", " 12 ", 12 * time.Second, true},
		{"zero", "0", 0, true},
		{"seconds above cap", "120", maxDelay, true},
		{"duration overflow", "9223372037", maxDelay, true},
		{"integer overflow", "999999999999999999999", maxDelay, true},
		{"future date", now.Add(10 * time.Second).Format(http.TimeFormat), 10 * time.Second, true},
		{"date above cap", now.Add(time.Minute).Format(http.TimeFormat), maxDelay, true},
		{"past date", now.Add(-time.Minute).Format(http.TimeFormat), 0, true},
		{"missing", "", 0, false},
		{"negative", "-1", 0, false},
		{"fractional", "1.5", 0, false},
		{"malformed", "soon", 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			delay, valid := parseRetryAfter(tt.value, now, maxDelay)
			if delay != tt.want || valid != tt.valid {
				t.Fatalf("parseRetryAfter(%q) = (%v, %t), want (%v, %t)", tt.value, delay, valid, tt.want, tt.valid)
			}
		})
	}
}

func TestAutomaticRetryReleasesSlotAndHonorsRetryAfter(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		requests := make(chan string, 3)
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			requests <- r.URL.Path
			if len(requests) == 1 {
				return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"5"}}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})}
		m := NewManager(1, client, dir, time.Second)
		defer m.Shutdown()
		events, unsubscribe := m.Subscribe()
		defer unsubscribe()
		start := time.Now()
		for _, id := range []string{"a", "b"} {
			if err := m.Enqueue(id, "https://example.com/"+id, id+".bin"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		a, _ := m.Get("a")
		b, _ := m.Get("b")
		if a.Status != model.StatusRetryWait || !a.RetryAt.Equal(start.Add(5*time.Second)) || b.Status != model.StatusCompleted {
			t.Fatalf("waiting job = %+v, other job = %+v", a, b)
		}
		time.Sleep(5*time.Second - time.Nanosecond)
		synctest.Wait()
		if len(requests) != 2 {
			t.Fatalf("requests before deadline = %d", len(requests))
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		a, _ = m.Get("a")
		if a.Status != model.StatusCompleted || !a.RetryAt.IsZero() || a.RetryCount != 1 || len(requests) != 3 {
			t.Fatalf("retried job = %+v, requests = %d", a, len(requests))
		}
		for _, want := range []string{"/a", "/b", "/a"} {
			if got := <-requests; got != want {
				t.Fatalf("request = %q, want %q", got, want)
			}
		}
		var statuses []string
		for len(events) > 0 {
			event := <-events
			if event.DownloadID == "a" && event.Kind == EventStatus {
				statuses = append(statuses, string(event.Status))
			}
		}
		if got := strings.Join(statuses, ","); got != "queued,downloading,retry_wait,queued,downloading,completed" {
			t.Fatalf("unexpected status sequence %s", got)
		}
	})
}

func TestAutomaticRetryWaitsForQueueSpace(t *testing.T) {
	dir := t.TempDir()
	for _, action := range []string{"claim", "cancel queued", "pause retry", "cancel retry", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				paths := make(chan string, 4)
				client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					paths <- r.URL.Path
					if len(paths) == 1 {
						return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{"Retry-After": {"5"}}, Body: http.NoBody}, nil
					}
					if r.URL.Path == "/active" {
						select {
						case <-release:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				})}
				m := NewManager(1, client, dir, time.Minute)
				defer m.Shutdown()
				if err := m.ConfigureQueueLimit(1); err != nil {
					t.Fatal(err)
				}
				for _, id := range []string{"retry", "active", "queued"} {
					if err := m.Enqueue(id, "https://example.com/"+id, action+"-"+id); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()
				job, _ := m.Get("retry")
				if job.Status != model.StatusRetryWait || job.RetryCount != 1 || len(m.queue) != 1 || m.queue[0] != "queued" {
					t.Fatalf("retry = %+v, queue = %v", job, m.queue)
				}
				want := model.StatusCompleted
				var err error
				switch action {
				case "cancel queued":
					err = m.Cancel("queued")
					if len(m.queue) != 1 || m.queue[0] != "retry" {
						t.Fatalf("queue after cancellation = %v", m.queue)
					}
				case "pause retry":
					err = m.Pause("retry")
					want = model.StatusPaused
				case "cancel retry":
					err = m.Cancel("retry")
					want = model.StatusCanceled
				case "shutdown":
					m.Shutdown()
					want = model.StatusCanceled
				}
				if err != nil {
					t.Fatal(err)
				}
				close(release)
				synctest.Wait()
				job, _ = m.Get("retry")
				if job.Status != want || job.RetryCount != 1 {
					t.Fatalf("retry = %+v, want status %s after one retry", job, want)
				}
				if action == "claim" && (len(paths) != 4 || <-paths != "/retry" || <-paths != "/active" || <-paths != "/queued" || <-paths != "/retry") {
					t.Fatal("retry overtook the queued job")
				}
			})
		})
	}
}

func TestRetryDelayCombinesBackoffAndServerDelay(t *testing.T) {
	policy := config.DefaultRetryPolicy()
	now := time.Now()
	for _, tc := range []struct {
		header string
		min    time.Duration
		max    time.Duration
	}{
		{"invalid", 2 * time.Second, 4 * time.Second},
		{"1", 2 * time.Second, 4 * time.Second},
		{"120", policy.MaxDelay, policy.MaxDelay},
		{now.Add(10 * time.Second).UTC().Format(http.TimeFormat), 9 * time.Second, 10 * time.Second},
	} {
		err := &download.HTTPStatusError{StatusCode: http.StatusServiceUnavailable, RetryAfter: tc.header}
		delay := retryDelay(err, 3, policy, now)
		if delay < tc.min || delay > tc.max {
			t.Errorf("Retry-After %q gave %v, want between %v and %v", tc.header, delay, tc.min, tc.max)
		}
	}
}

func TestAutomaticRetryLimitAndManualReset(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return nil, syscall.ECONNRESET
		})}
		m := NewManager(1, client, dir, time.Second)
		defer m.Shutdown()
		if err := m.ConfigureRetries(config.RetryPolicy{MaxRetries: 2, InitialDelay: time.Second, MaxDelay: 2 * time.Second}); err != nil {
			t.Fatal(err)
		}
		if err := m.Enqueue("job", "https://example.com/file", "file.bin"); err != nil {
			t.Fatal(err)
		}
		for _, want := range []int32{3, 6} {
			time.Sleep(10 * time.Second)
			synctest.Wait()
			job, _ := m.Get("job")
			if attempts.Load() != want || job.Status != model.StatusFailed || job.RetryCount != 2 || !job.RetryAt.IsZero() {
				t.Fatalf("attempts = %d, job = %+v", attempts.Load(), job)
			}
			if want == 3 {
				if err := m.Retry("job"); err != nil {
					t.Fatal(err)
				}
			}
		}
	})
}

func TestInterruptAutomaticRetry(t *testing.T) {
	for _, action := range []string{"pause", "cancel", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				var attempts atomic.Int32
				client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					attempts.Add(1)
					return nil, syscall.ECONNRESET
				})}
				m := NewManager(1, client, dir, time.Second)
				defer m.Shutdown()
				if err := m.Enqueue("job", "https://example.com/file", "file.bin"); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				job, _ := m.Get("job")
				if job.Status != model.StatusRetryWait {
					t.Fatalf("job = %+v, want retry_wait", job)
				}
				switch action {
				case "pause":
					if err := m.Pause("job"); err != nil {
						t.Fatal(err)
					}
				case "cancel":
					if err := m.Cancel("job"); err != nil {
						t.Fatal(err)
					}
				case "shutdown":
					m.Shutdown()
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				job, _ = m.Get("job")
				if attempts.Load() != 1 || len(m.retryTimers) != 0 || (action == "pause" && job.Status != model.StatusPaused) ||
					(action != "pause" && job.Status != model.StatusCanceled) {
					t.Fatalf("after %s, attempts = %d, job = %+v", action, attempts.Load(), job)
				}
			})
		})
	}
}

func TestAutomaticRetryRestoresDeadlineAndResumesPartial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			header := http.Header{"Etag": {`"v1"`}}
			if attempts.Add(1) == 1 {
				return &http.Response{StatusCode: http.StatusOK, Header: header, ContentLength: 8,
					Body: io.NopCloser(io.MultiReader(readFunc(func(p []byte) (int, error) {
						time.Sleep(time.Second)
						return copy(p, "part"), io.EOF
					}), readFunc(func([]byte) (int, error) {
						return 0, syscall.ECONNRESET
					})))}, nil
			}
			if r.Header.Get("Range") != "bytes=4-" || r.Header.Get("If-Range") != `"v1"` {
				t.Errorf("unexpected resume headers: %v", r.Header)
			}
			header.Set("Content-Range", "bytes 4-7/8")
			return &http.Response{StatusCode: http.StatusPartialContent, Header: header, ContentLength: 4, Body: io.NopCloser(strings.NewReader("done"))}, nil
		})}
		open := func() *Manager {
			t.Helper()
			m, err := OpenPersistentManager(path, 1, client, dir, 10*time.Second, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			return m
		}
		m := open()
		defer m.Shutdown()
		if err := m.Enqueue("job", "https://example.com/file", "file.bin"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		m.Shutdown()
		snapshot, err := store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		job := snapshot.Jobs[0]
		if job.Status != model.StatusRetryWait || job.RetryCount != 1 || job.Checkpoint == nil || job.Checkpoint.WrittenBytes != 4 {
			t.Fatalf("saved retry = %+v", job)
		}
		restored := open()
		defer restored.Shutdown()
		if err := restored.StartQueued(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(job.RetryAt) - time.Nanosecond)
		synctest.Wait()
		if attempts.Load() != 1 {
			t.Fatalf("retry started before its saved deadline")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		done, _ := restored.Get("job")
		data, err := os.ReadFile(filepath.Join(dir, "file.bin"))
		if err != nil || string(data) != "partdone" || done.Status != model.StatusCompleted || done.RetryCount != 1 || attempts.Load() != 2 {
			t.Fatalf("retry = %+v, attempts = %d, data = %q, err = %v", done, attempts.Load(), data, err)
		}
	})
}

func TestDisabledRetriesPauseRestoredWait(t *testing.T) {
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "job", Status: model.StatusRetryWait, RetryCount: 1, RetryAt: time.Now().Add(time.Minute),
		}},
	}
	m, err := NewManagerFromSnapshot(1, nil, t.TempDir(), time.Second, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	policy := config.DefaultRetryPolicy()
	policy.MaxRetries = 0
	if err := m.ConfigureRetries(policy); err != nil {
		t.Fatal(err)
	}
	if err := m.StartQueued(); err != nil {
		t.Fatal(err)
	}
	job, _ := m.Get("job")
	if job.Status != model.StatusPaused || !job.RetryAt.IsZero() || job.RetryCount != 1 {
		t.Fatalf("job = %+v, want paused without a retry deadline", job)
	}
}
