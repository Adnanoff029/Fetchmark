package download

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestParallelTransferCheckpoint(t *testing.T) {
	for _, test := range []struct {
		name        string
		body        string
		wantMask    uint16
		wantWritten int64
	}{
		{name: "last range first", body: "hij", wantMask: 0b100, wantWritten: 3},
		{name: "extra byte", body: "hijk"},
		{name: "short body", body: "hi"},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/file", nil)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.CreateTemp(t.TempDir(), "partial-*.part")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				response := parallelTestResponse(r, "bytes 7-9/10", test.body)
				// Let the worker verify the actual body length after writing.
				response.ContentLength = -1
				return response, nil
			})}
			transfer := parallelTransfer{
				request:     request,
				client:      client,
				file:        file,
				idleTimeout: time.Second,
				checkpoint:  model.ResumeCheckpoint{TotalKnown: true, TotalBytes: 10, RangeCount: 3, IfRange: `"v1"`},
			}
			err = transfer.downloadRange(2, splitRanges(10, 3)[2])
			if (err != nil) != (test.wantMask == 0) {
				t.Fatalf("worker error = %v, want error = %v", err, test.wantMask == 0)
			}
			if got := transfer.checkpoint; got.CompletedMask != test.wantMask || got.WrittenBytes != test.wantWritten {
				t.Errorf("checkpoint = mask %03b, bytes %d, want %03b, %d",
					got.CompletedMask, got.WrittenBytes, test.wantMask, test.wantWritten)
			}
		})
	}
}

func TestDownloadParallelOutOfOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lastWritten := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			if r.Header.Get("Range") != "bytes=0-0" {
				t.Error("expected only the probe at the original URL")
			}
			http.Redirect(w, r, "/file", http.StatusFound)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		var contentRange, body string
		switch r.Header.Get("Range") {
		case "bytes=0-0":
			contentRange, body = "bytes 0-0/10", "a"
		case "bytes=0-4":
			select {
			case <-lastWritten:
			case <-r.Context().Done():
				return
			}
			contentRange, body = "bytes 0-4/10", "abcde"
		case "bytes=5-9":
			contentRange, body = "bytes 5-9/10", "fghij"
		default:
			t.Errorf("unexpected range %q", r.Header.Get("Range"))
			http.Error(w, "unexpected range", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Range", contentRange)
		w.WriteHeader(http.StatusPartialContent)
		io.WriteString(w, body)
	}))
	defer server.Close()

	dir := t.TempDir()
	var progress []int64
	err := DownloadParallel(ctx, server.Client(), server.URL+"/start", dir, "file", time.Second, 2, func(p Progress) {
		if !p.TotalKnown || p.TotalBytes != 10 {
			t.Errorf("unexpected total: %+v", p)
		}
		if len(progress) > 0 && p.DownloadedBytes <= progress[len(progress)-1] {
			t.Errorf("progress did not increase: %v then %d", progress, p.DownloadedBytes)
		}
		progress = append(progress, p.DownloadedBytes)
		if p.DownloadedBytes == 5 {
			close(lastWritten)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(progress) < 3 || progress[0] != 0 || progress[len(progress)-1] != 10 {
		t.Errorf("progress = %v", progress)
	}
	checkParallelOutput(t, dir, "abcdefghij")
}

func TestDownloadParallelSingleStream(t *testing.T) {
	for _, workers := range []int{1, 2} {
		dir := t.TempDir()
		var probes, full int
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.Header.Get("Range") {
			case "bytes=0-0":
				probes++
			case "":
				full++
			default:
				return nil, errors.New("unexpected worker request")
			}
			return textResponse(r, http.StatusOK, "single stream"), nil
		})}
		if err := DownloadParallel(t.Context(), client, "https://example.com/file", dir, "file", time.Second, workers, nil); err != nil {
			t.Fatal(err)
		}
		if probes != workers-1 || full != 1 {
			t.Errorf("%d workers: got %d probes and %d full requests", workers, probes, full)
		}
		checkParallelOutput(t, dir, "single stream")
	}
}

func TestDownloadParallelCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.Header.Get("Range") {
		case "bytes=0-0":
			return parallelTestResponse(r, "bytes 0-0/10", "a"), nil
		case "bytes=0-4":
			<-r.Context().Done()
			return nil, r.Context().Err()
		case "bytes=5-9":
			return parallelTestResponse(r, "bytes 5-9/10", "fghij"), nil
		default:
			return nil, errors.New("unexpected fallback")
		}
	})}
	err := DownloadParallel(ctx, client, "https://example.com/file", dir, "file", time.Second, 2, func(p Progress) {
		if p.DownloadedBytes > 0 {
			cancel()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("files after cancellation: %v, err: %v", entries, err)
	}
}

func parallelTestResponse(r *http.Request, contentRange, body string) *http.Response {
	response := textResponse(r, http.StatusPartialContent, body)
	response.Header.Set("ETag", `"v1"`)
	response.Header.Set("Content-Range", contentRange)
	return response
}

func TestDownloadParallelFallback(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		etag   string
	}{
		{name: "ignored range", status: http.StatusOK},
		{name: "changed validator", status: http.StatusPartialContent, etag: `"v2"`},
		{name: "unsatisfiable range", status: http.StatusRequestedRangeNotSatisfiable},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			dir := t.TempDir()
			started := make(chan struct{})
			stopped := make(chan struct{})
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				switch r.Header.Get("Range") {
				case "bytes=0-0":
					return parallelTestResponse(r, "bytes 0-0/10", "a"), nil
				case "bytes=0-4":
					close(started)
					<-r.Context().Done()
					close(stopped)
					return nil, r.Context().Err()
				case "bytes=5-9":
					select {
					case <-started:
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					response := textResponse(r, test.status, "fghij")
					response.Header.Set("ETag", test.etag)
					response.Header.Set("Content-Range", "bytes 5-9/10")
					return response, nil
				case "":
					select {
					case <-stopped:
					default:
						t.Error("fallback started before the other worker stopped")
					}
					if r.Header.Get("If-Range") != "" {
						t.Error("fallback retained the range validator")
					}
					entries, err := os.ReadDir(dir)
					if err != nil || len(entries) != 0 {
						t.Errorf("files before fallback: %v, err: %v", entries, err)
					}
					return textResponse(r, http.StatusOK, "fresh data"), nil
				default:
					return nil, errors.New("unexpected range")
				}
			})}
			if err := DownloadParallel(ctx, client, "https://example.com/file", dir, "file", time.Second, 2, nil); err != nil {
				t.Fatal(err)
			}
			checkParallelOutput(t, dir, "fresh data")
		})
	}
}

func TestDownloadParallelInvalidRanges(t *testing.T) {
	const expected = "bytes 5-9/10"
	for _, test := range []struct {
		name         string
		contentRange []string
		body         string
		wantErr      ErrorKind
	}{
		{name: "missing header", body: "fghij"},
		{name: "duplicate headers", contentRange: []string{expected, expected}, body: "fghij"},
		{name: "duplicate interval", contentRange: []string{"bytes 0-4/10"}, body: "abcde"},
		{name: "overlap", contentRange: []string{"bytes 4-8/10"}, body: "efghi"},
		{name: "gap", contentRange: []string{"bytes 6-9/10"}, body: "ghij"},
		{name: "invalid bounds", contentRange: []string{"bytes 5-10/10"}, body: "fghijk"},
		{name: "unknown total", contentRange: []string{"bytes 5-9/*"}, body: "fghij"},
		{name: "short body", contentRange: []string{expected}, body: "fghi", wantErr: KindProtocol},
		{name: "extra byte", contentRange: []string{expected}, body: "fghijk", wantErr: KindProtocol},
		{name: "invalid fallback", contentRange: []string{"bytes 5-9/11"}, body: "fghij", wantErr: KindHTTP},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			dir := t.TempDir()
			firstWritten := make(chan struct{})
			var fullRequests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("ETag", `"v1"`)
				switch r.Header.Get("Range") {
				case "bytes=0-0":
					w.Header().Set("Content-Range", "bytes 0-0/10")
					w.WriteHeader(http.StatusPartialContent)
					io.WriteString(w, "a")
				case "bytes=0-4":
					w.Header().Set("Content-Range", "bytes 0-4/10")
					w.WriteHeader(http.StatusPartialContent)
					io.WriteString(w, "abcde")
				case "bytes=5-9":
					// Ensure the partial already contains data when the second range fails.
					select {
					case <-firstWritten:
					case <-r.Context().Done():
						return
					}
					for _, value := range test.contentRange {
						w.Header().Add("Content-Range", value)
					}
					w.WriteHeader(http.StatusPartialContent)
					// Omit Content-Length so the worker must check the actual body size.
					w.(http.Flusher).Flush()
					io.WriteString(w, test.body)
				case "":
					fullRequests.Add(1)
					if r.Header.Get("If-Range") != "" {
						t.Error("fallback retained If-Range")
					}
					if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
						t.Errorf("files before fallback: %v, err: %v", entries, err)
					}
					if test.wantErr == KindHTTP {
						w.Header().Set("Content-Range", "bytes 0-4/10")
						w.WriteHeader(http.StatusPartialContent)
						io.WriteString(w, "abcde")
						return
					}
					io.WriteString(w, "ABCDEFGHIJ")
				default:
					t.Errorf("unexpected range %q", r.Header.Get("Range"))
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()

			var firstComplete bool
			err := DownloadParallel(ctx, server.Client(), server.URL, dir, "file", time.Second, 2, func(p Progress) {
				if !firstComplete && p.DownloadedBytes == 5 {
					firstComplete = true
					close(firstWritten)
				}
			})
			wantFull := int32(1)
			if test.wantErr == KindProtocol {
				wantFull = 0
			}
			if !firstComplete || fullRequests.Load() != wantFull {
				t.Fatalf("first range written = %v, full requests = %d, want %d", firstComplete, fullRequests.Load(), wantFull)
			}
			if test.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				checkParallelOutput(t, dir, "ABCDEFGHIJ")
				return
			}
			var transferErr *Error
			if !errors.As(err, &transferErr) || transferErr.Kind != test.wantErr {
				t.Fatalf("got %v, want %s error", err, test.wantErr)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("files after failure: %v, err: %v", entries, err)
			}
		})
	}
}

func TestDownloadParallelWorkerFailure(t *testing.T) {
	dir := t.TempDir()
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.Header.Get("Range") {
		case "bytes=0-0":
			return parallelTestResponse(r, "bytes 0-0/10", "a"), nil
		case "bytes=0-4":
			response := textResponse(r, http.StatusServiceUnavailable, "")
			response.Header.Set("Retry-After", "60")
			return response, nil
		case "bytes=5-9":
			return parallelTestResponse(r, "bytes 5-9/10", "fghij"), nil
		default:
			return nil, errors.New("unexpected fallback")
		}
	})}
	err := DownloadParallel(t.Context(), client, "https://example.com/file", dir, "file", time.Second, 2, nil)
	var status *HTTPStatusError
	if !IsRetryable(err) || !errors.As(err, &status) || status.RetryAfter != "60" {
		t.Fatalf("expected retryable response with Retry-After, got %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("files after failure: %v, err: %v", entries, err)
	}
}

func checkParallelOutput(t *testing.T, dir, want string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "file" {
		t.Fatalf("unexpected output files: %v, err: %v", entries, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "file"))
	if err != nil || string(data) != want {
		t.Fatalf("file contents = %q, err = %v, want %q", data, err, want)
	}
}
