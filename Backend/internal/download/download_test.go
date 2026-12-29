package download

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func textResponse(r *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Status:        http.StatusText(status),
		Header:        make(http.Header),
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       r,
	}
}

func TestCheckpointFromResponse(t *testing.T) {
	tests := []struct {
		name          string
		contentLength int64
		etags         []string
		encodings     []string
		uncompressed  bool
		want          model.ResumeCheckpoint
	}{
		{
			name:          "strong ETag",
			contentLength: 10,
			etags:         []string{`"v1"`},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true, IfRange: `"v1"`},
		},
		{
			name:  "empty file with weak ETag",
			etags: []string{`W/"v1"`},
			want:  model.ResumeCheckpoint{TotalKnown: true},
		},
		{
			name:          "unknown size without ETag",
			contentLength: -1,
		},
		{
			name:          "repeated ETag headers",
			contentLength: 10,
			etags:         []string{`"v1"`, `"v2"`},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true},
		},
		{
			name:          "combined ETag values",
			contentLength: 10,
			etags:         []string{`"v1", "v2"`},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true},
		},
		{
			name:          "comma inside a single tag",
			contentLength: -1,
			etags:         []string{`"v1,v2"`},
			want:          model.ResumeCheckpoint{IfRange: `"v1,v2"`},
		},
		{
			name:  "empty quoted tag",
			etags: []string{`""`},
			want:  model.ResumeCheckpoint{TotalKnown: true, IfRange: `""`},
		},
		{
			name:          "explicit identity encoding",
			contentLength: 10,
			etags:         []string{`"v1"`},
			encodings:     []string{"Identity"},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true, IfRange: `"v1"`},
		},
		{
			name:          "gzip encoding",
			contentLength: 10,
			etags:         []string{`"v1"`},
			encodings:     []string{"gzip"},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true},
		},
		{
			name:          "transport decompressed response",
			contentLength: -1,
			etags:         []string{`"v1"`},
			uncompressed:  true,
		},
		{
			name:          "repeated encoding headers",
			contentLength: 10,
			etags:         []string{`"v1"`},
			encodings:     []string{"identity", "identity"},
			want:          model.ResumeCheckpoint{TotalBytes: 10, TotalKnown: true},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := &http.Response{
				StatusCode:    http.StatusOK,
				Header:        make(http.Header),
				ContentLength: test.contentLength,
				Uncompressed:  test.uncompressed,
			}
			for _, etag := range test.etags {
				response.Header.Add("ETag", etag)
			}
			for _, encoding := range test.encodings {
				response.Header.Add("Content-Encoding", encoding)
			}

			if got := checkpointFromResponse(response); got != test.want {
				t.Errorf("checkpointFromResponse() = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestDownloadWithProgress(t *testing.T) {
	body := strings.Repeat("data", 32*1024)
	tests := []struct {
		name       string
		body       string
		totalBytes int64
		totalKnown bool
	}{
		{"known size", body, int64(len(body)), true},
		{"unknown size", body, -1, false},
		{"empty file", "", 0, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if got := r.Header.Values("Accept-Encoding"); len(got) != 0 {
					t.Errorf("Accept-Encoding = %q, want no explicit header", got)
				}
				response := textResponse(r, http.StatusOK, test.body)
				response.ContentLength = test.totalBytes
				return response, nil
			})}

			state := model.NewDownloadState(model.Download{Status: model.StatusDownloading})
			var updates []Progress
			err := DownloadWithProgress(t.Context(), client, "https://example.com/file", t.TempDir(), "file", 30*time.Second, func(update Progress) {
				updates = append(updates, update)
				var totalBytes *int64
				if update.TotalKnown {
					totalBytes = &update.TotalBytes
				}
				state.UpdateProgress(update.DownloadedBytes, totalBytes)
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(updates) == 0 {
				t.Fatal("missing initial progress update")
			}
			if updates[0].DownloadedBytes != 0 {
				t.Errorf("initial progress = %d, want 0", updates[0].DownloadedBytes)
			}
			if len(test.body) > 0 && len(updates) < 3 {
				t.Errorf("got %d updates, want an initial update and multiple write updates", len(updates))
			}
			for i, update := range updates {
				if update.TotalKnown != test.totalKnown || update.TotalBytes != test.totalBytes {
					t.Errorf("update %d has total %d (known: %t), want %d (known: %t)",
						i, update.TotalBytes, update.TotalKnown, test.totalBytes, test.totalKnown)
				}
				if i > 0 && update.DownloadedBytes <= updates[i-1].DownloadedBytes {
					t.Errorf("progress = %d after %d, want an increase", update.DownloadedBytes, updates[i-1].DownloadedBytes)
				}
			}
			if final := updates[len(updates)-1].DownloadedBytes; final != int64(len(test.body)) {
				t.Errorf("final progress = %d, want %d", final, len(test.body))
			}

			snapshot := state.Snapshot()
			if snapshot.DownloadedBytes != int64(len(test.body)) {
				t.Errorf("snapshot downloaded bytes = %d, want %d", snapshot.DownloadedBytes, len(test.body))
			}
			if snapshot.TotalBytes == nil {
				if test.totalKnown {
					t.Errorf("snapshot total is unknown, want %d", test.totalBytes)
				}
			} else if !test.totalKnown || *snapshot.TotalBytes != test.totalBytes {
				t.Errorf("snapshot total = %d, want %d (known: %t)", *snapshot.TotalBytes, test.totalBytes, test.totalKnown)
			}
		})
	}
}

func TestDownloadWithStatePublishesFinalSnapshot(t *testing.T) {
	const body = "downloaded content"
	dir := t.TempDir()
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if got := r.Header.Get("Accept-Encoding"); got != "identity" {
			t.Errorf("Accept-Encoding = %q, want %q", got, "identity")
		}
		return textResponse(r, http.StatusOK, body), nil
	})}
	state := model.NewDownloadState(model.Download{
		SourceURL:   "https://example.com/file",
		Destination: "file",
		Status:      model.StatusDownloading,
	})

	var snapshots []model.ProgressSnapshot
	var filePublished bool
	err := DownloadWithState(t.Context(), client, dir, state, 30*time.Second, func(snapshot model.ProgressSnapshot) {
		snapshots = append(snapshots, snapshot)
		contents, err := os.ReadFile(filepath.Join(dir, snapshot.Destination))
		filePublished = err == nil && string(contents) == body
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) < 2 {
		t.Fatalf("got %d snapshots, want at least the initial and final snapshots", len(snapshots))
	}
	if first := snapshots[0]; first.DownloadedBytes != 0 {
		t.Errorf("initial snapshot has %d downloaded bytes, want 0", first.DownloadedBytes)
	}
	final := snapshots[len(snapshots)-1]
	if final.DownloadedBytes != int64(len(body)) || final.TotalBytes == nil || *final.TotalBytes != int64(len(body)) {
		t.Errorf("final snapshot should report %d downloaded bytes and the same known total", len(body))
	}
	if !filePublished {
		t.Error("expected the completed file to be available when the final snapshot was published")
	}
}

func TestDownloadWithStateResumesPartial(t *testing.T) {
	const prefix = "abcd"
	const suffix = "efghij"
	const etag = `"v1"`
	const total = int64(len(prefix) + len(suffix))
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join("nested", ".download-test.part")
	destination := filepath.Join("nested", "file")
	if err := os.WriteFile(filepath.Join(dir, partial), []byte(prefix), 0o600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for name, want := range map[string]string{
			"Accept-Encoding": "identity",
			"Range":           "bytes=4-",
			"If-Range":        etag,
		} {
			if got := r.Header.Get(name); got != want {
				t.Errorf("%s = %q, want %q", name, got, want)
			}
		}
		w.Header().Set("ETag", etag)
		http.ServeContent(w, r, "file", time.Time{}, strings.NewReader(prefix+suffix))
	}))
	defer server.Close()
	state := model.NewDownloadState(model.Download{
		SourceURL:       server.URL,
		Destination:     destination,
		Status:          model.StatusDownloading,
		DownloadedBytes: int64(len(prefix)),
		Checkpoint: &model.ResumeCheckpoint{
			PartialPath:  partial,
			WrittenBytes: int64(len(prefix)),
			IfRange:      etag,
			ResponseURL:  server.URL,
		},
	})

	var snapshots []model.ProgressSnapshot
	err := DownloadWithState(t.Context(), server.Client(), dir, state, 30*time.Second, func(snapshot model.ProgressSnapshot) {
		snapshots = append(snapshots, snapshot)
	})
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, destination)); err != nil || string(data) != prefix+suffix {
		t.Errorf("published file = %q, error = %v, want %q", data, err, prefix+suffix)
	}
	if _, err := os.Stat(filepath.Join(dir, partial)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat retained partial: %v, want file not found", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("expected a final progress snapshot")
	}
	last := snapshots[len(snapshots)-1]
	if last.DownloadedBytes != total || last.TotalBytes == nil || *last.TotalBytes != total {
		t.Errorf("final snapshot = %+v, want %d downloaded bytes and a known total of %d", last, total, total)
	}
}

func TestDownloadWithStateRecoversPartialWithExtraBytes(t *testing.T) {
	const (
		sourceURL   = "https://example.com/file"
		partial     = ".download-recovery.part"
		destination = "file"
		initial     = "abcdTAIL"
		complete    = "abcd123"
		validator   = `"v1"`
	)
	for _, test := range []struct {
		name     string
		hardLink bool
		badRange bool
	}{
		{name: "valid range trims the tail"},
		{name: "published hard link is preserved", hardLink: true},
		{name: "invalid range leaves the tail until fallback", badRange: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			partialPath := filepath.Join(dir, partial)
			finalPath := filepath.Join(dir, destination)
			if err := os.WriteFile(partialPath, []byte(initial), 0o600); err != nil {
				t.Fatal(err)
			}
			if test.hardLink {
				if err := os.Link(partialPath, finalPath); err != nil {
					t.Fatal(err)
				}
			}

			requests := 0
			client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
				requests++
				data, err := os.ReadFile(partialPath)
				if err != nil || string(data) != initial {
					t.Errorf("partial before response %d = %q, error = %v, want %q", requests, data, err, initial)
				}
				if requests > 1 {
					if got := request.Header.Get("Range"); got != "" {
						t.Errorf("fallback Range = %q, want none", got)
					}
					return textResponse(request, http.StatusOK, complete), nil
				}
				if got := request.Header.Get("Range"); got != "bytes=4-" {
					t.Errorf("Range = %q, want bytes=4-", got)
				}
				response := textResponse(request, http.StatusPartialContent, "123")
				response.Header.Set("ETag", validator)
				response.Header.Set("Content-Range", "bytes 4-6/7")
				if test.badRange {
					response.Header.Set("Content-Range", "bytes 5-6/7")
				}
				return response, nil
			})}
			state := model.NewDownloadState(model.Download{
				SourceURL: sourceURL, Destination: destination, Status: model.StatusDownloading,
				Checkpoint: &model.ResumeCheckpoint{
					PartialPath: partial, WrittenBytes: 4, TotalBytes: 7, TotalKnown: true,
					IfRange: validator, ResponseURL: sourceURL,
				},
			})
			err := DownloadWithState(t.Context(), client, dir, state, time.Second, nil)
			if test.hardLink {
				if !errors.Is(err, os.ErrExist) || requests != 1 {
					t.Fatalf("download error = %v, requests = %d, want os.ErrExist and one request", err, requests)
				}
				for _, path := range []string{partialPath, finalPath} {
					if data, err := os.ReadFile(path); err != nil || string(data) != initial {
						t.Errorf("contents of %q = %q, error = %v, want %q", path, data, err, initial)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantRequests := 1
			if test.badRange {
				wantRequests = 2
			}
			if requests != wantRequests {
				t.Errorf("requests = %d, want %d", requests, wantRequests)
			}
			if data, err := os.ReadFile(finalPath); err != nil || string(data) != complete {
				t.Errorf("published file = %q, error = %v, want %q", data, err, complete)
			}
			if _, err := os.Stat(partialPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("stat retained partial = %v, want os.ErrNotExist", err)
			}
		})
	}
}

func TestDownloadWithStateRestartsOnFullResponse(t *testing.T) {
	const prefix = "abcd"
	const replacement = "0123456789"
	const oldETag = `"v1"`
	const partial = ".download-test.part"
	const destination = "file"
	const existing = "existing file"
	for _, test := range []struct {
		name           string
		length         int64
		hasDestination bool
		wantErr        error
	}{
		{name: "full replacement", length: int64(len(replacement))},
		{name: "truncated replacement", length: int64(len(replacement)) + 1, wantErr: io.ErrUnexpectedEOF},
		{name: "existing destination", length: int64(len(replacement)), hasDestination: true, wantErr: os.ErrExist},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			partialPath := filepath.Join(dir, partial)
			finalPath := filepath.Join(dir, destination)
			if err := os.WriteFile(partialPath, []byte(prefix), 0o600); err != nil {
				t.Fatal(err)
			}
			if test.hasDestination {
				if err := os.WriteFile(finalPath, []byte(existing), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			state := model.NewDownloadState(model.Download{
				SourceURL:       "https://example.com/file",
				Destination:     destination,
				Status:          model.StatusDownloading,
				DownloadedBytes: int64(len(prefix)),
				Checkpoint: &model.ResumeCheckpoint{
					PartialPath:  partial,
					WrittenBytes: int64(len(prefix)),
					IfRange:      oldETag,
				},
			})
			requests := 0
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				requests++
				if got := r.Header.Get("Range"); got != "bytes=4-" {
					t.Errorf("Range = %q, want bytes=4-", got)
				}
				if got := r.Header.Get("If-Range"); got != oldETag {
					t.Errorf("If-Range = %q, want %q", got, oldETag)
				}
				response := textResponse(r, http.StatusOK, replacement)
				response.ContentLength = test.length
				response.Header.Set("ETag", `"v2"`)
				return response, nil
			})}

			var snapshots []model.ProgressSnapshot
			err := DownloadWithState(t.Context(), client, dir, state, 30*time.Second, func(snapshot model.ProgressSnapshot) {
				snapshots = append(snapshots, snapshot)
			})
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("download error = %v, want %v", err, test.wantErr)
			}
			if requests != 1 {
				t.Errorf("sent %d GET requests, want 1", requests)
			}
			if len(snapshots) == 0 || snapshots[0].DownloadedBytes != 0 {
				t.Errorf("expected fallback progress to start at byte zero, got %+v", snapshots)
			}

			data, err := os.ReadFile(partialPath)
			if test.wantErr == nil {
				if !errors.Is(err, os.ErrNotExist) {
					t.Errorf("read old partial: %v, want file not found", err)
				}
			} else if err != nil || string(data) != prefix {
				t.Errorf("old partial = %q, error = %v, want %q", data, err, prefix)
			}

			data, err = os.ReadFile(finalPath)
			switch {
			case test.hasDestination:
				if err != nil || string(data) != existing {
					t.Errorf("existing destination = %q, error = %v, want %q", data, err, existing)
				}
			case test.wantErr != nil:
				if !errors.Is(err, os.ErrNotExist) {
					t.Errorf("read final file after error: %v, want file not found", err)
				}
			default:
				if err != nil || string(data) != replacement {
					t.Errorf("published file = %q, error = %v, want %q", data, err, replacement)
				}
			}
		})
	}
}

func TestDownloadWithStateRetriesUnusableRange(t *testing.T) {
	const partial = ".download-test.part"
	const fullBody = "0123456789"
	for _, test := range []struct {
		name         string
		status       int
		contentRange string
		body         string
		etag         string
	}{
		{name: "unsatisfiable range", status: http.StatusRequestedRangeNotSatisfiable, contentRange: "bytes */4"},
		{name: "malformed range", status: http.StatusPartialContent, contentRange: "bytes 3-9/10", body: "3456789"},
		{name: "different validator", status: http.StatusPartialContent, contentRange: "bytes 4-9/10", body: "456789", etag: `"v2"`},
		{name: "short range body", status: http.StatusPartialContent, contentRange: "bytes 4-9/10", body: "45678"},
		{name: "oversized range body", status: http.StatusPartialContent, contentRange: "bytes 4-9/10", body: "4567890"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			partialPath := filepath.Join(dir, partial)
			if err := os.WriteFile(partialPath, []byte("abcd"), 0o600); err != nil {
				t.Fatal(err)
			}
			state := model.NewDownloadState(model.Download{
				SourceURL: "https://example.com/file", Destination: "file", Status: model.StatusDownloading,
				Checkpoint: &model.ResumeCheckpoint{PartialPath: partial, WrittenBytes: 4, IfRange: `"v1"`},
			})
			requests := 0
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				requests++
				switch requests {
				case 1:
					if r.Header.Get("Range") != "bytes=4-" || r.Header.Get("If-Range") != `"v1"` {
						t.Errorf("first request lacks the saved range and validator: %v", r.Header)
					}
					response := textResponse(r, test.status, test.body)
					response.ContentLength = -1
					response.Header.Set("Content-Range", test.contentRange)
					if test.etag != "" {
						response.Header.Set("ETag", test.etag)
					}
					return response, nil
				case 2:
					if r.Header.Get("Range") != "" || r.Header.Get("If-Range") != "" || r.Header.Get("Accept-Encoding") != "identity" {
						t.Errorf("unexpected restart headers: %v", r.Header)
					}
					if data, err := os.ReadFile(partialPath); err != nil || string(data) != "abcd" {
						t.Errorf("old partial during restart = %q, error = %v", data, err)
					}
					return textResponse(r, http.StatusOK, fullBody), nil
				default:
					t.Fatal("sent more than one fallback request")
					return nil, errors.New("unexpected request")
				}
			})}

			if err := DownloadWithState(t.Context(), client, dir, state, time.Second, nil); err != nil {
				t.Fatal(err)
			}
			if requests != 2 {
				t.Errorf("GET requests = %d, want 2", requests)
			}
			if data, err := os.ReadFile(filepath.Join(dir, "file")); err != nil || string(data) != fullBody {
				t.Errorf("published file = %q, error = %v, want %q", data, err, fullBody)
			}
			if _, err := os.Stat(partialPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("stat old partial = %v, want file not found", err)
			}
		})
	}
}

func TestDownloadWithStateScopesRangeToSavedURL(t *testing.T) {
	const partial = ".download-test.part"
	const source = "https://example.com/source"
	const savedURL = "https://example.com/saved"
	const movedURL = "https://example.com/moved"
	const replacement = "0123456789"
	for _, target := range []string{savedURL, movedURL} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, partial), []byte("abcd"), 0o600); err != nil {
				t.Fatal(err)
			}
			state := model.NewDownloadState(model.Download{
				SourceURL: source, Destination: "file", Status: model.StatusDownloading,
				Checkpoint: &model.ResumeCheckpoint{
					PartialPath: partial, WrittenBytes: 4, IfRange: `"v1"`, ResponseURL: savedURL,
				},
			})
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.String() == source {
					if r.Header.Get("Range") != "" || r.Header.Get("If-Range") != "" {
						t.Errorf("sent range headers to the redirect source: %v", r.Header)
					}
					response := textResponse(r, http.StatusFound, "")
					response.Header.Set("Location", target)
					return response, nil
				}
				if target == savedURL {
					if r.Header.Get("Range") != "bytes=4-" || r.Header.Get("If-Range") != `"v1"` {
						t.Errorf("saved URL missing range headers: %v", r.Header)
					}
					response := textResponse(r, http.StatusPartialContent, "efghij")
					response.Header.Set("Content-Range", "bytes 4-9/10")
					return response, nil
				}
				if r.Header.Get("Range") != "" || r.Header.Get("If-Range") != "" {
					t.Errorf("sent range headers to a different target: %v", r.Header)
				}
				return textResponse(r, http.StatusOK, replacement), nil
			})}

			if err := DownloadWithState(t.Context(), client, dir, state, time.Second, nil); err != nil {
				t.Fatal(err)
			}
			want := replacement
			if target == savedURL {
				want = "abcdefghij"
			}
			if data, err := os.ReadFile(filepath.Join(dir, "file")); err != nil || string(data) != want {
				t.Errorf("published file = %q, error = %v, want %q", data, err, want)
			}
		})
	}
}

func TestDownloadPauseBeforePartialFile(t *testing.T) {
	for _, test := range []struct {
		name         string
		startRequest bool
	}{
		{name: "before request"},
		{name: "during request", startRequest: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if !test.startRequest {
				cancel(ErrPauseRequested)
			}
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if !test.startRequest {
					t.Fatal("request started after pause")
				}
				cancel(ErrPauseRequested)
				return nil, r.Context().Err()
			})}
			state := model.NewDownloadState(model.Download{
				SourceURL:   "https://example.com/file",
				Destination: "file",
				Status:      model.StatusPausing,
			})

			err := DownloadWithState(ctx, client, dir, state, 30*time.Second, nil)
			if !errors.Is(err, ErrPauseRequested) {
				t.Fatalf("download error = %v, want ErrPauseRequested", err)
			}
			snapshot := state.Snapshot()
			if snapshot.Status != model.StatusPaused || snapshot.Checkpoint == nil ||
				*snapshot.Checkpoint != (model.ResumeCheckpoint{}) {
				t.Fatalf("expected a paused job with an empty checkpoint, got %+v (checkpoint: %+v)", snapshot, snapshot.Checkpoint)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("expected an empty download directory, got %v", entries)
			}
		})
	}
}

func TestDownloadPauseRetainsPartialOnlyWithState(t *testing.T) {
	const sourceURL = "https://example.com/file"
	const destination = "file"
	const partial = "first chunk"
	const etag = `"v1"`

	for _, test := range []struct {
		name      string
		withState bool
	}{
		{name: "state-backed transfer", withState: true},
		{name: "plain progress transfer"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			reader, writer := io.Pipe()
			defer reader.Close()
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        http.Header{"Etag": {etag}},
					Body:          reader,
					ContentLength: int64(len(partial)) * 2,
					Request:       r,
				}, nil
			})}

			go func() {
				if _, err := io.WriteString(writer, partial); err != nil {
					writer.CloseWithError(err)
					return
				}
				cancel(ErrPauseRequested)
				writer.CloseWithError(ErrPauseRequested)
			}()

			state := model.NewDownloadState(model.Download{
				SourceURL: sourceURL, Destination: destination, Status: model.StatusPausing,
			})
			var err error
			if test.withState {
				err = DownloadWithState(ctx, client, dir, state, 30*time.Second, nil)
			} else {
				err = DownloadWithProgress(ctx, client, sourceURL, dir, destination, 30*time.Second, func(Progress) {})
			}
			if !errors.Is(err, ErrPauseRequested) {
				t.Fatalf("download error = %v, want ErrPauseRequested", err)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if !test.withState {
				if len(entries) != 0 {
					t.Fatalf("plain transfer left files behind: %v", entries)
				}
				return
			}
			snapshot := state.Snapshot()
			checkpoint := snapshot.Checkpoint
			if snapshot.Status != model.StatusPaused || checkpoint == nil {
				t.Fatalf("expected a paused job with a checkpoint, got %+v", snapshot)
			}
			if checkpoint.WrittenBytes != int64(len(partial)) || checkpoint.IfRange != etag {
				t.Fatalf("unexpected checkpoint: %+v", checkpoint)
			}
			if len(entries) != 1 || entries[0].Name() != checkpoint.PartialPath || checkpoint.PartialPath == destination {
				t.Fatalf("expected only the checkpoint file %q, got %v", checkpoint.PartialPath, entries)
			}
			body, err := os.ReadFile(filepath.Join(dir, checkpoint.PartialPath))
			if err != nil || string(body) != partial {
				t.Fatalf("partial file = %q, error = %v, want %q", body, err, partial)
			}
		})
	}
}

func TestValidateURL(t *testing.T) {
	for _, source := range []string{
		"http://example.com/file", "https://example.com/file?q=1",
		"HTTP://example.com/file", "http://localhost:8080/file", "http://[::1]:8080/file",
	} {
		if err := ValidateURL(source); err != nil {
			t.Errorf("rejected %q: %v", source, err)
		}
	}
	for _, source := range []string{
		"", "/file", "//example.com/file", "file:///tmp/file", "ftp://example.com/file",
		"https:///file", "http:example.com/file", "http://:8080/file", "http://exa mple.com",
		"http://example.com:", "http://example.com:0", "http://example.com:65536",
		"http://example.com:bad", "https://example.com/%zz",
		"http://[invalid]/file", "http://::1/file",
	} {
		if err := ValidateURL(source); err == nil {
			t.Errorf("accepted invalid URL %q", source)
		}
	}
}

func TestDownloadRejectsInvalidInputBeforeNetwork(t *testing.T) {
	root := t.TempDir()
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Fatal("invalid input must not send a request")
		return nil, errors.New("unexpected network request")
	})}
	for _, destination := range []string{"", ".", "..", "../escape", "nested/../../escape", filepath.Join(root, "absolute"), `..\escape`, "bad\x00name"} {
		t.Run(destination, func(t *testing.T) {
			if err := Download(context.Background(), client, "https://example.com/file", root, destination, 30*time.Second); err == nil {
				t.Fatal("accepted invalid destination")
			}
		})
	}
	if err := Download(context.Background(), client, "ftp://example.com/file", root, "file", 30*time.Second); err == nil {
		t.Fatal("accepted FTP URL")
	}
	if err := Download(context.Background(), client, "https://example.com/file", "", "file", 30*time.Second); err == nil {
		t.Fatal("accepted empty download directory")
	}
}

func TestDownloadNestedDestinationAndNoOverwrite(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return textResponse(r, http.StatusOK, "hello"), nil
	})}
	destination := filepath.Join("nested", "file.txt")
	if err := Download(context.Background(), client, "https://example.com/file", root, destination, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, destination)
	body, err := os.ReadFile(path)
	if err != nil || string(body) != "hello" {
		t.Fatalf("body=%q, err=%v", body, err)
	}
	if err := os.WriteFile(path, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Download(context.Background(), client, "https://example.com/file", root, destination, 30*time.Second); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected destination-exists error, got %v", err)
	} else {
		requireErrorKind(t, err, KindFilesystem)
	}
	body, err = os.ReadFile(path)
	if err != nil || string(body) != "keep me" {
		t.Fatalf("existing file changed: body=%q, err=%v", body, err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatalf("temporary files left behind: entries=%v, err=%v", entries, err)
	}
}

func TestDownloadRejectsSymlinkEscape(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Fatal("escaping destination must be rejected before the request")
		return nil, errors.New("unexpected network request")
	})}
	if err := Download(context.Background(), client, "https://example.com/file", root, "escape/file", 30*time.Second); err == nil {
		t.Fatal("accepted symlink outside download directory")
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 0 {
		t.Fatalf("outside directory changed: entries=%v, err=%v", entries, err)
	}
}

func TestDownloadDoesNotReplaceDestinationSymlink(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "original")
	if err := os.WriteFile(outside, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "file")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return textResponse(r, http.StatusOK, "replacement"), nil
	})}
	if err := Download(context.Background(), client, "https://example.com/file", root, "file", 30*time.Second); err == nil {
		t.Fatal("accepted existing destination symlink")
	}
	body, err := os.ReadFile(outside)
	if err != nil || string(body) != "keep me" {
		t.Fatalf("external file changed: body=%q, err=%v", body, err)
	}
}

func TestDownloadValidatesRedirects(t *testing.T) {
	for _, target := range []string{"ftp://example.com/file", "https://example.com:65536/file"} {
		t.Run(target, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				resp := textResponse(r, http.StatusFound, "")
				resp.Header.Set("Location", target)
				return resp, nil
			})}
			err := Download(context.Background(), client, "https://example.com/start", t.TempDir(), "file", 30*time.Second)
			requireErrorKind(t, err, KindValidation)
			if err == nil || !strings.Contains(err.Error(), "invalid redirect") || calls != 1 {
				t.Fatalf("err=%v, requests=%d; expected redirect rejected before sending", err, calls)
			}
		})
	}
}

func TestDownloadPreservesRedirectPolicy(t *testing.T) {
	want := errors.New("custom redirect policy")
	calls := 0
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls > 10 {
				return nil, errors.New("redirect limit bypassed")
			}
			resp := textResponse(r, http.StatusFound, "")
			resp.Header.Set("Location", "https://example.com/next")
			return resp, nil
		}),
		CheckRedirect: func(*http.Request, []*http.Request) error { return want },
	}
	if err := Download(context.Background(), client, "https://example.com/start", t.TempDir(), "file", 30*time.Second); !errors.Is(err, want) {
		t.Fatalf("custom redirect policy not preserved: %v", err)
	} else {
		requireErrorKind(t, err, KindRedirect)
	}
	for _, policy := range []struct {
		name  string
		check func(*http.Request, []*http.Request) error
	}{
		{name: "default"},
		{name: "permissive callback", check: func(*http.Request, []*http.Request) error { return nil }},
	} {
		t.Run(policy.name, func(t *testing.T) {
			calls = 0
			client.CheckRedirect = policy.check
			err := Download(t.Context(), client, "https://example.com/start", t.TempDir(), "file", time.Second)
			requireErrorKind(t, err, KindRedirect)
			if calls != 10 {
				t.Fatalf("requests = %d, want 10", calls)
			}
			if (client.CheckRedirect == nil) != (policy.check == nil) {
				t.Fatal("Download changed the shared client")
			}
		})
	}
	calls = 0
	client.CheckRedirect = func(req *http.Request, _ []*http.Request) error {
		req.URL.Scheme = "ftp"
		return nil
	}
	err := Download(t.Context(), client, "https://example.com/start", t.TempDir(), "file", time.Second)
	requireErrorKind(t, err, KindValidation)
	if calls != 1 {
		t.Fatalf("sent %d requests after callback rewrote the target", calls)
	}
}

func TestDownloadTruncatedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("incomplete"))
	}))
	defer server.Close()

	dir := t.TempDir()
	err := Download(context.Background(), server.Client(), server.URL, dir, "file.txt", 30*time.Second)
	if err == nil {
		t.Fatal("expected an error for an incomplete response")
	}
	requireErrorKind(t, err, KindProtocol)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated response lost its underlying cause: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(entries) != 0 {
		t.Fatalf("download left files behind : %v", entries)
	}
}

func TestDownloadCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000000")
		_, _ = w.Write([]byte("starting download"))
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()

	dir := t.TempDir()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	result := make(chan error, 1)

	go func() {
		result <- Download(ctx, server.Client(), server.URL, dir, "file.txt", 30*time.Second)
	}()

	select {
	case <-started:
		cancel()
	case <-time.After(5 * time.Second):
		t.Fatal("download did not start")
	}

	select {
	case err := <-result:
		requireErrorKind(t, err, KindCanceled)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Cancelled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("downlaod did not stop after cancellation")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("download left files behind: %v", entries)
	}
}

func TestDownloadIdleTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000000")
		_, _ = w.Write([]byte("starting download"))
		w.(http.Flusher).Flush()
		// Leave the body incomplete until the client's idle timeout cancels it.
		<-r.Context().Done()
	}))
	defer server.Close()

	// The safety deadline bounds the test but must not cause the expected error.
	// Cancel before closing the server, including when an assertion fails.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	err := Download(ctx, server.Client(), server.URL, dir, "file.txt", 100*time.Millisecond)
	if !errors.Is(err, ErrTransferIdleTimeout) {
		t.Fatalf("expected transfer idle timeout, got %v", err)
	}
	requireErrorKind(t, err, KindTimeout)
	if ctx.Err() != nil {
		t.Fatalf("idle timeout must not cancel the parent context: %v", ctx.Err())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("stalled download left files behind: %v", entries)
	}
}

func TestDownloadContinuesWithProgress(t *testing.T) {
	const (
		idleTimeout = time.Second
		interval    = 100 * time.Millisecond
		chunks      = 20
		payload     = "data"
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(chunks*len(payload)))
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range chunks {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
			}
			if _, err := io.WriteString(w, payload); err != nil {
				return
			}
			// Deliver each small chunk immediately instead of buffering the body
			// until the handler returns. Individual waits stay below the timeout.
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()
	client := server.Client()
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()

	started := time.Now()
	err := Download(ctx, client, server.URL, dir, "file.txt", idleTimeout)
	if err != nil {
		t.Fatalf("download with continued progress failed: %v", err)
	}
	if elapsed := time.Since(started); elapsed <= idleTimeout {
		t.Fatalf("test transfer lasted %v; it must exceed the %v idle timeout", elapsed, idleTimeout)
	}
	if ctx.Err() != nil {
		t.Fatalf("parent context should remain active: %v", ctx.Err())
	}
	body, err := os.ReadFile(filepath.Join(dir, "file.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Repeat(payload, chunks); string(body) != want {
		t.Fatalf("downloaded contents = %q, want %q", body, want)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "file.txt" {
		t.Fatalf("expected only the completed file, got %v", entries)
	}
}

func TestDownloadRejectsInvalidIdleTimeout(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Fatal("invalid idle timeout must be rejected before sending a request")
		return nil, errors.New("unexpected request")
	})}
	for _, timeout := range []time.Duration{0, -time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			if err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file.txt", timeout); err == nil {
				t.Fatal("expected an error for a non-positive transfer idle timeout")
			}
		})
	}
}

func TestDownloadRejectsHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "file not found", http.StatusNotFound)
	}))
	defer server.Close()

	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	err := Download(ctx, server.Client(), server.URL, dir, "file.txt", 30*time.Second)

	if err == nil {
		t.Fatal("expected an error for HTTP 404")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("HTTP error left file behind : %v", entries)
	}

}

func TestDownloadUnknownLength(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("Hello World"))
	}))
	defer server.Close()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	err := Download(ctx, server.Client(), server.URL, dir, "file.txt", 30*time.Second)
	if err != nil {
		t.Fatalf("Download Failed : %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "file.txt"))
	if err != nil {
		t.Fatal(err)
	}

	if string(body) != "Hello World" {
		t.Fatalf("Unexpected content : %q", body)
	}
}

func TestDownloadLargeFile(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(64*1024*1024))
		buffer := make([]byte, 32*1024)
		for range 2048 {
			if _, err := w.Write(buffer); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	err := Download(ctx, server.Client(), server.URL, dir, "file.txt", 30*time.Second)
	if err != nil {
		t.Fatalf("download failed : %v", err)
	}

	info, err := os.Stat(filepath.Join(dir, "file.txt"))
	if err != nil {
		t.Fatalf("Unexpected error : %v", err)
	}

	if info.Size() != 64*1024*1024 {
		t.Fatalf("File size is not correct : %v", info.Size())
	}

}
