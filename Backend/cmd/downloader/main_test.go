package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/api"
	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/engine"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestHTTPDiagnosticsOmitRequestDetails(t *testing.T) {
	var output strings.Builder
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	d := engine.HTTPDiagnostics{Logger: logger, Message: "HTTP server diagnostic"}
	report := []byte("GET /?token=private-query\r\nAuthorization: Bearer private-token\r\nCookie: private-cookie")
	if n, err := d.Write(report); err != nil || n != len(report) {
		t.Fatalf("diagnostic write = %d, %v", n, err)
	}
	if strings.Contains(output.String(), "private-") || !strings.Contains(output.String(), d.Message) {
		t.Fatal("HTTP diagnostic exposed request data or omitted its source")
	}
}

func TestQueueLimitAcrossRestartAndAPI(t *testing.T) {
	cfg, err := config.Load([]string{
		"-max-queued", "1", "-max-active", "1",
		"-download-dir", t.TempDir(), "-metadata-dir", t.TempDir(),
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.MetadataDir, store.SnapshotFilename)
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Queue:   []string{"first", "second"},
		Jobs: []store.JobRecord{
			{ID: "first", Status: model.StatusQueued},
			{ID: "second", Status: model.StatusQueued},
			{ID: "paused", Status: model.StatusPaused},
			{ID: "failed", Status: model.StatusFailed, RetryCount: 2},
		},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer origin.Close()
	downloads, err := engine.Open(cfg, origin.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer downloads.Shutdown()
	handler := api.NewHandler(downloads, "test-token", "")
	post := func(suffix, body string, want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/downloads"+suffix, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-token")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("POST %s returned %d %s, want %d", suffix, res.Code, res.Body, want)
		}
		if want == http.StatusServiceUnavailable && !strings.Contains(res.Body.String(), `"code":"queue_full"`) {
			t.Fatalf("unexpected error body: %s", res.Body)
		}
	}
	body := `{"source_url":"` + origin.URL + `/file","destination":"file.bin"}`
	post("", body, http.StatusServiceUnavailable)
	post("/first/cancel", "", http.StatusAccepted)
	post("", body, http.StatusServiceUnavailable)
	post("/paused/resume", "", http.StatusServiceUnavailable)
	post("/failed/retry", "", http.StatusServiceUnavailable)
	saved, err := store.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	failed, _ := downloads.Get("failed")
	paused, _ := downloads.Get("paused")
	if len(saved.Jobs) != 4 || len(downloads.List()) != 4 || !slices.Equal(saved.Queue, []string{"second"}) ||
		failed.Status != model.StatusFailed || failed.RetryCount != 2 || paused.Status != model.StatusPaused {
		t.Fatal("rejected requests changed the registry or saved queue")
	}
	post("/second/cancel", "", http.StatusAccepted)
	post("", body, http.StatusCreated)
}

func TestLoadDownloadManagerStartsEmptyWithoutSnapshot(t *testing.T) {
	cfg := config.Config{
		DownloadDir: t.TempDir(), MetadataDir: t.TempDir(),
		MaxActive: 1, TransferIdleTimeout: time.Second, CheckpointInterval: 5 * time.Second,
	}
	downloads, err := engine.Open(cfg, http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	defer downloads.Shutdown()
}

func TestLoadDownloadManagerRestoresInterruptedJob(t *testing.T) {
	cfg := config.Config{
		DownloadDir: t.TempDir(), MetadataDir: t.TempDir(),
		MaxActive: 1, TransferIdleTimeout: time.Second, CheckpointInterval: 5 * time.Second,
	}
	const partialName = ".download-interrupted.part"
	partialPath := filepath.Join(cfg.DownloadDir, partialName)
	if err := os.WriteFile(partialPath, []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{{
			ID: "interrupted", Status: model.StatusDownloading, Destination: "result.bin",
			Checkpoint: &store.CheckpointRecord{PartialPath: partialName, WrittenBytes: 4},
		}},
	}
	if err := store.Save(filepath.Join(cfg.MetadataDir, store.SnapshotFilename), snapshot); err != nil {
		t.Fatal(err)
	}

	downloads, err := engine.Open(cfg, http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	defer downloads.Shutdown()
	if err := downloads.Cancel("interrupted"); err != nil {
		t.Fatalf("cancel recovered job: %v", err)
	}
	if _, err := os.Stat(partialPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat canceled job's partial = %v, want os.ErrNotExist", err)
	}
}

func TestRunRejectsCorruptJobSnapshot(t *testing.T) {
	cfg := config.Config{
		DownloadDir: t.TempDir(), MetadataDir: t.TempDir(),
		MaxActive: 1, TransferIdleTimeout: time.Second, CheckpointInterval: 5 * time.Second,
		ListenAddress: "invalid",
	}
	if err := os.WriteFile(filepath.Join(cfg.MetadataDir, store.SnapshotFilename), []byte(`{"version":1`), 0o600); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	err := run(context.Background(), cfg, logger)
	var syntaxErr *json.SyntaxError
	if !errors.As(err, &syntaxErr) {
		t.Fatalf("run error = %v, want an error decoding the job snapshot", err)
	}
}

func TestRunStartsRestoredQueueInFIFOOrder(t *testing.T) {
	requests := make(chan string, 3)
	releaseFirst := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		select {
		case requests <- request.URL.Path:
		case <-request.Context().Done():
			return
		}
		switch request.URL.Path {
		case "/b":
			select {
			case <-releaseFirst:
				_, _ = io.WriteString(w, "data")
			case <-request.Context().Done():
			}
		case "/a":
			<-request.Context().Done()
		default:
			http.NotFound(w, request)
		}
	}))
	defer origin.Close()
	defer origin.CloseClientConnections()

	cfg, err := config.Load([]string{
		"-listen", "127.0.0.1:0", "-download-dir", t.TempDir(), "-metadata-dir", t.TempDir(),
		"-max-active", "1",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.MetadataDir, store.SnapshotFilename)
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{
			{ID: "a", SourceURL: origin.URL + "/a", Destination: "a.bin", Status: model.StatusQueued},
			{ID: "b", SourceURL: origin.URL + "/b", Destination: "b.bin", Status: model.StatusQueued},
			{ID: "paused", SourceURL: origin.URL + "/paused", Destination: "paused.bin", Status: model.StatusPaused},
		},
		Queue: []string{"b", "a"},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = run(ctx, cfg, logger)
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
			if runErr != nil {
				t.Errorf("backend error: %v", runErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for backend shutdown")
		}
	}()

	awaitRequest := func(want string) {
		t.Helper()
		select {
		case got := <-requests:
			if got != want {
				t.Fatalf("request = %q, want %q", got, want)
			}
		case <-done:
			t.Fatalf("backend exited before requesting %q: %v", want, runErr)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for request %q", want)
		}
	}
	checkSnapshot := func(wantQueue []string, wantStatuses map[string]model.Status) {
		t.Helper()
		saved, err := store.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(saved.Queue, wantQueue) {
			t.Errorf("saved queue = %v, want %v", saved.Queue, wantQueue)
		}
		if len(saved.Jobs) != len(wantStatuses) {
			t.Errorf("saved %d jobs, want %d", len(saved.Jobs), len(wantStatuses))
		}
		for _, job := range saved.Jobs {
			if want := wantStatuses[job.ID]; job.Status != want {
				t.Errorf("saved status for %q = %q, want %q", job.ID, job.Status, want)
			}
		}
	}

	awaitRequest("/b")
	checkSnapshot([]string{"a"}, map[string]model.Status{
		"a": model.StatusQueued, "b": model.StatusDownloading, "paused": model.StatusPaused,
	})
	close(releaseFirst)
	awaitRequest("/a")
	checkSnapshot(nil, map[string]model.Status{
		"a": model.StatusDownloading, "b": model.StatusCompleted, "paused": model.StatusPaused,
	})
}

func TestServeDrainsActiveRequestOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	started := make(chan struct{})
	release := make(chan struct{})
	shuttingDown := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = w.Write([]byte("finished"))
	})}
	defer server.Close()
	server.RegisterOnShutdown(func() { close(shuttingDown) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	result := make(chan error, 1)
	go func() {
		result <- serve(ctx, server, listener, config.Config{ShutdownTimeout: 3 * time.Second}, logger)
	}()
	clientResult := make(chan error, 1)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	go func() {
		resp, err := client.Get("http://" + listener.Addr().String())
		if err == nil {
			defer resp.Body.Close()
			var body []byte
			body, err = io.ReadAll(resp.Body)
			if err == nil && string(body) != "finished" {
				err = io.ErrUnexpectedEOF
			}
		}
		clientResult <- err
	}()
	// Release the handler even if a deadline assertion fails.
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	awaitSignal(t, started)
	cancel()
	awaitSignal(t, shuttingDown)
	select {
	case err := <-result:
		t.Fatalf("server exited before its active request finished: %v", err)
	default:
	}
	close(release)
	for _, ch := range []<-chan error{clientResult, result} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for graceful shutdown")
		}
	}
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server lifecycle event")
	}
}
