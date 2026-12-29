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
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/api"
	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestHTTPDiagnosticsOmitRequestDetails(t *testing.T) {
	var output strings.Builder
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	d := httpDiagnostics{logger, "HTTP server diagnostic"}
	report := []byte("GET /?token=private-query\r\nAuthorization: Bearer private-token\r\nCookie: private-cookie")
	if n, err := d.Write(report); err != nil || n != len(report) {
		t.Fatalf("diagnostic write = %d, %v", n, err)
	}
	if strings.Contains(output.String(), "private-") || !strings.Contains(output.String(), d.message) {
		t.Fatal("HTTP diagnostic exposed request data or omitted its source")
	}
}

type redirectResponse string

func (target redirectResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		Request: req, StatusCode: http.StatusFound, Body: http.NoBody,
		Header: http.Header{"Location": {string(target)}},
	}, nil
}

func TestDownloadClientPublicOnly(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("public-only mode reached the loopback server")
	}))
	defer origin.Close()
	cfg, err := config.Load([]string{"-allow-private-network=false"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	client := newDownloadClient(cfg)
	defer client.CloseIdleConnections()
	transport := client.Transport.(*http.Transport)
	if transport.Proxy != nil {
		t.Fatal("public-only mode must resolve the destination directly")
	}
	// Simulate a public HTTPS response without using an external network.
	transport.RegisterProtocol("https", redirectResponse(origin.URL))
	for _, source := range []string{
		origin.URL,
		strings.Replace(origin.URL, "127.0.0.1", "localhost", 1),
		"https://example.com/redirect",
	} {
		dir := t.TempDir()
		err := download.Download(t.Context(), client, source, dir, "file", time.Second)
		var transferErr *download.Error
		if !errors.Is(err, download.ErrNonPublicAddress) || !errors.As(err, &transferErr) ||
			transferErr.Kind != download.KindValidation || download.IsRetryable(err) {
			t.Fatalf("download %s: expected non-retryable address rejection, got %v", source, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "file")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected destination after rejection: %v", err)
		}
	}
}

func TestDownloadClientLimitsConnectionsPerHost(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/third" {
			return
		}
		// Keep the connection busy after the client receives the headers.
		w.Header().Set("Content-Length", "1")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer origin.Close()

	cfg, err := config.Load(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	client := newDownloadClient(cfg)
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	holdConnection := func() *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	first := holdConnection()
	defer first.Body.Close()
	second := holdConnection()
	defer second.Body.Close()

	requested := make(chan struct{})
	trace := &httptrace.ClientTrace{GetConn: func(string) { close(requested) }}
	third, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, origin.URL+"/third", nil)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		resp, err := client.Do(third)
		if err == nil {
			err = resp.Body.Close()
		}
		result <- err
	}()
	select {
	case <-requested:
	case <-ctx.Done():
		t.Fatal("third request never asked for a connection")
	}
	select {
	case err := <-result:
		t.Fatalf("third request finished while both connections were in use: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := first.Body.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("third request did not finish after a connection was released")
	}
}

func TestDownloadClientLimitsConnectionsAcrossHosts(t *testing.T) {
	for _, protocol := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(protocol, func(t *testing.T) {
			release := make(chan struct{})
			first := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "1")
				w.(http.Flusher).Flush()
				select {
				case <-release:
					_, _ = io.WriteString(w, "x")
				case <-r.Context().Done():
				}
			}))
			first.EnableHTTP2 = protocol == "HTTP/2.0"
			if first.EnableHTTP2 {
				first.StartTLS()
			} else {
				first.Start()
			}
			defer first.Close()
			arrived := make(chan struct{}, 1)
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrived <- struct{}{}
			}))
			defer second.Close()

			cfg, err := config.Load([]string{"-max-conns", "1"}, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			client := newDownloadClient(cfg)
			defer client.CloseIdleConnections()
			if first.EnableHTTP2 {
				client.Transport.(*http.Transport).TLSClientConfig = first.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, first.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.Proto != protocol {
				t.Fatalf("protocol = %s, want %s", resp.Proto, protocol)
			}

			requested := make(chan struct{})
			trace := &httptrace.ClientTrace{GetConn: func(string) { close(requested) }}
			req, err = http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, second.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				resp, err := client.Do(req)
				if err == nil {
					err = resp.Body.Close()
				}
				result <- err
			}()
			awaitSignal(t, requested)
			select {
			case <-arrived:
				t.Fatal("second host received a request while the first connection was busy")
			case err := <-result:
				t.Fatalf("second request ended before the slot was released: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				t.Fatal(err)
			}
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("idle connection blocked the second host")
			}
		})
	}
}

func TestConnectionLimitReleasesSlots(t *testing.T) {
	dialErr := errors.New("dial failed")
	d := &limitedDialer{
		slots:     make(chan struct{}, 1),
		transport: &http.Transport{},
		dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == "fail" {
				return nil, dialErr
			}
			conn, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			return conn, nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := d.dialContext(ctx, "tcp", "fail"); !errors.Is(err, dialErr) {
		t.Fatalf("failed dial returned %v", err)
	}
	conn, err := d.dialContext(ctx, "tcp", "first")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waiting, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := d.dialContext(waiting, "tcp", "second"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting dial returned %v, want deadline exceeded", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := d.dialContext(ctx, "tcp", "second")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if err := conn.Close(); err != nil || len(d.slots) != 1 {
		t.Fatalf("duplicate close released another connection's slot, error = %v", err)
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
	downloads, err := loadDownloadManager(cfg, origin.Client())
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
	downloads, err := loadDownloadManager(cfg, http.DefaultClient)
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

	downloads, err := loadDownloadManager(cfg, http.DefaultClient)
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
