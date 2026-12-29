package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestEventsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		downloads := manager.NewManager(1, nil, "", 0)
		defer downloads.Shutdown()
		handler := NewHandler(downloads, testToken, testOrigin)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		request := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/events?token=private-query", nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		request.Header.Set("Cookie", "session=private-cookie")
		request.Header.Set("Origin", testOrigin)
		response := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			handler.ServeHTTP(response, request)
		}()
		synctest.Wait()
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "text/event-stream" ||
			response.Header().Get("Access-Control-Allow-Origin") != testOrigin ||
			!response.Flushed || response.Body.String() != ": connected\n\n" {
			t.Fatalf("stream start = %d %v %q", response.Code, response.Header(), response.Body)
		}

		total := int64(20)
		downloads.Publish(manager.Event{Kind: manager.EventProgress, DownloadID: "job", Progress: &model.ProgressSnapshot{
			Download: model.Download{
				SourceURL: "https://example.com/?token=private", Destination: "file.bin",
				Checkpoint:      &model.ResumeCheckpoint{PartialPath: "private.part"},
				DownloadedBytes: 10, TotalBytes: &total,
			},
			BytesPerSecond: 5, SpeedAvailable: true, PercentCompleted: 50, PercentAvailable: true,
			ETASeconds: 2, ETAAvailable: true,
		}})
		downloads.Publish(manager.Event{Kind: manager.EventProgress, DownloadID: "other", Progress: &model.ProgressSnapshot{}})
		downloads.Publish(manager.Event{Kind: manager.EventStatus, DownloadID: "job", Status: model.StatusPaused})
		downloads.Publish(manager.Event{Kind: manager.EventDeleted, DownloadID: "job"})
		synctest.Wait()
		time.Sleep(15 * time.Second)
		synctest.Wait()
		want := ": connected\n\n" +
			"event: progress\ndata: {\"id\":\"job\",\"downloaded_bytes\":10,\"total_bytes\":20,\"bytes_per_second\":5,\"percent_completed\":50,\"eta_seconds\":2}\n\n" +
			"event: progress\ndata: {\"id\":\"other\",\"downloaded_bytes\":0,\"total_bytes\":null}\n\n" +
			"event: status\ndata: {\"id\":\"job\",\"status\":\"paused\"}\n\n" +
			"event: deleted\ndata: {\"id\":\"job\"}\n\n" +
			": heartbeat\n\n"
		if got := response.Body.String(); got != want {
			t.Fatalf("stream = %q, want %q", got, want)
		}
		cancel()
		<-done
	})
}

func TestEventsAccessAndHead(t *testing.T) {
	handler := NewHandler(testDownloads{}, testToken, testOrigin)
	for _, tc := range []struct {
		method, token, origin string
		status                int
	}{
		{http.MethodGet, "", testOrigin, http.StatusUnauthorized},
		{http.MethodGet, testToken, "https://example.org", http.StatusForbidden},
		{http.MethodHead, testToken, testOrigin, http.StatusOK},
	} {
		request := httptest.NewRequest(tc.method, "/api/v1/events", nil)
		if tc.token != "" {
			request.Header.Set("Authorization", "Bearer "+tc.token)
		}
		request.Header.Set("Origin", tc.origin)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != tc.status {
			t.Fatalf("%s events = %d, want %d", tc.method, response.Code, tc.status)
		}
		if tc.method == http.MethodHead && (response.Body.Len() != 0 || response.Header().Get("Content-Type") != "text/event-stream") {
			t.Fatalf("HEAD events = %v %q", response.Header(), response.Body)
		}
	}
}
