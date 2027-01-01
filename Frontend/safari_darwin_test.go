//go:build cgo

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/wailsapp/wails/v3/pkg/application"
)

func TestSafariHandoff(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	const content = "Safari download"
	var requests atomic.Int32
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.RawQuery != "key=a%2Fb" {
			t.Error("download query changed")
		}
		w.Header().Set("Content-Disposition", `attachment; filename="download.txt"`)
		_, _ = w.Write([]byte(content))
	}))
	defer source.Close()
	cfg := config.DefaultConfig()
	cfg.MetadataDir, cfg.DownloadDir = t.TempDir(), t.TempDir()
	service := &Downloads{cfg: cfg, app: application.New(application.Options{})}
	defer service.ServiceShutdown()
	client := http.Client{Timeout: 3 * time.Second}
	for attempt := range 2 {
		if err := service.ServiceStartup(t.Context(), application.ServiceOptions{}); err != nil {
			t.Fatal(err)
		}
		service.receiveSafariLink(id, func(requestID string, port int, token string) {
			for _, auth := range []string{"wrong", token} {
				link := source.URL + "/file?key=a%2Fb"
				req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/", port), strings.NewReader(link))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+auth)
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if auth != token {
					if resp.StatusCode != http.StatusForbidden {
						t.Fatal("invalid token accepted")
					}
					continue
				}
				var reply map[string]string
				if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&reply) != nil ||
					reply["jobId"] != id || reply["requestId"] != requestID {
					t.Fatalf("unexpected reply: %d %v", resp.StatusCode, reply)
				}
			}
		})
		deadline := time.Now().Add(5 * time.Second)
		for {
			job, err := service.Get(id)
			if err != nil || job.Status == "failed" || time.Now().After(deadline) {
				t.Fatalf("download failed: %+v %v", job, err)
			}
			if job.Status == "completed" {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if attempt == 0 {
			service.ServiceShutdown()
		}
	}
	data, err := os.ReadFile(filepath.Join(cfg.DownloadDir, "download.txt"))
	if err != nil || string(data) != content || requests.Load() != 1 {
		t.Fatalf("expected one completed download, got %d requests, %q, %v", requests.Load(), data, err)
	}
}
