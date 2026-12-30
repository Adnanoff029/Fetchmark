package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/wailsapp/wails/v3/pkg/application"
)

func TestDesktopFilenames(t *testing.T) {
	const content = "%PDF-1.7\nexample"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/pdf")
		switch r.URL.Path {
		case "/download":
			w.Header().Set("Content-Disposition", `attachment; filename="fallback.pdf"; filename*=UTF-8''R%C3%A9sum%C3%A9%20final.pdf`)
		case "/unsafe":
			w.Header().Set("Content-Disposition", `attachment; filename="../../Report"`)
		case "/redirect":
			http.Redirect(w, r, "/Annual%20report.pdf?token=private", http.StatusFound)
			return
		case "/c6a09b343e838b0747921a4a":
			w.Header().Set("Content-Type", "application/octet-stream")
		}
		_, _ = w.Write([]byte(content))
	}))
	defer server.Close()
	cfg := config.DefaultConfig()
	cfg.DownloadDir = t.TempDir()
	cfg.MetadataDir = t.TempDir()
	app := application.New(application.Options{})
	service := &Downloads{cfg: cfg, app: app}
	start := func() {
		if err := service.ServiceStartup(t.Context(), application.ServiceOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := service.List(); err != nil {
			t.Fatal(err)
		}
	}
	start()
	defer service.ServiceShutdown()
	cases := []struct{ path, override, want string }{
		{"/download", "", "Résumé final.pdf"},
		{"/download", "", "Résumé final (2).pdf"},
		{"/download", "custom.pdf", "custom.pdf"},
		{"/unsafe", "", "Report.pdf"},
		{"/redirect", "", "Annual report.pdf"},
		{"/c6a09b343e838b0747921a4a", "", "Download.pdf"},
		{"/", "", "Download (2).pdf"},
	}
	for _, tc := range cases {
		job, err := service.Add(server.URL+tc.path, tc.override, nil)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for job.Status != "completed" {
			if job.Status == "failed" || time.Now().After(deadline) {
				t.Fatalf("%s: unexpected status %s", tc.path, job.Status)
			}
			time.Sleep(10 * time.Millisecond)
			job, err = service.Get(job.ID)
			if err != nil {
				t.Fatal(err)
			}
		}
		if job.Destination != tc.want {
			t.Errorf("got %q, want %q", job.Destination, tc.want)
		}
		data, err := os.ReadFile(filepath.Join(cfg.DownloadDir, tc.want))
		if err != nil || string(data) != content {
			t.Fatalf("incorrect file %q: %v", tc.want, err)
		}
	}
	if requests.Load() != int32(len(cases)+1) {
		t.Errorf("expected only one GET per download and a redirect, got %d requests", requests.Load())
	}
	service.ServiceShutdown()
	start()
	jobs, err := service.List()
	if err != nil || len(jobs) != len(cases) {
		t.Fatalf("restore history: %v", err)
	}
	for i, job := range jobs {
		if job.Destination != cases[len(cases)-1-i].want {
			t.Errorf("restored wrong name %q", job.Destination)
		}
	}
}
