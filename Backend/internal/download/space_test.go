package download

import (
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestDiskSpaceUnavailable(t *testing.T) {
	dir := t.TempDir()
	file, err := os.CreateTemp(dir, "partial")
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file.Name()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := checkDiskSpace(file, math.MaxInt64); err != nil {
		t.Fatalf("unavailable space estimate blocked transfer: %v", err)
	}
}

func TestInsufficientDiskSpace(t *testing.T) {
	for _, mode := range []string{"fresh", "resume"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			probe, err := os.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			_, known := fsstate.AvailableBytes(probe)
			probe.Close()
			if !known {
				t.Skip("filesystem does not report available space")
			}

			job := model.Download{SourceURL: "https://example.com/file", Destination: "file", Status: model.StatusDownloading}
			const partial = ".download-test.part"
			if mode == "resume" {
				if err := os.WriteFile(filepath.Join(dir, partial), []byte("data"), 0o600); err != nil {
					t.Fatal(err)
				}
				job.Checkpoint = &model.ResumeCheckpoint{PartialPath: partial, WrittenBytes: 4, IfRange: `"v1"`}
			}
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := textResponse(r, http.StatusOK, "")
				resp.ContentLength = math.MaxInt64
				resp.Body = io.NopCloser(readFunc(func([]byte) (int, error) {
					t.Fatal("read body despite insufficient space")
					return 0, io.EOF
				}))
				if mode == "resume" {
					resp.StatusCode = http.StatusPartialContent
					resp.Header.Set("Content-Range", "bytes 4-9223372036854775806/9223372036854775807")
					resp.ContentLength -= 4
				}
				return resp, nil
			})}
			err = DownloadWithState(t.Context(), client, dir, model.NewDownloadState(job), time.Second, nil)
			requireErrorKind(t, err, KindFilesystem)
			if !errors.Is(err, syscall.ENOSPC) || IsRetryable(err) {
				t.Fatalf("expected permanent disk-full error, got %v", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "fresh" && len(entries) != 0 {
				t.Fatalf("fresh transfer left files: %v", entries)
			}
			if mode == "resume" {
				data, err := os.ReadFile(filepath.Join(dir, partial))
				if err != nil || len(entries) != 1 || string(data) != "data" {
					t.Fatalf("resume changed partial: %q, entries %v, error %v", data, entries, err)
				}
			}
		})
	}
}
