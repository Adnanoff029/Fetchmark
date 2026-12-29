package download

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestFreshDownloadEmitsCheckpointBeforeEOF(t *testing.T) {
	const sourceURL = "https://example.com/file"
	const interval = 5 * time.Second
	const validator = `"v1"`
	dir := t.TempDir()
	destination := filepath.Join("nested", "file.bin")
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		body, source := io.Pipe()
		defer body.Close()
		defer source.Close()
		client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:    http.StatusOK,
				Header:        http.Header{"Etag": {validator}},
				Body:          body,
				ContentLength: 12,
				Request:       request,
			}, nil
		})}
		var checkpoints []model.ResumeCheckpoint
		save := func(checkpoint model.ResumeCheckpoint) error {
			checkpoints = append(checkpoints, checkpoint)
			return nil
		}
		state := model.NewDownloadState(model.Download{
			SourceURL: sourceURL, Destination: destination, Status: model.StatusDownloading,
		})
		result := make(chan error, 1)
		go func() {
			result <- DownloadWithStateAndCheckpoints(context.Background(), client, dir, state,
				time.Minute, nil, interval, save, nil, nil)
		}()

		if _, err := io.WriteString(source, "abcd"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(checkpoints) != 0 {
			t.Fatalf("checkpoints before the interval = %v, want none", checkpoints)
		}

		time.Sleep(interval)
		if _, err := io.WriteString(source, "efgh"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(checkpoints) != 1 {
			t.Fatalf("checkpoints before EOF = %v, want one", checkpoints)
		}
		checkpoint := checkpoints[0]
		if checkpoint.WrittenBytes != 8 || checkpoint.TotalBytes != 12 || !checkpoint.TotalKnown ||
			checkpoint.IfRange != validator || checkpoint.ResponseURL != sourceURL {
			t.Fatalf("unexpected checkpoint: %+v", checkpoint)
		}
		if checkpointPartialName(destination, checkpoint.PartialPath) == "" {
			t.Fatalf("checkpoint path %q is not a partial beside %q", checkpoint.PartialPath, destination)
		}
		data, err := os.ReadFile(filepath.Join(dir, checkpoint.PartialPath))
		if err != nil || string(data) != "abcdefgh" {
			t.Fatalf("checkpoint partial = %q, error = %v", data, err)
		}
		select {
		case err := <-result:
			t.Fatalf("download returned before EOF: %v", err)
		default:
		}

		time.Sleep(interval)
		if _, err := io.WriteString(source, "ijkl"); err != nil {
			t.Fatal(err)
		}
		if err := source.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		if len(checkpoints) != 1 {
			t.Fatalf("checkpoints after the full body = %v, want one", checkpoints)
		}
		data, err = os.ReadFile(filepath.Join(dir, destination))
		if err != nil || string(data) != "abcdefghijkl" {
			t.Fatalf("finished file = %q, error = %v", data, err)
		}
	})
}

func TestDownloadRejectsInvalidCheckpointOptions(t *testing.T) {
	tests := []struct {
		name    string
		options checkpointOptions
	}{
		{name: "missing callback", options: checkpointOptions{interval: time.Second}},
		{name: "zero interval", options: checkpointOptions{save: func(model.ResumeCheckpoint) error { return nil }}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				t.Fatal("sent a request with invalid checkpoint options")
				return nil, nil
			})}
			state := model.NewDownloadState(model.Download{SourceURL: "https://example.com/file", Destination: "file.bin"})
			err := DownloadWithStateAndCheckpoints(context.Background(), client, t.TempDir(),
				state, time.Second, nil, test.options.interval, test.options.save, nil, nil)
			var transferErr *Error
			if !errors.As(err, &transferErr) || transferErr.Kind != KindValidation {
				t.Fatalf("error = %v, want a validation error", err)
			}
		})
	}
}

func TestResumedDownloadCheckpointsAndRollback(t *testing.T) {
	const (
		sourceURL = "https://example.com/file"
		interval  = 5 * time.Second
		validator = `"v1"`
		partial   = ".download-resume.part"
	)
	original := model.ResumeCheckpoint{
		PartialPath: partial, WrittenBytes: 4, TotalBytes: 16, TotalKnown: true,
		IfRange: validator, ResponseURL: sourceURL,
	}
	resetFailure := errors.New("checkpoint reset failed")
	for _, test := range []struct {
		name     string
		complete bool
		resetErr error
	}{
		{name: "complete range", complete: true},
		{name: "short range falls back after reset"},
		{name: "reset failure stops fallback", resetErr: resetFailure},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, partial)
			if err := os.WriteFile(path, []byte("abcd"), 0o600); err != nil {
				t.Fatal(err)
			}

			synctest.Test(t, func(t *testing.T) {
				body, source := io.Pipe()
				defer body.Close()
				defer source.Close()
				var requests int
				client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
					requests++
					if requests == 1 {
						if got := request.Header.Get("Range"); got != "bytes=4-" {
							t.Errorf("Range = %q, want bytes=4-", got)
						}
						return &http.Response{
							StatusCode: http.StatusPartialContent, Body: body, ContentLength: 12,
							Header: http.Header{"Content-Range": {"bytes 4-15/16"}, "Etag": {validator}},
						}, nil
					}
					if request.Header.Get("Range") != "" {
						t.Error("fallback sent a Range header")
					}
					data, err := os.ReadFile(path)
					if err != nil || string(data) != "abcd" {
						t.Errorf("partial at fallback = %q, error = %v, want original four bytes", data, err)
					}
					return textResponse(request, http.StatusOK, "abcdefghijklmnop"), nil
				})}
				state := model.NewDownloadState(model.Download{
					SourceURL: sourceURL, Destination: "file.bin",
					Status: model.StatusDownloading, Checkpoint: &original,
				})
				var savedOffsets, resetOffsets []int64
				save := func(checkpoint model.ResumeCheckpoint) error {
					savedOffsets = append(savedOffsets, checkpoint.WrittenBytes)
					if checkpoint.TotalBytes != 16 || !checkpoint.TotalKnown || checkpoint.PartialPath != partial ||
						checkpoint.ResponseURL != sourceURL || checkpoint.IfRange != validator {
						t.Errorf("unexpected range checkpoint: %+v", checkpoint)
					}
					return nil
				}
				reset := func(checkpoint model.ResumeCheckpoint) error {
					resetOffsets = append(resetOffsets, checkpoint.WrittenBytes)
					if checkpoint != original {
						t.Errorf("reset checkpoint = %+v, want %+v", checkpoint, original)
					}
					data, err := os.ReadFile(path)
					if err != nil || string(data) != "abcdefghijkl" {
						t.Errorf("partial during reset = %q, error = %v, want 12 bytes before truncation", data, err)
					}
					return test.resetErr
				}
				result := make(chan error, 1)
				go func() {
					result <- DownloadWithStateAndCheckpoints(context.Background(), client, dir, state,
						time.Minute, nil, interval, save, reset, nil)
				}()

				if _, err := io.WriteString(source, "efgh"); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				time.Sleep(interval)
				if _, err := io.WriteString(source, "ijkl"); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if !slices.Equal(savedOffsets, []int64{12}) {
					t.Fatalf("checkpoint offsets before EOF = %v, want [12]", savedOffsets)
				}
				if test.complete {
					if _, err := io.WriteString(source, "mnop"); err != nil {
						t.Fatal(err)
					}
				}
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}

				err := <-result
				if test.resetErr != nil {
					if !errors.Is(err, test.resetErr) || requests != 1 {
						t.Fatalf("transfer error = %v, requests = %d, want reset failure and one request", err, requests)
					}
					data, err := os.ReadFile(path)
					if err != nil || string(data) != "abcdefghijkl" {
						t.Fatalf("partial after failed reset = %q, error = %v, want all 12 bytes", data, err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					wantRequests := 1
					if !test.complete {
						wantRequests = 2
					}
					if requests != wantRequests {
						t.Errorf("requests = %d, want %d", requests, wantRequests)
					}
					data, err := os.ReadFile(filepath.Join(dir, "file.bin"))
					if err != nil || string(data) != "abcdefghijklmnop" {
						t.Errorf("completed file = %q, error = %v", data, err)
					}
				}
				var wantResetOffsets []int64
				if !test.complete {
					wantResetOffsets = []int64{4}
				}
				if !slices.Equal(resetOffsets, wantResetOffsets) {
					t.Errorf("reset offsets = %v, want %v", resetOffsets, wantResetOffsets)
				}
			})
		})
	}
}
