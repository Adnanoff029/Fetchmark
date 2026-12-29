package download

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestDownloadStagesPublicationBeforeLink(t *testing.T) {
	const (
		sourceURL   = "https://example.com/file"
		destination = "result.bin"
		partial     = ".download-test.part"
		payload     = "abcdefgh"
		validator   = `"v1"`
	)
	stageFailure := errors.New("could not save pending publication")
	for _, tc := range []struct {
		name     string
		resume   bool
		stageErr error
	}{
		{name: "fresh"},
		{name: "ranged", resume: true},
		{name: "failed stage", stageErr: stageFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			finalPath := filepath.Join(dir, destination)
			job := model.Download{SourceURL: sourceURL, Destination: destination, Status: model.StatusDownloading}
			if tc.resume {
				if err := os.WriteFile(filepath.Join(dir, partial), []byte(payload[:4]), 0o600); err != nil {
					t.Fatal(err)
				}
				job.Checkpoint = &model.ResumeCheckpoint{
					PartialPath: partial, WrittenBytes: 4, TotalBytes: int64(len(payload)), TotalKnown: true,
					IfRange: validator, ResponseURL: sourceURL,
				}
			}
			client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
				if tc.resume {
					if got := request.Header.Get("Range"); got != "bytes=4-" {
						t.Errorf("Range = %q, want bytes=4-", got)
					}
					response := textResponse(request, http.StatusPartialContent, payload[4:])
					response.Header.Set("Content-Range", "bytes 4-7/8")
					response.Header.Set("ETag", validator)
					return response, nil
				}
				return textResponse(request, http.StatusOK, payload), nil
			})}
			var stagedPath string
			stage := func(publication model.PendingPublication) (bool, error) {
				stagedPath = filepath.Join(dir, publication.PartialPath)
				if publication.Size != int64(len(payload)) {
					t.Errorf("staged size = %d, want %d", publication.Size, len(payload))
				}
				data, err := os.ReadFile(stagedPath)
				if err != nil || string(data) != payload {
					t.Errorf("staged partial = %q, error = %v, want %q", data, err, payload)
				}
				if _, err := os.Lstat(finalPath); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("destination before stage completes = %v, want os.ErrNotExist", err)
				}
				return tc.stageErr == nil, tc.stageErr
			}
			err := DownloadWithStateAndCheckpoints(t.Context(), client, dir, model.NewDownloadState(job),
				time.Second, nil, time.Second, func(model.ResumeCheckpoint) error { return nil }, nil, stage)
			if !errors.Is(err, tc.stageErr) {
				t.Fatalf("download error = %v, want %v", err, tc.stageErr)
			}
			if stagedPath == "" {
				t.Fatal("the transfer did not stage a publication")
			}
			if tc.stageErr != nil {
				if _, err := os.Lstat(finalPath); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("destination after failed stage = %v, want os.ErrNotExist", err)
				}
				return
			}
			stagedInfo, stageErr := os.Lstat(stagedPath)
			finalInfo, finalErr := os.Lstat(finalPath)
			if stageErr != nil || finalErr != nil || !os.SameFile(stagedInfo, finalInfo) {
				t.Fatalf("published paths are not links to the same file, partial error = %v, final error = %v", stageErr, finalErr)
			}
		})
	}
}
