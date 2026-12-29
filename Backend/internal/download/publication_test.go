package download

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestCanceledChecksumSkipsPublication(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	const partial = ".download-test.part"
	file, err := root.OpenFile(partial, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteString("data"); err != nil {
		t.Fatal(err)
	}
	digest := model.SHA256Digest(sha256.Sum256([]byte("data")))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = publishPartial(ctx, root, file, file.Close, partial, "result", 4, nil, &digest)
	requireErrorKind(t, err, KindCanceled)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("checksum error = %v, want context.Canceled", err)
	}
	if _, err := root.Lstat("result"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination after cancellation = %v, want os.ErrNotExist", err)
	}
}

func TestDownloadStagesPublicationBeforeLink(t *testing.T) {
	const (
		sourceURL   = "https://example.com/file"
		destination = "result.bin"
		partial     = ".download-test.part"
		payload     = "abcdefgh"
		validator   = `"v1"`
	)
	stageFailure := errors.New("could not save pending publication")
	digest := model.SHA256Digest(sha256.Sum256([]byte(payload)))
	for _, tc := range []struct {
		name     string
		resume   bool
		stageErr error
		checksum bool
		corrupt  bool
	}{
		{name: "fresh"},
		{name: "ranged", resume: true},
		{name: "verified fresh", checksum: true},
		{name: "verified ranged", resume: true, checksum: true},
		{name: "wrong digest", checksum: true, corrupt: true},
		{name: "corrupt saved prefix", resume: true, checksum: true, corrupt: true},
		{name: "failed stage", stageErr: stageFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			finalPath := filepath.Join(dir, destination)
			job := model.Download{SourceURL: sourceURL, Destination: destination, Status: model.StatusDownloading}
			if tc.checksum {
				job.ExpectedSHA256 = &digest
			}
			if tc.resume {
				prefix := []byte(payload[:4])
				if tc.corrupt {
					prefix[0] ^= 1
				}
				if err := os.WriteFile(filepath.Join(dir, partial), prefix, 0o600); err != nil {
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
				if tc.corrupt {
					return textResponse(request, http.StatusOK, "X"+payload[1:]), nil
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
			if tc.corrupt {
				if !errors.Is(err, ErrChecksumMismatch) || IsRetryable(err) || stagedPath != "" {
					t.Fatalf("checksum mismatch = %v, staged path = %q", err, stagedPath)
				}
				if _, err := os.Lstat(finalPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("destination after failed checksum = %v, want os.ErrNotExist", err)
				}
				return
			}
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
