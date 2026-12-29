package manager

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

const processCheckpointInterval = 40 * time.Millisecond

func TestProcessRestartRecoversCheckpointAndQueue(t *testing.T) {
	firstChunk := make(chan struct{}, 1)
	continueTransfer := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/active":
			w.Header().Set("ETag", `"v1"`)
			if requestedRange := request.Header.Get("Range"); requestedRange != "" {
				if requestedRange != "bytes=8-" || request.Header.Get("If-Range") != `"v1"` {
					t.Errorf("unexpected resume headers: %v", request.Header)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Range", "bytes 8-11/12")
				w.Header().Set("Content-Length", "4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "ijkl")
				return
			}
			w.Header().Set("Content-Length", "12")
			_, _ = io.WriteString(w, "abcd")
			w.(http.Flusher).Flush()
			select {
			case firstChunk <- struct{}{}:
			default:
			}
			select {
			case <-continueTransfer:
			case <-request.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "efgh")
			w.(http.Flusher).Flush()
			<-request.Context().Done()
		case "/queued":
			_, _ = io.WriteString(w, "queued")
		default:
			http.NotFound(w, request)
		}
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(origin.CloseClientConnections)

	downloads := t.TempDir()
	path := filepath.Join(t.TempDir(), "jobs.json")
	nested := filepath.Join(downloads, "nested")
	if err := os.Mkdir(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs: []store.JobRecord{
			{ID: "active", SourceURL: origin.URL + "/active", Destination: "active.bin", Status: model.StatusQueued},
			{ID: "queued", SourceURL: origin.URL + "/queued", Destination: "queued.bin", Status: model.StatusQueued},
		},
		Queue: []string{"active", "queued"},
	}
	if err := store.Save(path, snapshot); err != nil {
		t.Fatal(err)
	}

	child := startRecoveryProcess(t, "transfer", path, downloads)
	select {
	case <-firstChunk:
	case <-child.done:
		t.Fatalf("worker exited before downloading: %v\n%s", child.err, child.output.String())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first chunk")
	}
	awaitRecoveryState(t, "first chunk written to disk", func() bool {
		paths, err := filepath.Glob(filepath.Join(downloads, ".download-*.part"))
		if err != nil || len(paths) != 1 {
			return false
		}
		info, err := os.Stat(paths[0])
		return err == nil && info.Size() == 4
	})
	time.Sleep(3 * processCheckpointInterval)
	close(continueTransfer)
	awaitRecoveryState(t, "saved active checkpoint", func() bool {
		saved, err := store.Load(path)
		return err == nil && saved.Jobs[0].Status == model.StatusDownloading &&
			saved.Jobs[0].Checkpoint != nil && saved.Jobs[0].Checkpoint.WrittenBytes == 8 &&
			slices.Equal(saved.Queue, []string{"queued"})
	})

	for _, dirs := range []struct{ snapshot, downloadDir string }{
		{path, t.TempDir()},
		{filepath.Join(t.TempDir(), "jobs.json"), downloads},
		{filepath.Join(t.TempDir(), "jobs.json"), nested},
	} {
		other, err := OpenPersistentManager(dirs.snapshot, 1, origin.Client(), dirs.downloadDir, time.Second, time.Second)
		if other != nil {
			other.Shutdown()
		}
		if !errors.Is(err, fsstate.ErrDirectoryInUse) {
			t.Fatalf("second manager with %q and %q returned %v, want a directory lock conflict", dirs.snapshot, dirs.downloadDir, err)
		}
	}
	child.kill(t)

	restored, err := OpenPersistentManager(path, 1, origin.Client(), downloads, time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Shutdown()
	active := restored.registry["active"].Snapshot()
	if active.Status != model.StatusPaused || active.DownloadedBytes != 8 || !slices.Equal(restored.queue, []string{"queued"}) {
		t.Fatalf("after process exit, active = %+v, queue = %v", active, restored.queue)
	}
	if err := restored.StartQueued(); err != nil {
		t.Fatal(err)
	}
	if err := restored.Resume("active"); err != nil {
		t.Fatal(err)
	}
	awaitRecoveryState(t, "both jobs completed after restart", func() bool {
		saved, err := store.Load(path)
		return err == nil && saved.Jobs[0].Status == model.StatusCompleted && saved.Jobs[1].Status == model.StatusCompleted
	})
	for name, want := range map[string]string{"active.bin": "abcdefghijkl", "queued.bin": "queued"} {
		data, err := os.ReadFile(filepath.Join(downloads, name))
		if err != nil || string(data) != want {
			t.Errorf("recovered %s = %q, error = %v, want %q", name, data, err, want)
		}
	}
}

func TestProcessRestartRecoversPublication(t *testing.T) {
	for _, mode := range []string{"before-link", "after-link"} {
		t.Run(mode, func(t *testing.T) {
			downloads := t.TempDir()
			path := filepath.Join(t.TempDir(), "jobs.json")
			child := startRecoveryProcess(t, mode, path, downloads)
			awaitRecoveryState(t, "worker reached the publication boundary", func() bool {
				_, err := os.Stat(child.ready)
				return err == nil
			})
			child.kill(t)

			saved, err := store.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if job := saved.Jobs[0]; job.PendingPublication == nil || job.Status != model.StatusDownloading {
				t.Fatalf("snapshot at crash = %+v, want a pending publication", job)
			}
			finalPath := filepath.Join(downloads, "final.bin")
			_, err = os.Stat(finalPath)
			if (mode == "before-link" && !errors.Is(err, os.ErrNotExist)) || (mode == "after-link" && err != nil) {
				t.Fatalf("destination at %s boundary: %v", mode, err)
			}

			for range 2 {
				m, err := OpenPersistentManager(path, 1, nil, downloads, time.Second, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				status := m.registry["publish"].Snapshot().Status
				m.Shutdown()
				if status != model.StatusCompleted {
					t.Fatalf("restored status = %q, want completed", status)
				}
				entries, err := os.ReadDir(downloads)
				if err != nil {
					t.Fatal(err)
				}
				if len(entries) != 1 || entries[0].Name() != "final.bin" {
					t.Errorf("recovered files = %v, want exactly final.bin", entries)
				}
				if data, err := os.ReadFile(finalPath); err != nil || string(data) != "verified" {
					t.Errorf("recovered file = %q, error = %v, want verified", data, err)
				}
			}
		})
	}
}

// TestMilestone5RecoveryChild runs the manager and transfer engine in a child
// test binary so the parent can kill it at a known boundary.
func TestMilestone5RecoveryChild(t *testing.T) {
	args := flag.Args()
	if len(args) != 5 || args[0] != "downloader-recovery-child" {
		return
	}
	mode, path, dir, ready := args[1], args[2], args[3], args[4]
	waitForExit := func() {
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
	}
	markReady := func() {
		if err := os.WriteFile(ready, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	client := &http.Client{}
	if mode != "transfer" {
		client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK, ContentLength: 8,
				Body: io.NopCloser(strings.NewReader("verified")),
			}, nil
		})
	}
	m, err := OpenPersistentManager(path, 1, client, dir, time.Minute, processCheckpointInterval)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	if mode == "transfer" {
		if err := m.StartQueued(); err != nil {
			t.Fatal(err)
		}
		waitForExit()
		return
	}

	state := model.NewDownloadState(model.Download{
		ID: "publish", SourceURL: "https://example.com/file", Destination: "final.bin", Status: model.StatusDownloading,
	})
	m.registry["publish"] = state
	stage := func(publication model.PendingPublication) (bool, error) {
		recorded, err := m.stagePublication("publish", publication)
		if err == nil && mode == "before-link" {
			markReady()
			waitForExit()
		}
		return recorded, err
	}
	err = download.DownloadWithStateAndCheckpoints(t.Context(), client, dir, state, time.Second, nil, time.Second,
		func(model.ResumeCheckpoint) error { return nil }, nil, stage)
	if err != nil {
		t.Fatal(err)
	}
	markReady()
	waitForExit()
}

type recoveryProcess struct {
	cmd    *exec.Cmd
	done   chan struct{}
	err    error
	output bytes.Buffer
	ready  string
}

func startRecoveryProcess(t *testing.T, mode, path, dir string) *recoveryProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	child := &recoveryProcess{done: make(chan struct{}), ready: filepath.Join(t.TempDir(), "ready")}
	child.cmd = exec.CommandContext(ctx, executable, "-test.run=^TestMilestone5RecoveryChild$", "--",
		"downloader-recovery-child", mode, path, dir, child.ready)
	child.cmd.Stdout = &child.output
	child.cmd.Stderr = &child.output
	stdin, err := child.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		child.err = child.cmd.Wait()
		close(child.done)
	}()
	t.Cleanup(func() {
		cancel()
		stdin.Close()
		<-child.done
	})
	return child
}

func (child *recoveryProcess) kill(t *testing.T) {
	t.Helper()
	if err := child.cmd.Process.Kill(); err != nil {
		<-child.done
		t.Fatalf("could not kill recovery process: %v\n%s", err, child.output.String())
	}
	<-child.done
	var exitErr *exec.ExitError
	if !errors.As(child.err, &exitErr) {
		t.Fatalf("recovery process exit = %v, want a killed process", child.err)
	}
}

func awaitRecoveryState(t *testing.T, description string, check func() bool) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for !check() {
		select {
		case <-poll.C:
		case <-timeout.C:
			t.Fatalf("timed out waiting for %s", description)
		}
	}
}
