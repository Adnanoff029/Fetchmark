package download

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
)

func downloadWithStateAndCheckpoints(ctx context.Context, client *http.Client, downloadDir string, state *model.DownloadState, idleTimeout time.Duration, publish func(model.ProgressSnapshot), options *checkpointOptions, workers int) error {
	if state == nil {
		return failure(KindValidation, "validate download state", safeDetail("download state is required"))
	}

	job := state.Snapshot()
	if options != nil {
		options.hasCheckpoint = func(path string) bool {
			saved := state.Snapshot().Checkpoint
			return saved != nil && saved.PartialPath == path && saved.WrittenBytes > 0
		}
	}
	var reporter *model.ProgressReporter
	if publish != nil {
		reporter = model.NewProgressReporter(state, publish)
	}

	err := downloadWithProgress(ctx, client, job.SourceURL, downloadDir, job.Destination, idleTimeout, func(update Progress) {
		var totalBytes *int64
		if update.TotalKnown {
			totalBytes = &update.TotalBytes
		}
		state.UpdateProgress(update.DownloadedBytes, totalBytes)
		if reporter != nil {
			reporter.MaybePublish(time.Now())
		}
	}, true, state.MarkPaused, job.Checkpoint, options, job.ExpectedSHA256, workers)
	if reporter != nil {
		reporter.Flush(time.Now())
	}
	return err
}

// DownloadWithState streams the file specified in state and records every byte
// update there. If publish is set, it receives snapshots before copying starts,
// periodically during copying, and once after the transfer returns. Use the
// returned error to determine the transfer outcome.
func DownloadWithState(ctx context.Context, client *http.Client, downloadDir string, state *model.DownloadState, idleTimeout time.Duration, publish func(model.ProgressSnapshot)) error {
	return downloadWithStateAndCheckpoints(ctx, client, downloadDir, state, idleTimeout, publish, nil, 1)
}

// DownloadWithStateAndCheckpoints calls save after syncing a resumable partial.
// Providing reset also enables checkpoints during ranged resumes. If a range
// must be rolled back after a checkpoint attempt, reset saves the original
// checkpoint before the engine truncates the file. Providing stagePublication
// records a synced, finished partial before linking it and leaves its name for
// the caller to clean up after recording the outcome. Its boolean reports
// whether the record is visible even if durability could not be confirmed.
// Callback errors stop the transfer.
func DownloadWithStateAndCheckpoints(
	ctx context.Context,
	client *http.Client,
	downloadDir string,
	state *model.DownloadState,
	idleTimeout time.Duration,
	publish func(model.ProgressSnapshot),
	interval time.Duration,
	save, reset func(model.ResumeCheckpoint) error,
	stagePublication func(model.PendingPublication) (bool, error),
) error {
	return DownloadParallelWithStateAndCheckpoints(ctx, client, downloadDir, state, idleTimeout, publish, interval, save, reset, stagePublication, 1, nil)
}

// DownloadParallelWithStateAndCheckpoints uses the same persistence callbacks
// as a single stream, recording only fully verified intervals for parallel jobs.
func DownloadParallelWithStateAndCheckpoints(
	ctx context.Context, client *http.Client, downloadDir string, state *model.DownloadState,
	idleTimeout time.Duration, publish func(model.ProgressSnapshot), interval time.Duration,
	save, reset func(model.ResumeCheckpoint) error,
	stagePublication func(model.PendingPublication) (bool, error), workers int,
	resolveName func(string) (string, error),
) error {
	return downloadWithStateAndCheckpoints(ctx, client, downloadDir, state, idleTimeout, publish,
		&checkpointOptions{interval: interval, save: save, reset: reset, stagePublication: stagePublication, resolveName: resolveName}, workers)
}

type Progress struct {
	DownloadedBytes int64
	TotalBytes      int64
	TotalKnown      bool
}

type progressWriter struct {
	writer     io.Writer
	written    int64
	onProgress func(int64)
	afterWrite func(int64) error
}

type checkpointOptions struct {
	resolveName      func(string) (string, error)
	interval         time.Duration
	hasCheckpoint    func(string) bool
	save             func(model.ResumeCheckpoint) error
	reset            func(model.ResumeCheckpoint) error
	stagePublication func(model.PendingPublication) (bool, error)
}

func saveSyncedCheckpoint(parent *os.Root, file *os.File, checkpoint model.ResumeCheckpoint, options *checkpointOptions) error {
	if err := fsstate.SyncFile(file); err != nil {
		return fmt.Errorf("sync partial for checkpoint: %w", err)
	}
	if err := fsstate.SyncRoot(parent); err != nil {
		return fmt.Errorf("sync partial directory for checkpoint: %w", err)
	}
	if err := options.save(checkpoint); err != nil {
		return fmt.Errorf("save checkpoint: %w", err)
	}
	return nil
}

func newCheckpointHook(parent *os.Root, file *os.File, template model.ResumeCheckpoint, options checkpointOptions) func(int64) error {
	lastCheckpoint := time.Now()
	return func(written int64) error {
		if time.Since(lastCheckpoint) < options.interval {
			return nil
		}
		if template.TotalKnown && written >= template.TotalBytes {
			// A range resume needs bytes left to request.
			return nil
		}
		checkpoint := template
		checkpoint.WrittenBytes = written
		if err := saveSyncedCheckpoint(parent, file, checkpoint, &options); err != nil {
			return err
		}
		lastCheckpoint = time.Now()
		return nil
	}
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	if n > 0 {
		w.written += int64(n)
		if w.onProgress != nil {
			w.onProgress(w.written)
		}
		if err == nil && w.afterWrite != nil {
			err = w.afterWrite(w.written)
		}
	}
	return n, err
}
