package download

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

// DownloadWithState streams the file specified in state and records every byte
// update there. If publish is set, it receives snapshots before copying starts,
// periodically during copying, and once after the transfer returns. Use the
// returned error to determine the transfer outcome.
func DownloadWithState(ctx context.Context, client *http.Client, downloadDir string, state *model.DownloadState, idleTimeout time.Duration, publish func(model.ProgressSnapshot)) error {
	if state == nil {
		return failure(KindValidation, "validate download state", errors.New("download state is required"))
	}

	job := state.Snapshot()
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
	}, true, state.MarkPaused, job.Checkpoint)
	if reporter != nil {
		reporter.Flush(time.Now())
	}
	return err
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
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	if n > 0 {
		w.written += int64(n)
		if w.onProgress != nil {
			w.onProgress(w.written)
		}
	}
	return n, err
}
