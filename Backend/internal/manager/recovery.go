package manager

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// NewManagerFromSnapshot restores the job registry and FIFO queue for startup.
func NewManagerFromSnapshot(maxActive int, client *http.Client, downloadDir string, idleTimeout time.Duration, snapshot store.Snapshot) (*Manager, error) {
	if err := snapshot.Validate(); err != nil {
		return nil, fmt.Errorf("validate manager snapshot: %w", err)
	}
	rootDir, err := os.OpenRoot(downloadDir)
	if err != nil {
		return nil, fmt.Errorf("open download directory for recovery: %w", err)
	}
	defer rootDir.Close()

	downloads, err := restoreJobs(rootDir, snapshot)
	if err != nil {
		return nil, err
	}
	manager := NewManager(maxActive, client, downloadDir, idleTimeout)
	for _, job := range downloads {
		manager.registry[job.ID] = model.NewDownloadState(job)
		if job.Status == model.StatusRetryWait {
			manager.restoredRetries = append(manager.restoredRetries, job.ID)
		}
	}
	for _, job := range snapshot.Jobs {
		if job.PendingPublication != nil {
			manager.publications[job.ID] = model.PendingPublication(*job.PendingPublication)
		}
	}
	manager.queue = slices.Clone(snapshot.Queue)
	return manager, nil
}

func recoverPublications(path, downloadDir string, snapshot *store.Snapshot) error {
	if !slices.ContainsFunc(snapshot.Jobs, func(job store.JobRecord) bool { return job.PendingPublication != nil }) {
		return nil
	}
	root, err := os.OpenRoot(downloadDir)
	if err != nil {
		return err
	}
	defer root.Close()

	var completed []store.JobRecord
	changed := false
	for i := range snapshot.Jobs {
		job := &snapshot.Jobs[i]
		if job.PendingPublication == nil {
			continue
		}
		publication := model.PendingPublication(*job.PendingPublication)
		err := download.RecoverPublication(root, job.Destination, publication, job.ExpectedSHA256)
		if err != nil {
			var sizeErr *download.SizeMismatchError
			if !errors.Is(err, os.ErrExist) && !errors.Is(err, os.ErrNotExist) && !errors.As(err, &sizeErr) &&
				!errors.Is(err, download.ErrChecksumMismatch) {
				return fmt.Errorf("recover download %q: %w", job.ID, err)
			}
			// Keep the staged record and both files for later recovery if a
			// destination conflict or an unavailable partial can be resolved.
			slog.Warn("could not recover publication", "download", job.ID, "error", err)
			if job.Status != model.StatusFailed || job.Checkpoint != nil {
				job.Status = model.StatusFailed
				job.Checkpoint = nil
				job.UpdatedAt = time.Now()
				changed = true
			}
			continue
		}

		completed = append(completed, *job)
		job.Status = model.StatusCompleted
		job.Checkpoint = nil
		job.PendingPublication = nil
		job.UpdatedAt = time.Now()
		changed = true
	}
	if !changed {
		return nil
	}
	if err := store.Save(path, *snapshot); err != nil {
		return err
	}
	for _, job := range completed {
		if err := download.DiscardPublishedPartial(root, job.Destination, model.PendingPublication(*job.PendingPublication)); err != nil {
			slog.Error("could not remove recovered partial", "download", job.ID, "error", err)
		}
	}
	return nil
}

func restoreJobs(root *os.Root, snapshot store.Snapshot) ([]model.Download, error) {
	downloads := make([]model.Download, 0, len(snapshot.Jobs))
	for _, job := range snapshot.Jobs {
		downloadRecord := model.Download{
			ID:             job.ID,
			SourceURL:      job.SourceURL,
			Destination:    job.Destination,
			AutoName:       job.AutoName,
			ExpectedSHA256: job.ExpectedSHA256,
			Status:         job.Status,
			CreatedAt:      job.CreatedAt,
			UpdatedAt:      job.UpdatedAt,
			RetryCount:     job.RetryCount,
			RetryAt:        job.RetryAt,
		}
		if job.PendingPublication != nil {
			downloadRecord.Status = model.StatusFailed
			downloads = append(downloads, downloadRecord)
			continue
		}
		if downloadRecord.Status == model.StatusDownloading || downloadRecord.Status == model.StatusPausing {
			downloadRecord.Status = model.StatusPaused
		}
		if job.Checkpoint != nil {
			checkpoint := model.ResumeCheckpoint(*job.Checkpoint)
			matches, err := download.CheckSavedPartial(root, job.Destination, &checkpoint)
			if err != nil {
				return nil, fmt.Errorf("restore download %q: %w", job.ID, err)
			}
			if matches {
				downloadRecord.Checkpoint = &checkpoint
				downloadRecord.DownloadedBytes = checkpoint.WrittenBytes
				if checkpoint.TotalKnown {
					total := checkpoint.TotalBytes
					downloadRecord.TotalBytes = &total
				}
			}
		}
		downloads = append(downloads, downloadRecord)
	}
	return downloads, nil
}
