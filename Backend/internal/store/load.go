package store

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func Load(path string) (Snapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Snapshot{}, fmt.Errorf("read snapshot : %w", err)
	}

	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("decode snapshot : %w", err)
	}

	if err := snapshot.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("validate snapshot: %w", err)
	}

	return snapshot, nil
}

// Validate checks the snapshot's version and the consistency of its jobs and queue.
func (snapshot Snapshot) Validate() error {
	if snapshot.Version != SnapshotVersion {
		return fmt.Errorf("unsupported snapshot version %d", snapshot.Version)
	}
	return validateSnapshot(snapshot)
}

func validateSnapshot(snapshot Snapshot) error {
	jobs := make(map[string]model.Status, len(snapshot.Jobs))
	for index, job := range snapshot.Jobs {
		if job.ID == "" {
			return fmt.Errorf("job at index %d has an empty ID", index)
		}
		if _, exists := jobs[job.ID]; exists {
			return fmt.Errorf("duplicate job ID %q", job.ID)
		}
		if !job.Status.Valid() {
			return fmt.Errorf("job %q has unknown status %q", job.ID, job.Status)
		}
		if publication := job.PendingPublication; publication != nil {
			if publication.PartialPath == "" || publication.Size < 0 {
				return fmt.Errorf("job %q has an invalid pending publication", job.ID)
			}
			if job.Status != model.StatusDownloading && job.Status != model.StatusPausing && job.Status != model.StatusFailed {
				return fmt.Errorf("job %q has a pending publication in status %q", job.ID, job.Status)
			}
		}
		jobs[job.ID] = job.Status
	}

	queuedIDs := make(map[string]struct{}, len(snapshot.Queue))
	for index, id := range snapshot.Queue {
		status, exists := jobs[id]
		if !exists {
			return fmt.Errorf("queue entry at index %d refers to unknown job %q", index, id)
		}
		if status != model.StatusQueued {
			return fmt.Errorf("queue entry at index %d refers to job %q in status %q", index, id, status)
		}
		if _, seen := queuedIDs[id]; seen {
			return fmt.Errorf("duplicate queue entry for job %q at index %d", id, index)
		}
		queuedIDs[id] = struct{}{}
	}

	for _, job := range snapshot.Jobs {
		if _, queued := queuedIDs[job.ID]; job.Status == model.StatusQueued && !queued {
			return fmt.Errorf("queued job %q is missing from the queue", job.ID)
		}
	}
	return nil
}
