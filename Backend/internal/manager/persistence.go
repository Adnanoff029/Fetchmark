package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// OpenPersistentManager restores the snapshot at path and saves later lifecycle changes there.
func OpenPersistentManager(path string, maxActive int, client *http.Client, downloadDir string, idleTimeout, checkpointInterval time.Duration) (*Manager, error) {
	if path == "" {
		return nil, errors.New("job snapshot path is required")
	}
	if checkpointInterval <= 0 {
		return nil, errors.New("checkpoint interval must be positive")
	}

	metadataDir, metadataInfo, err := resolveDataDirectory(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("resolve metadata directory: %w", err)
	}
	downloadDir, downloadInfo, err := resolveDataDirectory(downloadDir)
	if err != nil {
		return nil, fmt.Errorf("resolve download directory: %w", err)
	}
	if os.SameFile(metadataInfo, downloadInfo) {
		return nil, errors.New("metadata and download directories must be different")
	}
	locks, err := fsstate.LockDirectories(metadataDir, downloadDir)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			locks.Close()
		}
	}()

	path = filepath.Join(metadataDir, filepath.Base(path))
	snapshot, err := store.Load(path)
	var manager *Manager
	switch {
	case errors.Is(err, os.ErrNotExist):
		manager = NewManager(maxActive, client, downloadDir, idleTimeout)
	case err != nil:
		return nil, fmt.Errorf("load job snapshot %q: %w", path, err)
	default:
		if err := recoverPublications(path, downloadDir, &snapshot); err != nil {
			return nil, fmt.Errorf("recover publications from %q: %w", path, err)
		}
		manager, err = NewManagerFromSnapshot(maxActive, client, downloadDir, idleTimeout, snapshot)
		if err != nil {
			return nil, fmt.Errorf("restore jobs from %q: %w", path, err)
		}
	}
	reportOrphans(metadataDir, downloadDir, snapshot)
	manager.snapshotPath = path
	manager.checkpointInterval = checkpointInterval
	manager.directoryLocks = locks
	transferred = true
	return manager, nil
}

func resolveDataDirectory(path string) (string, os.FileInfo, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", nil, err
	}
	if !info.IsDir() {
		return "", nil, fmt.Errorf("%q is not a directory", path)
	}
	return path, info, nil
}

func (m *Manager) stagePublication(id string, publication model.PendingPublication) (bool, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	m.publications[id] = publication
	if err := m.saveLocked(); err != nil {
		if store.WasReplaced(err) {
			return true, err
		}
		delete(m.publications, id)
		return false, err
	}
	return true, nil
}

func (m *Manager) cleanupFinishedTransfer(job model.Download, status model.Status, publication model.PendingPublication, staged, outcomeSaved bool) {
	if !outcomeSaved {
		return // Either snapshot version may still need its partial files.
	}
	if staged {
		if status == model.StatusCompleted {
			if err := m.discardPublishedPartial(job.Destination, publication); err != nil {
				slog.Error("could not remove published partial", "download", job.ID, "error", err)
			}
		}
		return
	}
	if status == model.StatusFailed || status == model.StatusCanceled {
		m.discardRetainedPartial(job)
	}
}

func (m *Manager) discardRetainedPartial(job model.Download) {
	if err := download.DiscardPartial(m.downloadDir, job.Destination, job.Checkpoint); err != nil {
		slog.Error("could not remove retained partial", "download", job.ID, "error", err)
	}
}

func (m *Manager) discardPublishedPartial(destination string, publication model.PendingPublication) error {
	root, err := os.OpenRoot(m.downloadDir)
	if err != nil {
		return err
	}
	defer root.Close()
	return download.DiscardPublishedPartial(root, destination, publication)
}

// persistCheckpoint updates the active worker's checkpoint. A range rollback
// can reset its saved offset after cancellation has already been requested.
func (m *Manager) persistCheckpoint(ctx context.Context, state *model.DownloadState, checkpoint model.ResumeCheckpoint, reset bool) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	job := state.Snapshot()
	if !reset && (job.Status != model.StatusDownloading || ctx.Err() != nil) {
		return nil
	}

	state.SetCheckpoint(&checkpoint)
	if err := m.saveLocked(); err != nil {
		if !store.WasReplaced(err) {
			state.SetCheckpoint(job.Checkpoint)
		}
		return err
	}
	return nil
}

// snapshotLocked copies the registry and queue while mu is held.
func (m *Manager) snapshotLocked() store.Snapshot {
	snapshot := store.Snapshot{
		Version: store.SnapshotVersion,
		Jobs:    make([]store.JobRecord, 0, len(m.registry)),
		Queue:   slices.Clone(m.queue),
	}
	for _, state := range m.registry {
		job := state.Snapshot()
		record := store.JobRecord{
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
		if job.Checkpoint != nil {
			checkpoint := store.CheckpointRecord(*job.Checkpoint)
			record.Checkpoint = &checkpoint
		}
		if publication, staged := m.publications[job.ID]; staged {
			pending := store.PublicationRecord(publication)
			record.PendingPublication = &pending
		}
		snapshot.Jobs = append(snapshot.Jobs, record)
	}
	slices.SortFunc(snapshot.Jobs, func(a, b store.JobRecord) int {
		return strings.Compare(a.ID, b.ID)
	})
	return snapshot
}

// saveLocked requires lifecycleMu and mu. It releases mu for the write while
// lifecycleMu keeps snapshots and their writes in order.
func (m *Manager) saveLocked() error {
	if m.snapshotPath == "" {
		return nil
	}
	snapshot := m.snapshotLocked()
	m.mu.Unlock()
	defer m.mu.Lock()

	if err := snapshot.Validate(); err != nil {
		return fmt.Errorf("validate job snapshot: %w", err)
	}
	if err := store.Save(m.snapshotPath, snapshot); err != nil {
		return fmt.Errorf("save job snapshot %q: %w", m.snapshotPath, err)
	}
	return nil
}
