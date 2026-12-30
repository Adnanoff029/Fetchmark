package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

type Manager struct {
	lifecycleMu         sync.Mutex
	mu                  sync.Mutex
	eventsMu            sync.Mutex
	snapshotPath        string
	directoryLocks      *fsstate.DirectoryLocks
	registry            map[string]*model.DownloadState
	publications        map[string]model.PendingPublication
	queue               []string
	maxActive           int
	maxQueued           int
	client              *http.Client
	downloadDir         string
	idleTimeout         time.Duration
	checkpointInterval  time.Duration
	parallelWorkers     int
	retryPolicy         config.RetryPolicy
	retryTimers         map[string]*time.Timer
	readyRetries        []string
	restoredRetries     []string
	activeCancels       map[string]context.CancelCauseFunc
	closed              bool
	wg                  sync.WaitGroup
	subscribers         map[chan Event]struct{}
	subscriptionsClosed bool
}

// NewManager uses a positive active limit and a configured transfer client.
func NewManager(maxActive int, client *http.Client, downloadDir string, idleTimeout time.Duration) *Manager {
	defaults := config.DefaultConfig()
	return &Manager{
		registry:        make(map[string]*model.DownloadState),
		publications:    make(map[string]model.PendingPublication),
		maxActive:       maxActive,
		maxQueued:       defaults.MaxQueued,
		parallelWorkers: defaults.ParallelWorkers,
		client:          client,
		downloadDir:     downloadDir,
		idleTimeout:     idleTimeout,
		retryPolicy:     defaults.Retry,
		retryTimers:     make(map[string]*time.Timer),
		activeCancels:   make(map[string]context.CancelCauseFunc),
		subscribers:     make(map[chan Event]struct{}),
		closed:          false,
	}
}

// ConfigureQueueLimit sets the maximum number of jobs waiting in the FIFO.
func (m *Manager) ConfigureQueueLimit(maxQueued int) error {
	if maxQueued < 1 {
		return errors.New("queue limit must be at least 1")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.maxQueued = maxQueued
	return nil
}

// ConfigureParallelWorkers sets the per-download limit for new attempts.
func (m *Manager) ConfigureParallelWorkers(workers int) error {
	if workers < 1 || workers > model.MaxParallelRanges {
		return fmt.Errorf("parallel workers must be between 1 and %d", model.MaxParallelRanges)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if workers > 1 && m.snapshotPath == "" {
		return errors.New("parallel workers require a persistent manager")
	}
	m.parallelWorkers = workers
	return nil
}

func (m *Manager) Enqueue(id, sourceURL, destination string) error {
	return m.EnqueueWithSHA256(id, sourceURL, destination, nil)
}

// EnqueueWithSHA256 verifies the entire file against expected before publication when supplied.
func (m *Manager) EnqueueWithSHA256(id, sourceURL, destination string, expected *model.SHA256Digest) error {
	return m.EnqueueDownload(model.Download{ID: id, SourceURL: sourceURL, Destination: destination, ExpectedSHA256: expected})
}

func (m *Manager) EnqueueDownload(job model.Download) error {
	if err := m.enqueue(job); err != nil {
		return err
	}
	m.startAvailable()
	return nil
}

func (m *Manager) enqueue(job model.Download) error {
	id := job.ID
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrManagerClosed
	}
	if _, exists := m.registry[id]; exists {
		return fmt.Errorf("download %q already exists", id)
	}
	if len(m.queue) >= m.maxQueued {
		return ErrQueueFull
	}
	now := time.Now()
	m.registry[id] = model.NewDownloadState(model.Download{
		ID: id, SourceURL: job.SourceURL, Destination: job.Destination,
		ExpectedSHA256: job.ExpectedSHA256, AutoName: job.AutoName,
		Status: model.StatusQueued, CreatedAt: now, UpdatedAt: now,
	})
	m.queue = append(m.queue, id)
	if err := m.saveLocked(); err != nil {
		if store.WasReplaced(err) {
			m.publishStatus(id, model.StatusQueued)
		} else {
			delete(m.registry, id)
			m.queue = m.queue[:len(m.queue)-1]
		}
		return err
	}
	m.publishStatus(id, model.StatusQueued)
	return nil
}

func (m *Manager) startAvailable() {
	if err := m.StartQueued(); err != nil {
		slog.Error("could not start queued download", "error", err)
	}
}

// StartQueued starts queued downloads in FIFO order up to the active limit.
// It returns a claim error even if other workers started successfully.
func (m *Manager) StartQueued() error {
	for {
		ctx, state, err := m.claimNext()
		if err != nil {
			return err
		}
		if state == nil {
			return nil
		}
		go m.run(ctx, state)
	}
}

// Cancel removes a queued, paused or retrying job or asks its active worker to stop.
func (m *Manager) Cancel(id string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	state := m.registry[id]
	if state == nil {
		m.mu.Unlock()
		return fmt.Errorf("download %q: %w", id, ErrDownloadNotFound)
	}
	job := state.Snapshot()
	if cancel := m.activeCancels[id]; cancel != nil {
		if job.Status == model.StatusPausing || job.Status == model.StatusPaused {
			m.mu.Unlock()
			return fmt.Errorf("download %q is still finishing its pause: %w", id, ErrInvalidState)
		}
		cancel(nil)
		m.mu.Unlock()
		return nil
	}
	if job.Status == model.StatusCanceled {
		m.mu.Unlock()
		return nil
	}
	if job.Status != model.StatusQueued && job.Status != model.StatusPaused && job.Status != model.StatusRetryWait {
		m.mu.Unlock()
		return fmt.Errorf("cannot cancel download %q in status %q: %w", id, job.Status, ErrInvalidState)
	}
	if err := state.TransitionTo(model.StatusCanceled); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("cannot cancel download %q: %w: %w", id, ErrInvalidState, err)
	}
	index := slices.Index(m.queue, id)
	if index >= 0 {
		m.queue = slices.Delete(m.queue, index, index+1)
	}
	saveErr := m.saveLocked()
	if saveErr != nil && !store.WasReplaced(saveErr) {
		m.registry[id] = model.NewDownloadState(job)
		if index >= 0 {
			m.queue = slices.Insert(m.queue, index, id)
		}
		m.mu.Unlock()
		return saveErr
	}
	m.stopRetryLocked(id)
	m.publishStatus(id, model.StatusCanceled)
	if index >= 0 {
		m.admitReadyRetriesLocked()
	}
	m.mu.Unlock()
	if saveErr != nil {
		return saveErr
	}
	if err := download.DiscardPartial(m.downloadDir, job.Destination, job.Checkpoint); err != nil {
		return fmt.Errorf("remove partial for canceled download %q: %w", id, err)
	}
	return nil
}

func (m *Manager) run(ctx context.Context, state *model.DownloadState) {
	defer m.wg.Done()
	startingJob := state.Snapshot()
	id := startingJob.ID
	publishProgress := func(snapshot model.ProgressSnapshot) {
		m.publishProgress(id, &snapshot)
	}
	var err error
	if m.snapshotPath == "" {
		err = download.DownloadWithState(ctx, m.client, m.downloadDir, state, m.idleTimeout, publishProgress)
	} else {
		saveCheckpoint := func(checkpoint model.ResumeCheckpoint) error {
			if err := m.persistCheckpoint(ctx, state, checkpoint, false); err != nil {
				slog.Error("could not save checkpoint", "download", id, "error", err)
			}
			return nil
		}
		resetCheckpoint := func(checkpoint model.ResumeCheckpoint) error {
			err := m.persistCheckpoint(ctx, state, checkpoint, true)
			if err != nil {
				slog.Error("could not reset checkpoint", "download", id, "error", err)
			}
			return err
		}
		stagePublication := func(publication model.PendingPublication) (bool, error) {
			staged, err := m.stagePublication(id, publication)
			if err != nil {
				slog.Error("could not stage publication", "download", id, "error", err)
			}
			return staged, err
		}
		m.mu.Lock()
		workers := m.parallelWorkers
		m.mu.Unlock()
		var resolveName func(string) (string, error)
		if startingJob.AutoName {
			resolveName = func(name string) (string, error) {
				return m.resolveName(state, name)
			}
		}
		err = download.DownloadParallelWithStateAndCheckpoints(ctx, m.client, m.downloadDir, state, m.idleTimeout, publishProgress,
			m.checkpointInterval, saveCheckpoint, resetCheckpoint, stagePublication, workers, resolveName)
	}
	status := model.StatusCompleted
	if err != nil {
		status = model.StatusFailed
		// The engine's idle timeout also wraps context.Canceled.
		var transferErr *download.Error
		if errors.As(err, &transferErr) && transferErr.Kind == download.KindCanceled {
			status = model.StatusCanceled
		}
	}

	m.lifecycleMu.Lock()
	m.mu.Lock()
	job := state.Snapshot()
	paused := errors.Is(err, download.ErrPauseRequested) && job.Status == model.StatusPaused
	var transitionErr error
	publication, staged := m.publications[id]
	if !paused {
		if status == model.StatusFailed && !staged && !m.closed && ctx.Err() == nil &&
			job.RetryCount < m.retryPolicy.MaxRetries && download.IsRetryable(err) {
			status = model.StatusRetryWait
			now := time.Now()
			delay := retryDelay(err, job.RetryCount+1, m.retryPolicy, now)
			transitionErr = state.ScheduleRetry(now.Add(delay))
		} else {
			transitionErr = state.TransitionTo(status)
		}
		if transitionErr == nil && status == model.StatusCompleted {
			delete(m.publications, id)
		}
	}
	cancel := m.activeCancels[id]
	delete(m.activeCancels, id)
	saveErr := m.saveLocked()
	if status == model.StatusRetryWait && transitionErr == nil {
		if saveErr == nil {
			m.armRetryLocked(state.Snapshot())
		} else {
			// A failed write cannot safely authorize another transfer.
			pauseRetry(state)
		}
	}
	if transitionErr == nil {
		m.publishStatus(id, state.Snapshot().Status)
	}
	m.mu.Unlock()
	cancel(nil)
	if transitionErr != nil {
		slog.Error("could not record download outcome", "error", transitionErr)
	}
	if saveErr != nil {
		slog.Error("could not persist download outcome", "download", id, "error", saveErr)
	}
	if !paused && status != model.StatusRetryWait {
		// A response may have supplied the final name after the worker started.
		startingJob.Destination = job.Destination
		m.cleanupFinishedTransfer(startingJob, status, publication, staged, transitionErr == nil && saveErr == nil)
		if !staged && transitionErr == nil && saveErr == nil && job.Checkpoint != nil &&
			(startingJob.Checkpoint == nil || startingJob.Checkpoint.PartialPath != job.Checkpoint.PartialPath) {
			m.discardRetainedPartial(job)
		}
	} else if saveErr == nil && startingJob.Checkpoint != nil &&
		(job.Checkpoint == nil || startingJob.Checkpoint.PartialPath != job.Checkpoint.PartialPath) {
		m.discardRetainedPartial(startingJob)
	}
	m.lifecycleMu.Unlock()
	m.startAvailable()
}

func (m *Manager) claimNext() (context.Context, *model.DownloadState, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil, nil, nil
	}
	if err := m.restoreRetriesLocked(); err != nil {
		return nil, nil, err
	}
	if len(m.queue) == 0 || len(m.activeCancels) >= m.maxActive {
		return nil, nil, nil
	}

	id := m.queue[0]
	state := m.registry[id]
	job := state.Snapshot()
	if err := state.TransitionTo(model.StatusDownloading); err != nil {
		return nil, nil, fmt.Errorf("claim job %q: %w", id, err)
	}
	m.queue[0] = ""
	m.queue = m.queue[1:]
	if err := m.saveLocked(); err != nil {
		if store.WasReplaced(err) {
			// Startup will also read the visible claim as a paused job.
			job.Status = model.StatusPaused
			m.registry[id] = model.NewDownloadState(job)
			m.publishStatus(id, job.Status)
			return nil, nil, fmt.Errorf("claim job %q: %w", id, err)
		}
		m.registry[id] = model.NewDownloadState(job)
		m.queue = slices.Insert(m.queue, 0, id)
		return nil, nil, fmt.Errorf("claim job %q: %w", id, err)
	}
	m.wg.Add(1)
	ctx, cancel := context.WithCancelCause(context.Background())
	m.activeCancels[id] = cancel
	m.publishStatus(id, model.StatusDownloading)
	m.admitReadyRetriesLocked()

	return ctx, state, nil
}

// Shutdown stops scheduling and waits for workers to finish. Persistent
// managers pause their active downloads so they can be resumed after restart.
func (m *Manager) Shutdown() {
	m.lifecycleMu.Lock()
	m.mu.Lock()
	m.closed = true
	waiting := slices.AppendSeq(m.readyRetries, maps.Keys(m.retryTimers))
	m.readyRetries = nil
	for _, id := range waiting {
		m.stopRetryLocked(id)
		if m.snapshotPath == "" {
			if err := m.registry[id].TransitionTo(model.StatusCanceled); err != nil {
				slog.Error("could not cancel waiting retry", "download", id, "error", err)
			} else {
				m.publishStatus(id, model.StatusCanceled)
			}
		}
	}

	for id, cancel := range m.activeCancels {
		if m.snapshotPath == "" {
			cancel(nil)
			continue
		}
		state := m.registry[id]
		if state.Snapshot().Status == model.StatusDownloading {
			if err := state.TransitionTo(model.StatusPausing); err != nil {
				slog.Error("could not pause download on shutdown", "download", id, "error", err)
				cancel(nil)
				continue
			}
			m.publishStatus(id, model.StatusPausing)
		}
		cancel(download.ErrPauseRequested)
	}
	m.mu.Unlock()
	m.lifecycleMu.Unlock()

	m.wg.Wait()
	m.CloseSubscriptions()

	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if m.directoryLocks != nil {
		if err := m.directoryLocks.Close(); err != nil {
			slog.Error("could not release data directory locks", "error", err)
		}
		m.directoryLocks = nil
	}
}

// Pause interrupts a retry wait or asks a worker to checkpoint its transfer.
func (m *Manager) Pause(id string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrManagerClosed
	}
	state := m.registry[id]
	if state == nil {
		return fmt.Errorf("download %q: %w", id, ErrDownloadNotFound)
	}
	cancel := m.activeCancels[id]
	if cancel == nil {
		job := state.Snapshot()
		if job.Status != model.StatusRetryWait {
			return fmt.Errorf("cannot pause download %q in status %q: %w", id, job.Status, ErrInvalidState)
		}
		return m.pauseWaitingJobLocked(state, job)
	}
	err := state.TransitionTo(model.StatusPausing)
	if err != nil {
		return fmt.Errorf("cannot pause download %q: %w: %w", id, ErrInvalidState, err)
	}
	m.publishStatus(id, model.StatusPausing)
	cancel(download.ErrPauseRequested)
	return nil
}

// Resume requeues a paused download at the end of the FIFO.
func (m *Manager) Resume(id string) error {
	if err := m.requeue(id, model.StatusPaused); err != nil {
		return err
	}
	m.startAvailable()
	return nil
}

// Retry queues a failed download for a fresh transfer.
func (m *Manager) Retry(id string) error {
	if err := m.requeue(id, model.StatusFailed); err != nil {
		return err
	}
	m.startAvailable()
	return nil
}

func (m *Manager) requeue(id string, expected model.Status) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requeueLocked(id, expected)
}

func (m *Manager) requeueLocked(id string, expected model.Status) error {
	if m.closed {
		return ErrManagerClosed
	}
	state := m.registry[id]
	if state == nil {
		return fmt.Errorf("download %q: %w", id, ErrDownloadNotFound)
	}
	if m.activeCancels[id] != nil {
		return fmt.Errorf("cannot requeue download %q while its worker is active: %w", id, ErrInvalidState)
	}
	job := state.Snapshot()
	if job.Status != expected {
		return fmt.Errorf("cannot requeue download %q in status %q, expected %q: %w", id, job.Status, expected, ErrInvalidState)
	}
	if _, pending := m.publications[id]; pending {
		return fmt.Errorf("cannot requeue download %q with a pending publication: %w", id, ErrInvalidState)
	}
	if len(m.queue) >= m.maxQueued {
		return ErrQueueFull
	}
	if err := state.TransitionTo(model.StatusQueued); err != nil {
		return fmt.Errorf("cannot requeue download %q: %w: %w", id, ErrInvalidState, err)
	}
	if expected == model.StatusFailed {
		state.UpdateProgress(0, nil)
	}
	m.queue = append(m.queue, id)
	if err := m.saveLocked(); err != nil {
		if store.WasReplaced(err) {
			m.publishStatus(id, model.StatusQueued)
		} else {
			m.registry[id] = model.NewDownloadState(job)
			m.queue = m.queue[:len(m.queue)-1]
		}
		return err
	}
	m.publishStatus(id, model.StatusQueued)
	return nil
}

func (m *Manager) Get(id string) (model.Download, bool) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()

	state, ok := m.registry[id]
	if !ok {
		return model.Download{}, false
	}
	return state.Snapshot(), true
}

// List returns snapshots newest first, with equal creation times ordered by ID.
func (m *Manager) List() []model.Download {
	m.lifecycleMu.Lock()
	m.mu.Lock()
	list := make([]model.Download, 0, len(m.registry))

	for _, download := range m.registry {
		list = append(list, download.Snapshot())
	}

	m.mu.Unlock()
	m.lifecycleMu.Unlock()

	slices.SortFunc(list, func(a, b model.Download) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	return list
}

// Delete removes a finished job's record and leaves its output file intact.
func (m *Manager) Delete(id string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return ErrManagerClosed
	}
	state := m.registry[id]
	if state == nil {
		return fmt.Errorf("download %q: %w", id, ErrDownloadNotFound)
	}
	if m.activeCancels[id] != nil {
		return fmt.Errorf("cannot delete download %q while its worker is active: %w", id, ErrInvalidState)
	}
	if _, pending := m.publications[id]; pending {
		return fmt.Errorf("cannot delete download %q with a pending publication: %w", id, ErrInvalidState)
	}
	switch status := state.Snapshot().Status; status {
	case model.StatusCompleted, model.StatusFailed, model.StatusCanceled:
		delete(m.registry, id)
	default:
		return fmt.Errorf("cannot delete download %q in status %q: %w", id, status, ErrInvalidState)
	}

	err := m.saveLocked()
	if err != nil && !store.WasReplaced(err) {
		m.registry[id] = state
		return err
	}
	m.Publish(Event{Kind: EventDeleted, DownloadID: id})
	return err
}
