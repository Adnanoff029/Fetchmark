package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
)

type Manager struct {
	mu            sync.Mutex
	registry      map[string]*model.DownloadState
	queue         []string
	maxActive     int
	client        *http.Client
	downloadDir   string
	idleTimeout   time.Duration
	activeCancels map[string]context.CancelCauseFunc
	closed        bool
	wg            sync.WaitGroup
}

// NewManager uses a positive active limit and a configured transfer client.
func NewManager(maxActive int, client *http.Client, downloadDir string, idleTimeout time.Duration) *Manager {
	return &Manager{
		registry:      make(map[string]*model.DownloadState),
		maxActive:     maxActive,
		client:        client,
		downloadDir:   downloadDir,
		idleTimeout:   idleTimeout,
		activeCancels: make(map[string]context.CancelCauseFunc),
		closed:        false,
	}
}

func (m *Manager) Enqueue(id, sourceURL, destination string) error {
	if err := m.enqueue(id, sourceURL, destination); err != nil {
		return err
	}
	m.startAvailable()
	return nil
}

func (m *Manager) enqueue(id, sourceURL, destination string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("The manager is closed")
	}
	if _, exists := m.registry[id]; exists {
		return fmt.Errorf("download %q already exists", id)
	}
	now := time.Now()
	m.registry[id] = model.NewDownloadState(
		model.Download{
			ID:              id,
			SourceURL:       sourceURL,
			Destination:     destination,
			Status:          model.StatusQueued,
			DownloadedBytes: 0,
			CreatedAt:       now,
			UpdatedAt:       now,
		},
	)
	m.queue = append(m.queue, id)
	return nil
}

func (m *Manager) startAvailable() {
	for {
		ctx, state, err := m.claimNext()
		if err != nil {
			slog.Error("could not start queued download", "error", err)
			return
		}
		if state == nil {
			return
		}
		go m.run(ctx, state)
	}
}

// Cancel removes a queued or paused job or asks its active worker to stop.
func (m *Manager) Cancel(id string) error {
	m.mu.Lock()
	state := m.registry[id]
	if state == nil {
		m.mu.Unlock()
		return fmt.Errorf("download %q not found", id)
	}
	job := state.Snapshot()
	if cancel := m.activeCancels[id]; cancel != nil {
		if job.Status == model.StatusPausing || job.Status == model.StatusPaused {
			m.mu.Unlock()
			return fmt.Errorf("download %q is still finishing its pause", id)
		}
		cancel(nil)
		m.mu.Unlock()
		return nil
	}
	if job.Status == model.StatusCanceled {
		m.mu.Unlock()
		return nil
	}
	if job.Status != model.StatusQueued && job.Status != model.StatusPaused {
		m.mu.Unlock()
		return fmt.Errorf("cannot cancel download %q in status %q", id, job.Status)
	}
	if err := state.TransitionTo(model.StatusCanceled); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("cancel download %q: %w", id, err)
	}
	if index := slices.Index(m.queue, id); index >= 0 {
		m.queue = slices.Delete(m.queue, index, index+1)
	}
	m.mu.Unlock()
	if err := download.DiscardPartial(m.downloadDir, job.Destination, job.Checkpoint); err != nil {
		return fmt.Errorf("remove partial for canceled download %q: %w", id, err)
	}
	return nil
}

func (m *Manager) run(ctx context.Context, state *model.DownloadState) {
	defer m.wg.Done()
	id := state.Snapshot().ID
	err := download.DownloadWithState(ctx, m.client, m.downloadDir, state, m.idleTimeout, nil)
	status := model.StatusCompleted
	if err != nil {
		status = model.StatusFailed
		// The engine's idle timeout also wraps context.Canceled.
		var transferErr *download.Error
		if errors.As(err, &transferErr) && transferErr.Kind == download.KindCanceled {
			status = model.StatusCanceled
		}
	}

	job := state.Snapshot()
	paused := errors.Is(err, download.ErrPauseRequested) && job.Status == model.StatusPaused
	if !paused && (status == model.StatusFailed || status == model.StatusCanceled) {
		if err := download.DiscardPartial(m.downloadDir, job.Destination, job.Checkpoint); err != nil {
			slog.Error("could not remove partial file", "download", id, "error", err)
		}
	}
	m.mu.Lock()
	var transitionErr error
	if !paused {
		transitionErr = state.TransitionTo(status)
	}
	cancel := m.activeCancels[id]
	delete(m.activeCancels, id)
	m.mu.Unlock()
	cancel(nil)
	if transitionErr != nil {
		slog.Error("could not record download outcome", "error", transitionErr)
	}
	m.startAvailable()
}

func (m *Manager) claimNext() (context.Context, *model.DownloadState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.queue) == 0 || len(m.activeCancels) >= m.maxActive || m.closed {
		return nil, nil, nil
	}

	id := m.queue[0]
	state := m.registry[id]
	if err := state.TransitionTo(model.StatusDownloading); err != nil {
		return nil, nil, fmt.Errorf("claim job %q: %w", id, err)
	}
	m.wg.Add(1)
	m.queue[0] = ""
	m.queue = m.queue[1:]
	ctx, cancel := context.WithCancelCause(context.Background())
	m.activeCancels[id] = cancel

	return ctx, state, nil
}

func (m *Manager) Shutdown() {
	m.mu.Lock()
	m.closed = true

	cancels := make([]context.CancelCauseFunc, 0, len(m.activeCancels))
	for _, cancel := range m.activeCancels {
		cancels = append(cancels, cancel)
	}
	m.mu.Unlock()

	for _, cancel := range cancels {
		cancel(nil)
	}

	m.wg.Wait()
}

// Pause asks a running worker to checkpoint its transfer and release its slot.
func (m *Manager) Pause(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("the manager is closed")
	}
	state := m.registry[id]
	if state == nil {
		return fmt.Errorf("download state %q not found", id)
	}
	cancel := m.activeCancels[id]
	if cancel == nil {
		return fmt.Errorf("cannot pause download %q in status %q", id, state.Snapshot().Status)
	}
	err := state.TransitionTo(model.StatusPausing)
	if err != nil {
		return fmt.Errorf("not able to pause the download %q: %w", id, err)
	}
	cancel(download.ErrPauseRequested)
	return nil
}

// Resume requeues a paused download at the end of the FIFO.
func (m *Manager) Resume(id string) error {
	if err := m.requeuePaused(id); err != nil {
		return err
	}
	m.startAvailable()
	return nil
}

func (m *Manager) requeuePaused(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("the manager is closed")
	}
	state := m.registry[id]
	if state == nil {
		return fmt.Errorf("download %q not found", id)
	}
	if m.activeCancels[id] != nil {
		return fmt.Errorf("download %q still has an active worker", id)
	}
	if status := state.Snapshot().Status; status != model.StatusPaused {
		return fmt.Errorf("cannot resume download %q in status %q", id, status)
	}
	if err := state.TransitionTo(model.StatusQueued); err != nil {
		return fmt.Errorf("resume download %q: %w", id, err)
	}
	m.queue = append(m.queue, id)
	return nil
}
