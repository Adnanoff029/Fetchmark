package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/engine"
	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/wailsapp/wails/v3/pkg/application"
)

type Job struct {
	ID              string `json:"id"`
	Destination     string `json:"destination"`
	Status          string `json:"status"`
	DownloadedBytes int64  `json:"downloadedBytes"`
	TotalBytes      *int64 `json:"totalBytes"`
}

type Progress struct {
	ID              string   `json:"id"`
	DownloadedBytes int64    `json:"downloadedBytes"`
	TotalBytes      *int64   `json:"totalBytes"`
	BytesPerSecond  *float64 `json:"bytesPerSecond"`
	ETASeconds      *float64 `json:"etaSeconds"`
}

func summary(job model.Download) Job {
	return Job{
		ID: job.ID, Destination: job.Destination, Status: string(job.Status),
		DownloadedBytes: job.DownloadedBytes, TotalBytes: job.TotalBytes,
	}
}

type Downloads struct {
	app        *application.App
	cfg        config.Config
	mu         sync.RWMutex
	jobs       *manager.Manager
	client     *http.Client
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	startupErr error
}

func (s *Downloads) ServiceStartup(ctx context.Context, _ application.ServiceOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Keep the window available to display startup failures.
	s.ctx = ctx
	s.startupErr = s.start(ctx)
	return nil
}

// RetryStartup lets the user recover after another instance releases the folders.
func (s *Downloads) RetryStartup() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx == nil || s.ctx.Err() != nil {
		return errors.New("Fetchmark is closing.")
	}
	if s.startupErr != nil {
		s.startupErr = s.start(s.ctx)
	}
	return s.ready()
}

func (s *Downloads) start(ctx context.Context) error {
	if err := s.cfg.PrepareDirectories(); err != nil {
		return errors.New("Check write access to the downloads and application data folders.")
	}
	client := engine.NewClient(s.cfg)
	jobs, err := engine.Open(s.cfg, client)
	if err != nil {
		client.CloseIdleConnections()
		if errors.Is(err, fsstate.ErrDirectoryInUse) {
			return errors.New("Another app is using the download folders. Quit other copies of Downloader or Fetchmark and try again.")
		}
		return errors.New("Could not load download history. Check access to the application data folder.")
	}
	s.client, s.jobs = client, jobs
	ctx, s.cancel = context.WithCancel(ctx)
	s.done = make(chan struct{})
	events, unsubscribe := jobs.Subscribe()
	go s.forward(ctx, events, unsubscribe)
	if err := jobs.StartQueued(); err != nil {
		s.stop()
		return errors.New("Could not start the saved queue. Check disk space and reopen Fetchmark.")
	}
	return nil
}

func (s *Downloads) ServiceShutdown() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ctx = nil
	s.stop()
	return nil
}

func (s *Downloads) stop() {
	if s.jobs == nil {
		return
	}
	s.cancel()
	<-s.done
	s.jobs.Shutdown()
	s.client.CloseIdleConnections()
	s.jobs = nil
}

func (s *Downloads) forward(ctx context.Context, events <-chan manager.Event, unsubscribe func()) {
	defer close(s.done)
	defer func() { unsubscribe() }()
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-events:
			if !ok {
				// A full manager buffer closes the subscription. Subscribe before
				// asking the UI for a new snapshot to cover the gap.
				unsubscribe()
				events, unsubscribe = s.jobs.Subscribe()
				s.app.Event.Emit("jobs:refresh", true)
				continue
			}
			switch event.Kind {
			case manager.EventStatus:
				if job, found := s.jobs.Get(event.DownloadID); found {
					s.app.Event.Emit("job:status", summary(job))
				}
			case manager.EventDeleted:
				s.app.Event.Emit("job:deleted", event.DownloadID)
			case manager.EventProgress:
				p := event.Progress
				update := Progress{ID: event.DownloadID, DownloadedBytes: p.DownloadedBytes, TotalBytes: p.TotalBytes}
				if p.SpeedAvailable {
					update.BytesPerSecond = &p.BytesPerSecond
				}
				if p.ETAAvailable {
					update.ETASeconds = &p.ETASeconds
				}
				s.app.Event.Emit("job:progress", update)
			}
		}
	}
}

func (s *Downloads) ready() error {
	if s.startupErr != nil {
		return s.startupErr
	}
	if s.jobs == nil {
		return errors.New("Fetchmark is closing.")
	}
	return nil
}

func (s *Downloads) List() ([]Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ready(); err != nil {
		return nil, err
	}
	jobs := s.jobs.List()
	result := make([]Job, len(jobs))
	for i, job := range jobs {
		result[i] = summary(job)
	}
	return result, nil
}

func (s *Downloads) Get(id string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ready(); err != nil {
		return Job{}, err
	}
	return s.get(id)
}

func (s *Downloads) get(id string) (Job, error) {
	job, found := s.jobs.Get(id)
	if !found {
		return Job{}, actionError(manager.ErrDownloadNotFound)
	}
	return summary(job), nil
}

func (s *Downloads) Add(sourceURL, destination string, expectedSHA256 *string) (Job, error) {
	return s.add(engine.Submission{SourceURL: sourceURL, Destination: destination, ExpectedSHA256: expectedSHA256})
}

func (s *Downloads) add(submission engine.Submission) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ready(); err != nil {
		return Job{}, err
	}
	if submission.Destination == "" {
		submission.AutoName = true
		submission.Destination = "Download"
	} else if err := checkDestination(s.cfg.DownloadDir, submission.Destination); err != nil {
		return Job{}, err
	}
	id, err := engine.Submit(s.jobs, submission)
	if err != nil {
		if submission.ID != "" {
			// The queue persists the ID before starting the transfer. A retry
			// after a lost reply or restart can recover the original job.
			if existing, ok := s.jobs.Get(submission.ID); ok && existing.SourceURL == submission.SourceURL {
				return summary(existing), nil
			}
		}
		var invalid *engine.ValidationError
		if errors.As(err, &invalid) {
			if invalid.Code == "invalid_sha256" {
				return Job{}, errors.New("Enter exactly 64 hexadecimal characters for SHA-256.")
			}
			return Job{}, invalid
		}
		return Job{}, actionError(err)
	}
	return s.get(id)
}

func checkDestination(dir, destination string) error {
	if err := download.ValidateDestination(destination); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.New("Cannot open the download folder. Check its permissions.")
	}
	defer root.Close()
	parent, err := root.Stat(filepath.Dir(destination))
	if err != nil || !parent.IsDir() {
		return errors.New("Choose an existing folder inside the download directory.")
	}
	if _, err := root.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		return errors.New("Choose a different filename. This path already exists or is inaccessible.")
	}
	return nil
}

func (s *Downloads) action(id string, run func(*manager.Manager, string) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ready(); err != nil {
		return err
	}
	return actionError(run(s.jobs, id))
}

func (s *Downloads) Pause(id string) error  { return s.action(id, (*manager.Manager).Pause) }
func (s *Downloads) Resume(id string) error { return s.action(id, (*manager.Manager).Resume) }
func (s *Downloads) Cancel(id string) error { return s.action(id, (*manager.Manager).Cancel) }
func (s *Downloads) Retry(id string) error  { return s.action(id, (*manager.Manager).Retry) }
func (s *Downloads) Delete(id string) error { return s.action(id, (*manager.Manager).Delete) }

func (s *Downloads) OpenFolder() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.ready(); err != nil {
		return err
	}
	if err := s.app.Browser.OpenFile(s.cfg.DownloadDir); err != nil {
		return errors.New("Could not open the downloads folder.")
	}
	return nil
}

func actionError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, manager.ErrQueueFull):
		return errors.New("The queue is full. Wait for a slot or cancel a queued download.")
	case errors.Is(err, manager.ErrDownloadNotFound):
		return errors.New("This download is no longer in the list.")
	case errors.Is(err, manager.ErrInvalidState):
		return errors.New("The download changed. Check its current status and try again.")
	case errors.Is(err, manager.ErrManagerClosed):
		return errors.New("Fetchmark is closing.")
	default:
		return errors.New("Could not save the change. Check disk space and folder permissions.")
	}
}
