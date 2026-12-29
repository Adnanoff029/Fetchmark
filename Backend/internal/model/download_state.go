package model

import (
	"fmt"
	"sync"
	"time"
)

type DownloadState struct {
	mu       sync.RWMutex
	download Download
}

func NewDownloadState(download Download) *DownloadState {
	if download.TotalBytes != nil {
		total := *download.TotalBytes
		download.TotalBytes = &total
	}
	if download.Checkpoint != nil {
		checkpoint := *download.Checkpoint
		download.Checkpoint = &checkpoint
	}
	return &DownloadState{download: download}
}

func (s *DownloadState) Snapshot() Download {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.download
	if snapshot.TotalBytes != nil {
		total := *snapshot.TotalBytes
		snapshot.TotalBytes = &total
	}
	if snapshot.Checkpoint != nil {
		checkpoint := *snapshot.Checkpoint
		snapshot.Checkpoint = &checkpoint
	}
	return snapshot
}

func (s *DownloadState) UpdateProgress(downloadedBytes int64, totalBytes *int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.download.DownloadedBytes = downloadedBytes
	s.download.TotalBytes = nil
	if totalBytes != nil {
		total := *totalBytes
		s.download.TotalBytes = &total
	}
	s.download.UpdatedAt = time.Now()
}

func (s *DownloadState) TransitionTo(next Status) error {
	if next == StatusPaused {
		return fmt.Errorf("use MarkPaused to transition to %q with a checkpoint", next)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.download.Status
	if !current.CanTransitionTo(next) {
		return fmt.Errorf("cannot transition download from %q to %q state", current, next)
	}
	s.download.Status = next
	if next == StatusCompleted || next == StatusCanceled || next == StatusFailed {
		s.download.Checkpoint = nil
	}
	s.download.UpdatedAt = time.Now()
	return nil
}

func (s *DownloadState) MarkPaused(checkpoint ResumeCheckpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.download.Status
	if !current.CanTransitionTo(StatusPaused) {
		return fmt.Errorf("cannot transition download from %q to paused state", current)
	}

	s.download.Checkpoint = &checkpoint
	s.download.DownloadedBytes = checkpoint.WrittenBytes
	s.download.TotalBytes = nil
	if checkpoint.TotalKnown {
		total := checkpoint.TotalBytes
		s.download.TotalBytes = &total
	}
	s.download.Status = StatusPaused
	s.download.UpdatedAt = time.Now()
	return nil
}

func (s *DownloadState) SetCheckpoint(checkpoint *ResumeCheckpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if checkpoint == nil {
		s.download.Checkpoint = nil
		return
	}

	saved := *checkpoint
	s.download.Checkpoint = &saved
}
