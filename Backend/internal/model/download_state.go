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
	if download.ExpectedSHA256 != nil {
		digest := *download.ExpectedSHA256
		download.ExpectedSHA256 = &digest
	}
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
	if snapshot.ExpectedSHA256 != nil {
		digest := *snapshot.ExpectedSHA256
		snapshot.ExpectedSHA256 = &digest
	}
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

// SetDestination records the resolved filename before partial data is written.
func (s *DownloadState) SetDestination(destination string, autoName bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.download.Destination = destination
	s.download.AutoName = autoName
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
	if next == StatusRetryWait {
		return fmt.Errorf("use ScheduleRetry to transition to %q with a deadline", next)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.download.Status
	if !current.CanTransitionTo(next) {
		return fmt.Errorf("cannot transition download from %q to %q state", current, next)
	}
	s.download.Status = next
	s.download.RetryAt = time.Time{}
	if current == StatusFailed && next == StatusQueued {
		s.download.RetryCount = 0
	}
	if next == StatusCompleted || next == StatusCanceled || next == StatusFailed {
		s.download.Checkpoint = nil
	}
	s.download.UpdatedAt = time.Now()
	return nil
}

// ScheduleRetry retains only the progress that can be resumed on the next attempt.
func (s *DownloadState) ScheduleRetry(at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.download.Status.CanTransitionTo(StatusRetryWait) || at.IsZero() {
		return fmt.Errorf("cannot schedule retry from %q at %v", s.download.Status, at)
	}
	s.download.Status = StatusRetryWait
	s.download.RetryCount++
	s.download.RetryAt = at
	s.download.UpdatedAt = time.Now()
	s.restoreCheckpointProgress()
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
	s.restoreCheckpointProgress()
	s.download.Status = StatusPaused
	s.download.RetryAt = time.Time{}
	s.download.UpdatedAt = time.Now()
	return nil
}

func (s *DownloadState) restoreCheckpointProgress() {
	s.download.DownloadedBytes = 0
	s.download.TotalBytes = nil
	if checkpoint := s.download.Checkpoint; checkpoint != nil {
		s.download.DownloadedBytes = checkpoint.WrittenBytes
		if checkpoint.TotalKnown {
			total := checkpoint.TotalBytes
			s.download.TotalBytes = &total
		}
	}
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
