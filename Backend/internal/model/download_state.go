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
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.download.Status
	if !current.CanTransitionTo(next) {
		return fmt.Errorf("cannot transition download from %q to %q state", current, next)
	}
	s.download.Status = next
	s.download.UpdatedAt = time.Now()
	return nil
}
