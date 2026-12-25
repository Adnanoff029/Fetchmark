package model

import "time"

type Download struct {
	ID              string
	SourceURL       string
	Destination     string
	Status          Status
	DownloadedBytes int64
	TotalBytes      *int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type Status string

const (
	StatusQueued      Status = "queued"
	StatusDownloading Status = "downloading"
	StatusPausing     Status = "pausing"
	StatusPaused      Status = "paused"
	StatusRetryWait   Status = "retry_wait"
	StatusCompleted   Status = "completed"
	StatusFailed      Status = "failed"
	StatusCanceled    Status = "canceled"
)

func (s Status) CanTransitionTo(next Status) bool {
	switch s {
	case StatusQueued:
		return next == StatusDownloading || next == StatusCanceled
	case StatusDownloading:
		return next == StatusCompleted || next == StatusPausing || next == StatusRetryWait || next == StatusFailed || next == StatusCanceled
	case StatusPausing:
		return next == StatusPaused || next == StatusCanceled
	case StatusPaused, StatusRetryWait, StatusFailed:
		return next == StatusQueued || next == StatusCanceled
	default:
		return false
	}
}
