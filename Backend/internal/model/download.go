package model

import "time"

// MaxParallelRanges is the number of intervals representable in CompletedMask.
const MaxParallelRanges = 16

type ResumeCheckpoint struct {
	PartialPath   string
	WrittenBytes  int64
	TotalBytes    int64
	TotalKnown    bool
	IfRange       string
	ResponseURL   string
	RangeCount    uint8  // Zero means WrittenBytes is a contiguous prefix.
	CompletedMask uint16 // Bit i identifies a verified interval in the saved plan.
}

// PendingPublication identifies a complete partial awaiting publication.
type PendingPublication struct {
	PartialPath string
	Size        int64
}

type Download struct {
	ID              string
	SourceURL       string
	Destination     string
	AutoName        bool
	ExpectedSHA256  *SHA256Digest
	Status          Status
	DownloadedBytes int64
	TotalBytes      *int64
	CreatedAt       time.Time
	UpdatedAt       time.Time
	Checkpoint      *ResumeCheckpoint
	RetryCount      int
	RetryAt         time.Time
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

// Valid reports whether s is a recognized download status.
func (s Status) Valid() bool {
	switch s {
	case StatusQueued, StatusDownloading, StatusPausing, StatusPaused,
		StatusRetryWait, StatusCompleted, StatusFailed, StatusCanceled:
		return true
	default:
		return false
	}
}

func (s Status) CanTransitionTo(next Status) bool {
	switch s {
	case StatusQueued:
		return next == StatusDownloading || next == StatusCanceled
	case StatusDownloading:
		return next == StatusCompleted || next == StatusPausing || next == StatusRetryWait || next == StatusFailed || next == StatusCanceled
	case StatusPausing:
		return next == StatusPaused || next == StatusCanceled || next == StatusCompleted || next == StatusFailed
	case StatusRetryWait:
		return next == StatusQueued || next == StatusPaused || next == StatusCanceled
	case StatusPaused, StatusFailed:
		return next == StatusQueued || next == StatusCanceled
	default:
		return false
	}
}
