package manager

import "errors"

var (
	// ErrDownloadNotFound indicates that the requested ID is absent from the registry.
	ErrDownloadNotFound = errors.New("download not found")

	// ErrInvalidState indicates that the current job or worker state prevents an action.
	ErrInvalidState = errors.New("invalid download state")

	// ErrManagerClosed indicates that shutdown has started.
	ErrManagerClosed = errors.New("the manager is closed")

	// ErrQueueFull indicates that the FIFO has no space for another waiting job.
	ErrQueueFull = errors.New("download queue is full")
)
