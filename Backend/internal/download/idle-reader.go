package download

import (
	"context"
	"errors"
	"io"
	"time"
)

// ErrTransferIdleTimeout indicates that a response body read exceeded its timeout.
var ErrTransferIdleTimeout = errors.New("download stalled")

type idleReader struct {
	reader  io.Reader
	timeout time.Duration
	cancel  context.CancelCauseFunc
}

func (r *idleReader) Read(p []byte) (int, error) {
	timer := time.AfterFunc(r.timeout, func() {
		r.cancel(ErrTransferIdleTimeout)
	})
	defer timer.Stop()

	return r.reader.Read(p)
}
