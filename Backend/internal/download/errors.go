package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// ErrPauseRequested is the context cancellation cause for an explicit pause request.
var ErrPauseRequested = errors.New("download pause requested")

// ErrorKind identifies a failure category without requiring message parsing.
type ErrorKind string

const (
	KindValidation ErrorKind = "validation"
	KindHTTP       ErrorKind = "http"
	KindNetwork    ErrorKind = "network"
	KindFilesystem ErrorKind = "filesystem"
	KindProtocol   ErrorKind = "protocol"
	KindRedirect   ErrorKind = "redirect"
	KindCanceled   ErrorKind = "canceled"
	KindTimeout    ErrorKind = "timeout"
)

// Error describes an operation's failure and preserves the original error.
// Use errors.As to inspect Kind and errors.Is/As to inspect the underlying cause.
type Error struct {
	Kind ErrorKind
	Op   string
	Err  error
}

func (e *Error) Error() string {
	return e.Op + ": " + causeText(e.Err)
}

func (e *Error) Unwrap() error { return e.Err }

// Omit request URLs from direct and joined causes when formatting our errors.
// Unwrap still exposes the original url.Error for programmatic inspection.
func causeText(err error) string {
	if requestErr, ok := err.(*url.Error); ok {
		return causeText(requestErr.Err)
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var parts []string
		for _, cause := range joined.Unwrap() {
			parts = append(parts, causeText(cause))
		}
		return strings.Join(parts, "\n")
	}
	return fmt.Sprint(err)
}

// HTTPStatusError records an unacceptable response without storing its body.
type HTTPStatusError struct {
	StatusCode int
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("unexpected HTTP status %d (%s)", e.StatusCode, http.StatusText(e.StatusCode))
}

// SizeMismatchError records a completed copy whose size differs from the header.
type SizeMismatchError struct {
	Expected int64
	Received int64
}

func (e *SizeMismatchError) Error() string {
	return fmt.Sprintf("received %d bytes, expected %d", e.Received, e.Expected)
}

func (e *SizeMismatchError) Unwrap() error {
	if e.Received < e.Expected {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func failure(kind ErrorKind, op string, err error) error {
	return &Error{Kind: kind, Op: op, Err: err}
}

func networkFailure(op string, err error) error {
	kind := KindNetwork
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		kind = KindTimeout
	}
	return failure(kind, op, err)
}

// interrupted is called only when ctx has a cancellation cause. Preserve both
// custom causes and the standard context error, as well as any transfer error.
func interrupted(ctx context.Context, op string, err error) error {
	cause := context.Cause(ctx)
	kind := KindCanceled
	if errors.Is(cause, ErrTransferIdleTimeout) || errors.Is(cause, context.DeadlineExceeded) {
		kind = KindTimeout
	}
	return failure(kind, op, errors.Join(cause, ctx.Err(), err))
}

// Wrapping both sides of io.Copy distinguishes a failed network read from a
// failed disk write even when their underlying error types happen to overlap.
func copyBody(dst io.Writer, src io.Reader) (int64, error) {
	return io.Copy(fileWriter{dst}, responseReader{src})
}

type responseReader struct{ io.Reader }

func (r responseReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			err = failure(KindProtocol, "read response body", err)
		} else {
			err = networkFailure("read response body", err)
		}
	}
	return n, err
}

type fileWriter struct{ io.Writer }

func (w fileWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = failure(KindFilesystem, "write partial file", err)
	}
	return n, err
}
