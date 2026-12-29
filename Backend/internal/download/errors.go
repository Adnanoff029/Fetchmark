package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
)

const (
	copyBufferSize = 32 * 1024
)

// ErrPauseRequested is the context cancellation cause for an explicit pause request.
var (
	ErrPauseRequested   = errors.New("download pause requested")
	ErrChecksumMismatch = errors.New("SHA-256 checksum mismatch")
)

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

// safeDetail contains only messages constructed by the downloader from trusted
// text and numbers. External errors can include complete requests or headers.
type safeDetail string

func (d safeDetail) Error() string { return string(d) }

// Format known causes without printing arbitrary error or wrapper text.
// Unwrap still exposes the original errors for errors.Is and errors.As.
func causeText(err error) string {
	switch cause := err.(type) {
	case *Error, *HTTPStatusError, *SizeMismatchError, syscall.Errno, safeDetail:
		return cause.Error()
	case *url.Error:
		return causeText(cause.Err)
	case *net.DNSError:
		return "DNS lookup failed"
	case interface{ Unwrap() []error }:
		var parts []string
		for _, child := range cause.Unwrap() {
			parts = append(parts, causeText(child))
		}
		return strings.Join(parts, "\n")
	case interface{ Unwrap() error }:
		return causeText(cause.Unwrap())
	}
	switch err {
	case context.Canceled, context.DeadlineExceeded, io.ErrShortWrite, io.ErrUnexpectedEOF,
		os.ErrExist, os.ErrNotExist, os.ErrPermission, os.ErrClosed,
		ErrPauseRequested, ErrTransferIdleTimeout, ErrChecksumMismatch, ErrNonPublicAddress:
		return err.Error()
	default:
		return "details withheld"
	}
}

// HTTPStatusError records an unacceptable response without storing its body.
type HTTPStatusError struct {
	StatusCode int
	RetryAfter string // Raw Retry-After header value, empty when absent.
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

func copyBody(dst io.Writer, src io.Reader) (int64, error) {
	buf := make([]byte, copyBufferSize)
	return io.CopyBuffer(fileWriter{dst}, responseReader{src}, buf)
}
