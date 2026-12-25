package download

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func requireErrorKind(t *testing.T, err error, want ErrorKind) *Error {
	t.Helper()
	var classified *Error
	if !errors.As(err, &classified) || classified.Kind != want {
		t.Fatalf("expected error kind %q, got %v", want, err)
	}
	return classified
}

func TestDownloadValidationErrorCategory(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Error("invalid input must not send a request")
		return nil, errors.New("unexpected request")
	})}
	root := t.TempDir()
	for _, tc := range []struct {
		name        string
		ctx         context.Context
		client      *http.Client
		url         string
		dir         string
		destination string
		timeout     time.Duration
	}{
		{"context", nil, client, "https://example.com/file", root, "file", time.Second},
		{"client", t.Context(), nil, "https://example.com/file", root, "file", time.Second},
		{"URL", t.Context(), client, "ftp://example.com/file", root, "file", time.Second},
		{"destination", t.Context(), client, "https://example.com/file", root, "NUL.txt", time.Second},
		{"directory", t.Context(), client, "https://example.com/file", "", "file", time.Second},
		{"timeout", t.Context(), client, "https://example.com/file", root, "file", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Download(tc.ctx, tc.client, tc.url, tc.dir, tc.destination, tc.timeout)
			requireErrorKind(t, err, KindValidation)
		})
	}
}

func TestDownloadHTTPStatusDetails(t *testing.T) {
	for _, code := range []int{http.StatusNotFound, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return textResponse(r, code, "error page"), nil
			})}
			err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file", time.Second)
			requireErrorKind(t, err, KindHTTP)
			var status *HTTPStatusError
			if !errors.As(err, &status) || status.StatusCode != code {
				t.Fatalf("missing HTTP status %d: %v", code, err)
			}
		})
	}
}

func TestDownloadNetworkCause(t *testing.T) {
	want := &net.DNSError{Err: "test lookup failure", Name: "example.com"}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, want
	})}
	err := Download(t.Context(), client, "https://user:password@example.com/file?token=secret", t.TempDir(), "file", time.Second)
	requireErrorKind(t, err, KindNetwork)
	var requestErr *url.Error
	var dnsErr *net.DNSError
	if !errors.Is(err, want) || !errors.As(err, &requestErr) || !errors.As(err, &dnsErr) {
		t.Fatalf("network causes were not preserved: %v", err)
	}
	if strings.Contains(err.Error(), "password") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("request URL secrets appeared in the formatted error: %v", err)
	}
}

func TestDownloadTransportTimeoutCategory(t *testing.T) {
	want := &net.DNSError{Err: "test lookup timeout", Name: "example.com", IsTimeout: true}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, want
	})}
	err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file", time.Second)
	requireErrorKind(t, err, KindTimeout)
	var timeout net.Error
	if !errors.Is(err, want) || !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("transport timeout cause was not preserved: %v", err)
	}
}

func TestJoinedRequestCauseFormatting(t *testing.T) {
	requestErr := &url.Error{
		Op:  "Get",
		URL: "https://user:password@example.com/file?token=secret",
		Err: context.Canceled,
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("user stopped this job")
	cancel(cause)
	err := interrupted(ctx, "request download", requestErr)
	requireErrorKind(t, err, KindCanceled)
	if strings.Contains(err.Error(), "password") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("joined request cause exposed URL secrets: %v", err)
	}
	var original *url.Error
	if !errors.Is(err, cause) || !errors.As(err, &original) || original != requestErr {
		t.Fatalf("formatting must preserve original causes: %v", err)
	}
}

func TestDownloadFilesystemCause(t *testing.T) {
	err := Download(t.Context(), &http.Client{}, "https://example.com/file", filepath.Join(t.TempDir(), "missing"), "file", time.Second)
	requireErrorKind(t, err, KindFilesystem)
	var pathErr *os.PathError
	if !errors.Is(err, os.ErrNotExist) || !errors.As(err, &pathErr) {
		t.Fatalf("filesystem cause was not preserved: %v", err)
	}
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

type writeFunc func([]byte) (int, error)

func (f writeFunc) Write(p []byte) (int, error) { return f(p) }

func TestCopyBodyDistinguishesReadAndWriteFailures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   io.Reader
		dst   io.Writer
		kind  ErrorKind
		cause error
	}{
		// Use the same cause on both sides: classification follows the operation,
		// not an assumption about which error types a network or disk can return.
		{"read", readFunc(func([]byte) (int, error) { return 0, os.ErrPermission }), io.Discard, KindNetwork, os.ErrPermission},
		{"write", strings.NewReader("data"), writeFunc(func([]byte) (int, error) { return 0, os.ErrPermission }), KindFilesystem, os.ErrPermission},
		{"short write", strings.NewReader("data"), writeFunc(func(p []byte) (int, error) { return len(p) - 1, nil }), KindFilesystem, io.ErrShortWrite},
		{"truncated read", readFunc(func([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }), io.Discard, KindProtocol, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := copyBody(tc.dst, tc.src)
			requireErrorKind(t, err, tc.kind)
			if !errors.Is(err, tc.cause) {
				t.Fatalf("cause %v was not preserved: %v", tc.cause, err)
			}
		})
	}
}

func TestDownloadBodyReadFailureCategoryAndCleanup(t *testing.T) {
	want := errors.New("broken connection")
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp := textResponse(r, http.StatusOK, "")
		resp.ContentLength = -1
		resp.Body = io.NopCloser(readFunc(func([]byte) (int, error) { return 0, want }))
		return resp, nil
	})}
	dir := t.TempDir()
	err := Download(t.Context(), client, "https://example.com/file", dir, "file", time.Second)
	requireErrorKind(t, err, KindNetwork)
	if !errors.Is(err, want) {
		t.Fatalf("body read cause was not preserved: %v", err)
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil || len(entries) != 0 {
		t.Fatalf("failed download cleanup: entries=%v, error=%v", entries, readErr)
	}
}

func TestDownloadSizeMismatchDetails(t *testing.T) {
	for _, expected := range []int64{3, 100} {
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp := textResponse(r, http.StatusOK, "hello")
			resp.ContentLength = expected
			return resp, nil
		})}
		err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file", time.Second)
		requireErrorKind(t, err, KindProtocol)
		var mismatch *SizeMismatchError
		if !errors.As(err, &mismatch) || mismatch.Expected != expected || mismatch.Received != 5 {
			t.Fatalf("size mismatch details were not preserved: %v", err)
		}
		if expected > 5 && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("short body must preserve unexpected EOF: %v", err)
		}
	}
}

func TestDownloadContextErrorCategories(t *testing.T) {
	custom := errors.New("user stopped this job")
	canceled, cancelCause := context.WithCancelCause(t.Context())
	cancelCause(custom)
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		kind  ErrorKind
		cause error
	}{
		{"custom cancellation", canceled, KindCanceled, custom},
		{"deadline", expired, KindTimeout, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Download(tc.ctx, &http.Client{}, "https://example.com/file", t.TempDir(), "file", time.Second)
			requireErrorKind(t, err, tc.kind)
			if !errors.Is(err, tc.cause) || !errors.Is(err, tc.ctx.Err()) {
				t.Fatalf("context causes were not preserved: %v", err)
			}
		})
	}
}

func TestDownloadPreservesUseLastResponse(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp := textResponse(r, http.StatusFound, "redirect")
			resp.Header.Set("Location", "https://example.com/next")
			return resp, nil
		}),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file", time.Second)
	// ErrUseLastResponse must reach net/http unchanged: the engine should receive
	// the 302 response rather than report a rejected redirect or network failure.
	requireErrorKind(t, err, KindHTTP)
	var status *HTTPStatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusFound {
		t.Fatalf("expected the original redirect response, got %v", err)
	}
}
