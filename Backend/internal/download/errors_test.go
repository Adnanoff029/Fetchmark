package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
	for _, tc := range []struct {
		code       int
		retryAfter string
	}{
		{http.StatusNotFound, ""},
		{http.StatusServiceUnavailable, "120"},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				response := textResponse(r, tc.code, "error page")
				if tc.retryAfter != "" {
					response.Header.Set("Retry-After", tc.retryAfter)
				}
				return response, nil
			})}
			err := Download(t.Context(), client, "https://example.com/file", t.TempDir(), "file", time.Second)
			requireErrorKind(t, err, KindHTTP)
			var status *HTTPStatusError
			if !errors.As(err, &status) || status.StatusCode != tc.code {
				t.Fatalf("missing HTTP status %d: %v", tc.code, err)
			}
			if status.RetryAfter != tc.retryAfter {
				t.Fatalf("Retry-After = %q, want %q", status.RetryAfter, tc.retryAfter)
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

func TestWrappedRequestSecretsStayOutOfErrorsAndLogs(t *testing.T) {
	cause := errors.New("Authorization: Bearer auth-value\r\nCookie: session=cookie-value")
	requestErr := &url.Error{
		Op: "Get", URL: "https://user:password-value@example.com/file?token=query-value", Err: cause,
	}
	wrapped := fmt.Errorf("proxy authorization: proxy-value: %w", requestErr)
	err := networkFailure("request download", errors.Join(wrapped, context.DeadlineExceeded))
	var logs strings.Builder
	slog.New(slog.NewJSONHandler(&logs, nil)).Error("transfer failed", "error", err)
	for _, output := range []string{err.Error(), logs.String()} {
		for _, secret := range []string{"password-value", "query-value", "auth-value", "cookie-value", "proxy-value"} {
			if strings.Contains(output, secret) {
				t.Errorf("formatted output includes %s", secret)
			}
		}
		if !strings.Contains(output, "request download") || !strings.Contains(output, context.DeadlineExceeded.Error()) {
			t.Error("formatted output lost the operation or deadline")
		}
	}
	var original *url.Error
	if !errors.Is(err, cause) || !errors.As(err, &original) || original != requestErr {
		t.Fatal("redaction lost the underlying network error")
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

func TestCopyBodyLimitsReadSize(t *testing.T) {
	const limit = 32 * 1024
	payload := strings.Repeat("0123456789", 10000)
	src := strings.NewReader(payload)
	var dst strings.Builder
	largestRead := 0
	written, err := copyBody(&dst, readFunc(func(p []byte) (int, error) {
		largestRead = max(largestRead, len(p))
		return src.Read(p)
	}))
	if err != nil {
		t.Fatal(err)
	}
	if largestRead > limit {
		t.Errorf("largest read requested %d bytes, limit is %d", largestRead, limit)
	}
	if written != int64(len(payload)) || dst.String() != payload {
		t.Errorf("copied %d bytes, want all %d bytes in order", written, len(payload))
	}
}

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
		{"disk full", strings.NewReader("data"), writeFunc(func([]byte) (int, error) {
			return 2, syscall.ENOSPC
		}), KindFilesystem, syscall.ENOSPC},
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
