package download

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Download streams an HTTP(S) resource into destination, relative to downloadDir.
// downloadDir and any destination subdirectories must already exist. Existing
// files are never overwritten, and file operations cannot escape downloadDir.
// idleTimeout must be positive and limits how long a response body read can block.
func Download(ctx context.Context, client *http.Client, sourceURL, downloadDir, destination string, idleTimeout time.Duration) error {
	return DownloadWithProgress(ctx, client, sourceURL, downloadDir, destination, idleTimeout, nil)
}

// DownloadWithProgress downloads a file and calls onProgress, if set, with the
// cumulative bytes written to the temporary file. It calls onProgress
// synchronously after each write that accepts bytes. A progress update can
// precede a transfer failure, so use the returned error to determine success.
func DownloadWithProgress(ctx context.Context, client *http.Client, sourceURL, downloadDir, destination string, idleTimeout time.Duration, onProgress func(Progress)) error {
	if ctx == nil {
		return failure(KindValidation, "validate context", errors.New("context is required"))
	}
	if idleTimeout <= 0 {
		return failure(KindValidation, "validate idle timeout", errors.New("transfer idle timeout must be positive"))
	}
	if client == nil {
		return failure(KindValidation, "validate client", errors.New("HTTP client is required"))
	}
	if err := validateURL(sourceURL); err != nil {
		return failure(KindValidation, "validate URL", err)
	}
	if err := validateDestination(destination); err != nil {
		return failure(KindValidation, "validate destination", err)
	}
	if strings.TrimSpace(downloadDir) == "" {
		return failure(KindValidation, "validate download directory", errors.New("download directory must not be empty"))
	}
	if ctx.Err() != nil {
		return interrupted(ctx, "start download", nil)
	}
	root, err := os.OpenRoot(downloadDir)
	if err != nil {
		return failure(KindFilesystem, "open download directory", err)
	}
	defer root.Close()
	// Pin the parent directory so even a later symlink replacement cannot redirect
	// temporary file creation, publication, or cleanup outside the opened tree.
	parent, err := root.OpenRoot(filepath.Dir(destination))
	if err != nil {
		return failure(KindFilesystem, "open destination directory", err)
	}
	defer parent.Close()

	downloadCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	request, err := http.NewRequestWithContext(downloadCtx, http.MethodGet, sourceURL, nil)
	if err != nil {
		return failure(KindValidation, "create request", err)
	}

	// Copy the client instead of changing a caller's shared redirect policy.
	localClient := *client
	localClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if err := validateURL(req.URL.String()); err != nil {
			return failure(KindValidation, "invalid redirect", err)
		}
		if client.CheckRedirect != nil {
			err := client.CheckRedirect(req, via)
			if err == nil || err == http.ErrUseLastResponse {
				return err
			}
			return failure(KindRedirect, "follow redirect", err)
		}
		if len(via) >= 10 {
			return failure(KindRedirect, "follow redirect", errors.New("stopped after 10 redirects"))
		}
		return nil
	}
	response, err := localClient.Do(request)
	if err != nil {
		if downloadCtx.Err() != nil {
			return interrupted(downloadCtx, "request download", err)
		}
		var classified *Error
		if errors.As(err, &classified) {
			return failure(classified.Kind, "request download", err)
		}
		return networkFailure("request download", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return failure(KindHTTP, "check response", &HTTPStatusError{StatusCode: response.StatusCode})
	}

	tempName := ".download-" + rand.Text() + ".part"
	tempFile, err := parent.OpenFile(tempName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return failure(KindFilesystem, "create partial file", err)
	}
	defer parent.Remove(tempName)

	reader := &idleReader{
		reader:  response.Body,
		timeout: idleTimeout,
		cancel:  cancel,
	}

	var writer io.Writer = tempFile
	if onProgress != nil {
		report := func(written int64) {
			onProgress(Progress{
				DownloadedBytes: written,
				TotalBytes:      response.ContentLength,
				TotalKnown:      response.ContentLength >= 0,
			})
		}
		report(0)
		writer = &progressWriter{writer: tempFile, onProgress: report}
	}
	written, copyErr := copyBody(writer, reader)
	closeErr := tempFile.Close()
	if downloadCtx.Err() != nil {
		copyErr = interrupted(downloadCtx, "download stopped", copyErr)
	}
	if closeErr != nil {
		copyErr = errors.Join(copyErr, failure(KindFilesystem, "close partial file", closeErr))
	}
	if copyErr != nil {
		return copyErr
	}

	if response.ContentLength >= 0 && written != response.ContentLength {
		return failure(KindProtocol, "verify download size", &SizeMismatchError{Expected: response.ContentLength, Received: written})
	}

	if err := parent.Link(tempName, filepath.Base(destination)); err != nil {
		return failure(KindFilesystem, "publish download", err)
	}
	return nil
}

func validateURL(source string) error {
	parsed, err := url.Parse(source)
	// Do not include the original URL in validation errors: it may contain secrets.
	if err != nil {
		return errors.New("invalid download URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("download URL must use HTTP or HTTPS")
	}
	if parsed.Opaque != "" || parsed.Hostname() == "" {
		return errors.New("download URL must contain a host")
	}
	if strings.HasPrefix(parsed.Host, "[") {
		if ip, err := netip.ParseAddr(parsed.Hostname()); err != nil || !ip.Is6() {
			return errors.New("download URL contains an invalid IPv6 host")
		}
	} else if strings.Contains(parsed.Hostname(), ":") {
		return errors.New("download URL IPv6 hosts must be enclosed in brackets")
	}
	if strings.HasSuffix(parsed.Host, ":") {
		return errors.New("download URL port must not be empty")
	}
	if port := parsed.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errors.New("download URL port must be between 1 and 65535")
		}
	}
	return nil
}
