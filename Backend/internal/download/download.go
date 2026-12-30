package download

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
)

func downloadWithProgress(ctx context.Context, client *http.Client, sourceURL, downloadDir, destination string,
	idleTimeout time.Duration, onProgress func(Progress), requestIdentity bool, onPaused func(model.ResumeCheckpoint) error,
	checkpoint *model.ResumeCheckpoint, options *checkpointOptions, expectedSHA256 *model.SHA256Digest, parallelWorkers int,
) error {
	if ctx == nil {
		return failure(KindValidation, "validate context", safeDetail("context is required"))
	}
	if idleTimeout <= 0 {
		return failure(KindValidation, "validate idle timeout", safeDetail("transfer idle timeout must be positive"))
	}
	if parallelWorkers < 1 || parallelWorkers > model.MaxParallelRanges {
		return failure(KindValidation, "validate worker count", safeDetail(fmt.Sprintf("workers must be between 1 and %d", model.MaxParallelRanges)))
	}
	if options != nil && (options.interval <= 0 || options.save == nil) {
		return failure(KindValidation, "validate checkpoint options", safeDetail("checkpointing requires a positive interval and a save callback"))
	}
	if client == nil {
		return failure(KindValidation, "validate client", safeDetail("HTTP client is required"))
	}
	if err := ValidateURL(sourceURL); err != nil {
		return failure(KindValidation, "validate URL", safeDetail(err.Error()))
	}
	if err := ValidateDestination(destination); err != nil {
		return failure(KindValidation, "validate destination", safeDetail(err.Error()))
	}
	if strings.TrimSpace(downloadDir) == "" {
		return failure(KindValidation, "validate download directory", safeDetail("download directory must not be empty"))
	}
	stopBeforePartial := func(ctx context.Context, op string, err error) error {
		if onPaused != nil && errors.Is(context.Cause(ctx), ErrPauseRequested) {
			saved := model.ResumeCheckpoint{}
			if checkpoint != nil {
				saved = *checkpoint
			}
			if pauseErr := onPaused(saved); pauseErr != nil {
				return pauseErr
			}
		}
		return interrupted(ctx, op, err)
	}
	if ctx.Err() != nil {
		return stopBeforePartial(ctx, "start download", nil)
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

	var resumeFile *os.File
	var resumeName string
	var originalPartial os.FileInfo
	if checkpoint != nil {
		resumeName = checkpointPartialName(destination, checkpoint.PartialPath)
		if resumeName != "" {
			originalPartial, _ = parent.Lstat(resumeName)
			if checkpoint.IfRange != "" && (!checkpoint.TotalKnown || checkpoint.WrittenBytes < checkpoint.TotalBytes) {
				localCheckpoint := *checkpoint
				localCheckpoint.PartialPath = resumeName
				resumeFile, _ = openResumePartial(parent, localCheckpoint)
			}
		}
	}
	closeResumeFile := func() error {
		if resumeFile == nil {
			return nil
		}
		err := resumeFile.Close()
		resumeFile = nil
		return err
	}
	defer closeResumeFile()
	discardPrevious := func() {
		if originalPartial == nil || !originalPartial.Mode().IsRegular() {
			return
		}
		current, err := parent.Lstat(resumeName)
		closeErr := closeResumeFile()
		if err == nil && closeErr == nil && os.SameFile(originalPartial, current) {
			parent.Remove(resumeName)
		}
	}

	effectiveURL := request.URL.String()
	rangeURL := effectiveURL
	if checkpoint != nil && checkpoint.ResponseURL != "" {
		rangeURL = checkpoint.ResponseURL
	}
	rangeEnabled := false
	setRequestEncodingAndRange := func(req *http.Request) {
		if requestIdentity {
			req.Header.Set("Accept-Encoding", "identity")
		}
		if resumeFile != nil {
			req.Header.Del("Range")
			req.Header.Del("If-Range")
			rangeEnabled = req.URL.String() == rangeURL && setResumeHeaders(req, *checkpoint)
		}
	}

	// Copy the client instead of changing a caller's shared redirect policy.
	localClient := *client
	localClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		target := req.URL.String()
		if err := ValidateURL(target); err != nil {
			return failure(KindValidation, "invalid redirect", safeDetail(err.Error()))
		}
		if client.CheckRedirect != nil {
			err := client.CheckRedirect(req, via)
			if err == http.ErrUseLastResponse {
				return err
			}
			if err != nil {
				return failure(KindRedirect, "follow redirect", err)
			}
			// CheckRedirect can rewrite the destination before the request is sent.
			if req.URL == nil {
				return failure(KindValidation, "invalid redirect", safeDetail("missing redirect URL"))
			}
			if rewritten := req.URL.String(); rewritten != target {
				if err := ValidateURL(rewritten); err != nil {
					return failure(KindValidation, "invalid redirect", safeDetail(err.Error()))
				}
				target = rewritten
			}
		}
		if len(via) >= 10 {
			return failure(KindRedirect, "follow redirect", safeDetail("redirect limit reached after 10 requests"))
		}
		effectiveURL = target
		if resumeFile != nil {
			setRequestEncodingAndRange(req)
		}
		return nil
	}

	get := func(req *http.Request) (*http.Response, error) {
		response, err := localClient.Do(req)
		if err == nil {
			return response, nil
		}
		if downloadCtx.Err() != nil {
			return nil, err
		}
		var classified *Error
		if errors.As(err, &classified) {
			return nil, failure(classified.Kind, "request download", err)
		}
		return nil, networkFailure("request download", err)
	}
	setRequestEncodingAndRange(request)
	parallelResume := checkpoint != nil && checkpoint.RangeCount != 0
	if parallelWorkers > 1 && (checkpoint == nil || checkpoint.WrittenBytes == 0 || parallelResume) {
		var probeHeader http.Header
		total, validator, eligible, err := probeParallelRange(request, func(req *http.Request) (*http.Response, error) {
			response, err := get(req)
			if err == nil {
				probeHeader = response.Header
			}
			return response, err
		}, idleTimeout)
		if downloadCtx.Err() != nil {
			return stopBeforePartial(downloadCtx, "probe parallel download", err)
		}
		if err != nil {
			return err
		}
		if eligible {
			if options != nil && options.resolveName != nil {
				name, _ := responseFilename(probeHeader, effectiveURL, nil)
				destination, err = options.resolveName(name)
				if err != nil {
					return stopBeforePartial(downloadCtx, "save filename", failure(KindFilesystem, "save filename", err))
				}
				options.resolveName = nil
			}
			// The probe resolved redirects. Workers must all use that same resource.
			workerRequest, err := http.NewRequestWithContext(downloadCtx, http.MethodGet, effectiveURL, nil)
			if err != nil {
				return failure(KindValidation, "create parallel request", err)
			}
			workerClient := *client
			workerClient.CheckRedirect = func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}
			transfer := parallelTransfer{
				request: workerRequest, client: &workerClient, parent: parent, options: options,
				idleTimeout: idleTimeout, onProgress: onProgress,
				checkpoint: model.ResumeCheckpoint{
					TotalBytes: total, TotalKnown: true, IfRange: validator, ResponseURL: effectiveURL,
					RangeCount: uint8(min(total, int64(parallelWorkers))),
				},
			}
			err = transfer.run(destination, parallelWorkers, checkpoint, onPaused, expectedSHA256)
			if !errors.Is(err, errRangeFallback) {
				return err
			}
		}
		// Start a fresh GET from the original URL after an unsupported probe or range.
		effectiveURL = request.URL.String()
	}
	if parallelResume {
		// An old range plan cannot be used as a single-stream offset.
		if err := options.resetParallelCheckpoint(checkpoint.PartialPath); err != nil {
			return err
		}
		discardPrevious()
		checkpoint = nil
	}
	response, err := get(request)
	if err != nil {
		if downloadCtx.Err() != nil {
			return stopBeforePartial(downloadCtx, "request download", err)
		}
		return err
	}
	defer func() {
		if response != nil {
			response.Body.Close()
		}
	}()

	if rangeEnabled && (response.StatusCode == http.StatusPartialContent || response.StatusCode == http.StatusRequestedRangeNotSatisfiable) {
		expected, validationErr := validateResumeResponse(response, *checkpoint)
		if validationErr == nil {
			retry, err := finishResume(downloadCtx, cancel, parent, resumeFile, closeResumeFile, resumeName,
				destination, response, *checkpoint, expected, idleTimeout, onProgress, onPaused, effectiveURL, options, expectedSHA256)
			if !retry {
				return err
			}
		}
		// A 416 or unusable 206 cannot establish a complete file. Try once
		// without range headers, including on any redirects.
		response.Body.Close()
		response = nil
		if err := closeResumeFile(); err != nil {
			return failure(KindFilesystem, "close resume partial before restart", err)
		}
		freshRequest := request.Clone(downloadCtx)
		freshRequest.Header.Del("Range")
		freshRequest.Header.Del("If-Range")
		effectiveURL = freshRequest.URL.String()
		response, err = get(freshRequest)
		if err != nil {
			if downloadCtx.Err() != nil {
				return stopBeforePartial(downloadCtx, "request download", err)
			}
			return err
		}
	}
	if response.StatusCode != http.StatusOK {
		return failure(KindHTTP, "check response", &HTTPStatusError{
			StatusCode: response.StatusCode,
			RetryAfter: response.Header.Get("Retry-After"),
		})
	}

	var reader io.Reader = &idleReader{reader: response.Body, timeout: idleTimeout, cancel: cancel}
	if options != nil && options.resolveName != nil {
		var name string
		name, reader = responseFilename(response.Header, effectiveURL, reader)
		if downloadCtx.Err() != nil {
			return stopBeforePartial(downloadCtx, "read file type", nil)
		}
		destination, err = options.resolveName(name)
		if err != nil {
			return stopBeforePartial(downloadCtx, "save filename", failure(KindFilesystem, "save filename", err))
		}
	}

	tempName, tempFile, err := createPartial(parent)
	if err != nil {
		return err
	}
	keepPartial := false
	defer func() {
		if !keepPartial {
			parent.Remove(tempName)
		}
	}()
	if err := checkDiskSpace(tempFile, response.ContentLength); err != nil {
		return errors.Join(err, tempFile.Close())
	}

	partialPath := filepath.Join(filepath.Dir(destination), tempName)
	var afterWrite func(int64) error
	if options != nil {
		template := checkpointFromResponse(response)
		if template.IfRange != "" {
			template.PartialPath = partialPath
			template.ResponseURL = effectiveURL
			afterWrite = newCheckpointHook(parent, tempFile, template, *options)
		}
	}
	var report func(int64)
	if onProgress != nil {
		report = func(written int64) {
			onProgress(Progress{
				DownloadedBytes: written,
				TotalBytes:      response.ContentLength,
				TotalKnown:      response.ContentLength >= 0,
			})
		}
		report(0)
	}
	var writer io.Writer = tempFile
	if report != nil || afterWrite != nil {
		writer = &progressWriter{writer: tempFile, onProgress: report, afterWrite: afterWrite}
	}
	written, copyErr := copyBody(writer, reader)
	var transferErr *Error
	writeFailed := errors.As(copyErr, &transferErr) && transferErr.Kind == KindFilesystem
	if onPaused != nil && errors.Is(context.Cause(downloadCtx), ErrPauseRequested) && !writeFailed {
		if err := syncAndClosePausedPartial(parent, tempFile, tempFile.Close); err != nil {
			return errors.Join(err, copyErr)
		}
		checkpoint := checkpointFromResponse(response)
		checkpoint.ResponseURL = effectiveURL
		checkpoint.PartialPath = partialPath
		checkpoint.WrittenBytes = written
		if err := onPaused(checkpoint); err != nil {
			return err
		}
		keepPartial = true
		if options == nil || options.stagePublication == nil {
			discardPrevious()
		}
		return interrupted(downloadCtx, "download paused", copyErr)
	}
	if downloadCtx.Err() != nil {
		copyErr = interrupted(downloadCtx, "download stopped", copyErr)
	}
	if copyErr == nil && response.ContentLength >= 0 && written != response.ContentLength {
		copyErr = failure(KindProtocol, "verify download size", &SizeMismatchError{Expected: response.ContentLength, Received: written})
	}
	if copyErr != nil {
		if closeErr := tempFile.Close(); closeErr != nil {
			return failure(KindFilesystem, "close partial file", errors.Join(copyErr, closeErr))
		}
		// Keep only a partial whose synced offset was recorded by the manager.
		keepPartial = options != nil && options.hasCheckpoint != nil && IsRetryable(copyErr) && options.hasCheckpoint(partialPath)
		return copyErr
	}

	keepPartial, err = publishPartial(downloadCtx, parent, tempFile, tempFile.Close, tempName, destination, written, options, expectedSHA256)
	if err != nil {
		return err
	}
	discardPrevious()
	return nil
}

func createPartial(parent *os.Root) (string, *os.File, error) {
	name := partialFilenamePrefix + rand.Text() + partialFilenameSuffix
	file, err := parent.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return "", nil, failure(KindFilesystem, "create partial file", err)
	}
	return name, file, nil
}

func syncAndClosePausedPartial(parent *os.Root, file *os.File, closeFile func() error) error {
	syncErr := fsstate.SyncFile(file)
	if syncErr == nil {
		syncErr = fsstate.SyncRoot(parent)
	}
	closeErr := closeFile()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return failure(KindFilesystem, "sync and close paused partial", err)
	}
	return nil
}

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
	return downloadWithProgress(ctx, client, sourceURL, downloadDir, destination, idleTimeout, onProgress, false, nil, nil, nil, nil, 1)
}

// ValidateURL checks the syntax of an HTTP or HTTPS download URL.
func ValidateURL(source string) error {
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

func checkpointFromResponse(response *http.Response) model.ResumeCheckpoint {
	checkpoint := model.ResumeCheckpoint{}
	if response.ContentLength >= 0 {
		checkpoint.TotalBytes = response.ContentLength
		checkpoint.TotalKnown = true
	}
	if !hasIdentityEncoding(response) {
		return checkpoint
	}

	checkpoint.IfRange = resumeValidator(response.Header)
	return checkpoint
}

func hasIdentityEncoding(response *http.Response) bool {
	if response.Uncompressed {
		return false
	}
	encodings := response.Header.Values("Content-Encoding")
	return len(encodings) == 0 || (len(encodings) == 1 && strings.EqualFold(encodings[0], "identity"))
}
