package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

var errRangeFallback = errors.New("server rejected the parallel range plan")

// DownloadParallel uses up to workers concurrent requests for a fresh download.
// A single worker skips the probe. If ranges are unavailable, the download
// restarts as a single stream and progress can return to zero.
func DownloadParallel(ctx context.Context, client *http.Client, sourceURL, downloadDir, destination string,
	idleTimeout time.Duration, workers int, onProgress func(Progress),
) error {
	return downloadWithProgress(ctx, client, sourceURL, downloadDir, destination, idleTimeout, onProgress, false, nil, nil, nil, nil, workers)
}

type byteRange struct {
	start int64
	end   int64 // inclusive
}

// splitRanges assigns any leftover bytes to the first ranges, one byte each.
func splitRanges(total int64, workers int) []byteRange {
	if total <= 0 || workers <= 0 {
		return nil
	}

	count := min(total, int64(workers))
	size, remainder := total/count, total%count
	ranges := make([]byteRange, count)
	var start int64
	for i := range count {
		length := size
		if i < remainder {
			length++
		}
		ranges[i] = byteRange{start: start, end: start + length - 1}
		start += length
	}
	return ranges
}

// parallelProbeHeaders checks the headers for a bytes=0-0 probe.
// The caller must still verify that the body contains exactly one byte.
func parallelProbeHeaders(response *http.Response) (total int64, validator string, ok bool) {
	if response.StatusCode != http.StatusPartialContent || !hasIdentityEncoding(response) {
		return 0, "", false
	}
	if response.ContentLength >= 0 && response.ContentLength != 1 {
		return 0, "", false
	}

	ranges := response.Header.Values("Content-Range")
	if len(ranges) != 1 {
		return 0, "", false
	}
	start, end, total, err := parseContentRange(ranges[0])
	if err != nil || start != 0 || end != 0 || total <= 1 {
		return 0, "", false
	}

	validator = resumeValidator(response.Header)
	if validator == "" {
		return 0, "", false
	}
	return total, validator, true
}

func validateParallelProbeBody(body io.Reader) error {
	buf := make([]byte, 2)
	n, err := io.ReadFull(body, buf)
	if n == 1 && err == io.ErrUnexpectedEOF {
		return nil
	}
	if err != nil {
		return err
	}
	return failure(KindProtocol, "verify parallel probe body", safeDetail("response exceeds one byte"))
}

// probeParallelRange checks whether a fresh GET can be split into byte ranges.
// A rejected response leaves the original request available for a single stream.
func probeParallelRange(request *http.Request, get func(*http.Request) (*http.Response, error),
	idleTimeout time.Duration,
) (total int64, validator string, ok bool, err error) {
	ctx, cancel := context.WithCancelCause(request.Context())
	defer cancel(nil)

	probe := request.Clone(ctx)
	probe.Header.Set("Range", "bytes=0-0")
	probe.Header.Set("Accept-Encoding", "identity")
	response, err := get(probe)
	if err != nil {
		return 0, "", false, err
	}
	defer response.Body.Close()

	if response.StatusCode >= 400 && response.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		return 0, "", false, failure(KindHTTP, "probe parallel range", &HTTPStatusError{
			StatusCode: response.StatusCode, RetryAfter: response.Header.Get("Retry-After"),
		})
	}
	total, validator, ok = parallelProbeHeaders(response)
	if !ok {
		return 0, "", false, nil
	}

	reader := &idleReader{reader: response.Body, timeout: idleTimeout, cancel: cancel}
	err = validateParallelProbeBody(reader)
	if context.Cause(ctx) != nil {
		return 0, "", false, interrupted(ctx, "read parallel probe body", err)
	}
	if err != nil {
		return 0, "", false, err
	}
	return total, validator, true, nil
}

func validateParallelRangeResponse(response *http.Response, requested byteRange, total int64, validator string) error {
	if response.StatusCode != http.StatusPartialContent {
		return &HTTPStatusError{StatusCode: response.StatusCode, RetryAfter: response.Header.Get("Retry-After")}
	}
	if !hasIdentityEncoding(response) {
		return errors.New("parallel range response must use identity encoding")
	}

	ranges := response.Header.Values("Content-Range")
	if len(ranges) != 1 {
		return errors.New("parallel range response must have exactly one Content-Range value")
	}
	start, end, remoteTotal, err := parseContentRange(ranges[0])
	if err != nil {
		return err
	}
	if start != requested.start || end != requested.end {
		return fmt.Errorf("received range %d-%d, want %d-%d", start, end, requested.start, requested.end)
	}
	if remoteTotal != total {
		return fmt.Errorf("parallel range total is %d, want %d", remoteTotal, total)
	}
	if validator == "" || resumeValidator(response.Header) != validator {
		return errors.New("parallel range response must match the probe validator")
	}

	length := end - start + 1
	if response.ContentLength >= 0 && response.ContentLength != length {
		return fmt.Errorf("parallel range response Content-Length is %d, want %d", response.ContentLength, length)
	}
	return nil
}

func writeParallelBody(file *os.File, body io.Reader, requested byteRange, onProgress func(int64)) error {
	expected := requested.end - requested.start + 1
	var writer io.Writer = io.NewOffsetWriter(file, requested.start)
	if onProgress != nil {
		writer = &progressWriter{writer: writer, onProgress: onProgress}
	}

	written, err := copyBody(writer, io.LimitReader(body, expected))
	if err != nil {
		return err
	}
	if written != expected {
		return failure(KindProtocol, "verify parallel range body size", &SizeMismatchError{Expected: expected, Received: written})
	}

	// Check the original body because the limited reader stops at the range boundary.
	extra, err := io.CopyBuffer(
		fileWriter{io.Discard},
		responseReader{io.LimitReader(body, 1)},
		make([]byte, 1),
	)
	if extra > 0 {
		return errors.Join(failure(KindProtocol, "verify parallel range body size",
			safeDetail("response exceeds the declared range")), err)
	}
	return err
}

func downloadParallelRange(request *http.Request, get func(*http.Request) (*http.Response, error),
	file *os.File, requested byteRange, total int64, validator string, idleTimeout time.Duration, onProgress func(int64),
) error {
	ctx, cancel := context.WithCancelCause(request.Context())
	defer cancel(nil)

	requestClone := request.Clone(ctx)
	requestClone.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", requested.start, requested.end))
	requestClone.Header.Set("If-Range", validator)
	requestClone.Header.Set("Accept-Encoding", "identity")

	response, err := get(requestClone)
	if err != nil {
		if ctx.Err() != nil {
			return interrupted(ctx, "request parallel range", err)
		}
		return networkFailure("request parallel range", err)
	}
	defer response.Body.Close()
	if err := validateParallelRangeResponse(response, requested, total, validator); err != nil {
		// A redirect, an ignored range, or a changed representation invalidates
		// the whole plan. Other HTTP errors retain their normal retry policy.
		if response.StatusCode >= 400 && response.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			return failure(KindHTTP, "request parallel range", err)
		}
		return failure(KindProtocol, "validate parallel range", errors.Join(errRangeFallback, err))
	}

	reader := &idleReader{reader: response.Body, timeout: idleTimeout, cancel: cancel}
	err = writeParallelBody(file, reader, requested, onProgress)
	if context.Cause(ctx) != nil {
		return interrupted(ctx, "read parallel range body", err)
	}
	return err
}

type parallelTransfer struct {
	request     *http.Request
	client      *http.Client
	file        *os.File
	idleTimeout time.Duration
	onProgress  func(Progress)
	parent      *os.Root
	options     *checkpointOptions

	mu         sync.Mutex
	progress   Progress
	checkpoint model.ResumeCheckpoint
	lastSave   time.Time
}

func (t *parallelTransfer) downloadRange(index int, interval byteRange) error {
	var report func(int64)
	if t.onProgress != nil {
		var previous int64
		report = func(written int64) {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.progress.DownloadedBytes += written - previous
			previous = written
			t.onProgress(t.progress)
		}
	}
	err := downloadParallelRange(t.request, t.client.Do, t.file, interval,
		t.checkpoint.TotalBytes, t.checkpoint.IfRange, t.idleTimeout, report)
	if err != nil {
		return err
	}

	// Only a verified response can contribute to the resume checkpoint.
	t.mu.Lock()
	defer t.mu.Unlock()
	t.checkpoint.CompletedMask |= uint16(1) << index
	t.checkpoint.WrittenBytes += interval.end - interval.start + 1
	if t.options != nil && t.checkpoint.WrittenBytes < t.checkpoint.TotalBytes &&
		time.Since(t.lastSave) >= t.options.interval {
		if err := saveSyncedCheckpoint(t.parent, t.file, t.checkpoint, t.options); err != nil {
			return failure(KindFilesystem, "checkpoint parallel download", err)
		}
		t.lastSave = time.Now()
	}
	return nil
}

// runWorkers keeps the original interval boundaries even when the configured
// concurrency changes between attempts.
func (t *parallelTransfer) runWorkers(workers int) error {
	parentCtx := t.request.Context()
	ctx, cancel := context.WithCancelCause(parentCtx)
	defer cancel(nil)
	t.request = t.request.WithContext(ctx)
	ranges := splitRanges(t.checkpoint.TotalBytes, int(t.checkpoint.RangeCount))
	completed := t.checkpoint.CompletedMask
	t.progress = Progress{DownloadedBytes: t.checkpoint.WrittenBytes, TotalBytes: t.checkpoint.TotalBytes, TotalKnown: true}
	if t.onProgress != nil {
		t.onProgress(t.progress)
	}
	t.lastSave = time.Now()
	var group sync.WaitGroup
	for worker := range min(workers, len(ranges)) {
		group.Go(func() {
			for i := worker; i < len(ranges) && ctx.Err() == nil; i += workers {
				if completed&(1<<i) != 0 {
					continue
				}
				if err := t.downloadRange(i, ranges[i]); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	group.Wait()
	if parentCtx.Err() != nil {
		return interrupted(parentCtx, "stop parallel download", nil)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	fullMask := uint16(1<<len(ranges) - 1)
	if t.checkpoint.CompletedMask != fullMask || t.checkpoint.WrittenBytes != t.checkpoint.TotalBytes {
		return failure(KindProtocol, "verify parallel coverage", safeDetail("incomplete range plan"))
	}
	return nil
}

func (t *parallelTransfer) openPartial(destination string, previous *model.ResumeCheckpoint) (string, error) {
	if previous == nil || previous.RangeCount == 0 {
		name, file, err := createPartial(t.parent)
		if err != nil {
			return "", err
		}
		t.file = file
		t.checkpoint.PartialPath = filepath.Join(filepath.Dir(destination), name)
		return name, nil
	}

	name := checkpointPartialName(destination, previous.PartialPath)
	required, valid := requiredPartialSize(*previous)
	if !valid || name == "" || previous.TotalBytes != t.checkpoint.TotalBytes ||
		previous.IfRange != t.checkpoint.IfRange || previous.ResponseURL != t.checkpoint.ResponseURL {
		return "", errRangeFallback
	}
	file, err := openSavedPartial(t.parent, name, required)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", errRangeFallback
		}
		return "", failure(KindFilesystem, "open parallel partial", err)
	}
	if err := prepareResumePartial(t.parent, file, name, destination, required); err != nil {
		return "", errors.Join(err, file.Close())
	}
	t.file = file
	t.checkpoint = *previous
	return name, nil
}

// A saved range plan must be cleared before discarding the file it references.
func (options *checkpointOptions) resetParallelCheckpoint(path string) error {
	if options == nil || options.hasCheckpoint == nil || !options.hasCheckpoint(path) {
		return nil
	}
	if options.reset == nil {
		return failure(KindFilesystem, "reset parallel checkpoint", safeDetail("missing reset callback"))
	}
	if err := options.reset(model.ResumeCheckpoint{}); err != nil {
		return failure(KindFilesystem, "reset parallel checkpoint", err)
	}
	return nil
}

func (t *parallelTransfer) run(destination string, workers int, previous *model.ResumeCheckpoint,
	onPaused func(model.ResumeCheckpoint) error, expectedSHA256 *model.SHA256Digest,
) error {
	name, err := t.openPartial(destination, previous)
	if err != nil {
		return err
	}
	keepPartial := false
	defer func() {
		if !keepPartial {
			t.parent.Remove(name)
		}
	}()
	if t.options != nil && t.options.hasCheckpoint != nil {
		keepPartial = t.options.hasCheckpoint(t.checkpoint.PartialPath)
	}
	if err := checkDiskSpace(t.file, t.checkpoint.TotalBytes-t.checkpoint.WrittenBytes); err != nil {
		return errors.Join(err, t.file.Close())
	}

	parentCtx := t.request.Context()
	err = t.runWorkers(workers)
	if err != nil {
		if t.options != nil && t.options.hasCheckpoint != nil {
			keepPartial = t.options.hasCheckpoint(t.checkpoint.PartialPath)
		}
		if onPaused != nil && errors.Is(err, ErrPauseRequested) {
			if syncErr := syncAndClosePausedPartial(t.parent, t.file, t.file.Close); syncErr != nil {
				return syncErr
			}
			saved := t.checkpoint
			if saved.WrittenBytes == 0 {
				saved = model.ResumeCheckpoint{}
			}
			if pauseErr := onPaused(saved); pauseErr != nil {
				return pauseErr
			}
			keepPartial = saved.WrittenBytes > 0
			return err
		}
		if closeErr := t.file.Close(); closeErr != nil {
			return failure(KindFilesystem, "close parallel partial", closeErr)
		}
		if keepPartial && errors.Is(err, errRangeFallback) {
			if resetErr := t.options.resetParallelCheckpoint(t.checkpoint.PartialPath); resetErr != nil {
				return resetErr
			}
			keepPartial = false
		}
		return err
	}
	staged, err := publishPartial(parentCtx, t.parent, t.file, t.file.Close, name, destination,
		t.checkpoint.TotalBytes, t.options, expectedSHA256)
	keepPartial = keepPartial || staged
	return err
}
