package download

import (
	"context"
	"errors"
	"fmt"
	"github.com/Adnanoff029/Downloader/internal/model"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func setResumeHeaders(request *http.Request, checkpoint model.ResumeCheckpoint) bool {
	if checkpoint.PartialPath == "" || checkpoint.WrittenBytes <= 0 || checkpoint.IfRange == "" {
		return false
	}
	if !isStrongETag(checkpoint.IfRange) {
		if _, err := http.ParseTime(checkpoint.IfRange); err != nil {
			return false
		}
	}
	offset := strconv.FormatInt(checkpoint.WrittenBytes, 10)
	request.Header.Set("Accept-Encoding", "identity")
	request.Header.Set("Range", "bytes="+offset+"-")
	request.Header.Set("If-Range", checkpoint.IfRange)
	return true
}

// validateResumeResponse checks that a response covers the entire remaining
// interval and returns the number of bytes the caller must read from its body.
func validateResumeResponse(response *http.Response, checkpoint model.ResumeCheckpoint) (int64, error) {
	if response.StatusCode != http.StatusPartialContent {
		return 0, &HTTPStatusError{StatusCode: response.StatusCode}
	}
	if !hasIdentityEncoding(response) {
		return 0, errors.New("resume response must use identity encoding")
	}
	if !resumeValidatorMatches(response.Header, checkpoint.IfRange) {
		return 0, errors.New("resume response returned a different validator")
	}
	ranges := response.Header.Values("Content-Range")
	if len(ranges) != 1 {
		return 0, errors.New("resume response must have exactly one Content-Range value")
	}
	start, end, total, err := parseContentRange(ranges[0])
	if err != nil {
		return 0, err
	}
	if start != checkpoint.WrittenBytes {
		return 0, fmt.Errorf("resume range starts at %d, want %d", start, checkpoint.WrittenBytes)
	}
	if checkpoint.TotalKnown && total != checkpoint.TotalBytes {
		return 0, fmt.Errorf("resume range total is %d, want %d", total, checkpoint.TotalBytes)
	}
	if end != total-1 {
		return 0, fmt.Errorf("resume range ends at %d, want %d", end, total-1)
	}
	length := end - start + 1
	if response.ContentLength >= 0 && response.ContentLength != length {
		return 0, fmt.Errorf("resume response Content-Length is %d, want %d", response.ContentLength, length)
	}
	return length, nil
}
func appendResumeBody(ctx context.Context, file *os.File, reader io.Reader, offset, expected int64,
	onWrite func(int64), afterWrite func(int64) error, rollback func() error,
) (int64, error) {
	info, err := file.Stat()
	if err != nil {
		return 0, failure(KindFilesystem, "inspect resume partial", err)
	}
	if info.Size() != offset {
		return 0, failure(KindProtocol, "verify resume partial size", &SizeMismatchError{Expected: offset, Received: info.Size()})
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return 0, failure(KindFilesystem, "seek resume partial", err)
	}

	var writer io.Writer = file
	if onWrite != nil || afterWrite != nil {
		writer = &progressWriter{writer: file, onProgress: onWrite, afterWrite: afterWrite}
	}
	written, err := copyBody(writer, io.LimitReader(reader, expected))
	if err == nil && written != expected {
		err = failure(KindProtocol, "verify resume body size", &SizeMismatchError{Expected: expected, Received: written})
	}
	if err == nil {
		var extra int64
		extra, err = io.CopyBuffer(fileWriter{io.Discard}, responseReader{io.LimitReader(reader, 1)}, make([]byte, 1))
		if extra > 0 {
			err = errors.Join(failure(KindProtocol, "verify resume body size", safeDetail("response exceeds the declared range")), err)
		}
	}

	if err == nil || (written < expected && errors.Is(context.Cause(ctx), ErrPauseRequested) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, ErrPauseRequested))) {
		return written, err
	}
	if rollbackErr := rollback(); rollbackErr != nil {
		return 0, failure(KindFilesystem, "restore resume partial", errors.Join(rollbackErr, err))
	}
	return 0, err
}

// finishResume returns retry only when a fresh GET can recover from a bad range.
func finishResume(ctx context.Context, cancel context.CancelCauseFunc, parent *os.Root, file *os.File, closeFile func() error,
	name, destination string, response *http.Response, checkpoint model.ResumeCheckpoint, expected int64,
	idleTimeout time.Duration, onProgress func(Progress), onPaused func(model.ResumeCheckpoint) error,
	responseURL string, options *checkpointOptions, expectedSHA256 *model.SHA256Digest,
) (retry bool, err error) {
	offset := checkpoint.WrittenBytes
	if err := prepareResumePartial(parent, file, name, destination, offset); err != nil {
		return false, err
	}
	if err := checkDiskSpace(file, expected); err != nil {
		return false, err
	}
	total := offset + expected
	report := func(written int64) {
		if onProgress != nil {
			onProgress(Progress{DownloadedBytes: offset + written, TotalBytes: total, TotalKnown: true})
		}
	}
	report(0)
	reader := &idleReader{reader: response.Body, timeout: idleTimeout, cancel: cancel}
	original := checkpoint
	checkpointAttempted := false
	var afterWrite func(int64) error

	if options != nil && options.reset != nil {
		resumeOptions := *options
		save := resumeOptions.save
		resumeOptions.save = func(next model.ResumeCheckpoint) error {
			checkpointAttempted = true
			return save(next)
		}
		template := original
		template.TotalBytes = total
		template.TotalKnown = true
		template.ResponseURL = responseURL

		hook := newCheckpointHook(parent, file, template, resumeOptions)
		afterWrite = func(appended int64) error {
			return hook(offset + appended)
		}
	}

	rollback := func() error {
		if checkpointAttempted {
			if err := options.reset(original); err != nil {
				return fmt.Errorf("reset resume checkpoint: %w", err)
			}
		}
		return file.Truncate(offset)
	}

	written, appendErr := appendResumeBody(ctx, file, reader, offset, expected, report, afterWrite, rollback)
	pauseRequested := errors.Is(context.Cause(ctx), ErrPauseRequested)
	if appendErr != nil {
		var transferErr *Error
		classified := errors.As(appendErr, &transferErr)
		if classified && transferErr.Kind == KindFilesystem {
			return false, appendErr
		}
		if pauseRequested && onPaused != nil {
			if err := syncAndClosePausedPartial(parent, file, closeFile); err != nil {
				return false, errors.Join(err, appendErr)
			}
			checkpoint.WrittenBytes += written
			checkpoint.TotalBytes, checkpoint.TotalKnown = total, true
			checkpoint.ResponseURL = responseURL
			if err := onPaused(checkpoint); err != nil {
				return false, err
			}
			return false, interrupted(ctx, "resumed download paused", appendErr)
		}
		report(0)
		if ctx.Err() != nil {
			return false, interrupted(ctx, "resume stopped", appendErr)
		}
		return classified && transferErr.Kind == KindProtocol, appendErr
	}
	if ctx.Err() != nil && !pauseRequested {
		err := rollback()
		report(0)
		return false, interrupted(ctx, "resume stopped", err)
	}

	keepPartial, err := publishPartial(ctx, parent, file, closeFile, name, destination, total, options, expectedSHA256)
	if err != nil {
		return false, err
	}
	if !keepPartial {
		parent.Remove(name)
	}
	report(expected)
	return false, nil
}
