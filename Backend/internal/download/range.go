package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

// CheckSavedPartial reports whether a regular partial contains the saved offset.
func CheckSavedPartial(root *os.Root, destination string, checkpoint *model.ResumeCheckpoint) (bool, error) {
	if checkpoint == nil || checkpoint.WrittenBytes <= 0 {
		return false, nil
	}
	if err := ValidateDestination(destination); err != nil {
		return false, fmt.Errorf("validate saved destination: %w", err)
	}
	name := checkpointPartialName(destination, checkpoint.PartialPath)
	if name == "" {
		return false, nil
	}

	path := filepath.Join(filepath.Dir(destination), name)
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("inspect saved partial %q: %w", path, err)
	}

	return info.Mode().IsRegular() && info.Size() >= checkpoint.WrittenBytes, nil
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

func resumeValidatorMatches(header http.Header, validator string) bool {
	field := "ETag"
	if _, err := http.ParseTime(validator); err == nil {
		field = "Last-Modified"
	}
	values := header.Values(field)
	return len(values) == 0 || (len(values) == 1 && values[0] == validator)
}

func resumeValidator(header http.Header) string {
	etags := header.Values("ETag")
	if len(etags) != 0 {
		if len(etags) == 1 && isStrongETag(etags[0]) {
			return etags[0]
		}
		return ""
	}
	modified, dates := header.Values("Last-Modified"), header.Values("Date")
	if len(modified) != 1 || len(dates) != 1 {
		return ""
	}
	modifiedAt, modifiedErr := http.ParseTime(modified[0])
	responseAt, dateErr := http.ParseTime(dates[0])
	// Require a conservative margin between the two server timestamps.
	if modifiedErr == nil && dateErr == nil && responseAt.Sub(modifiedAt) >= time.Minute {
		return modified[0]
	}
	return ""
}

func isStrongETag(tag string) bool {
	if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return false
	}
	for i := 1; i < len(tag)-1; i++ {
		b := tag[i]
		if b != '!' && (b < '#' || b > '~') && b < 0x80 {
			return false
		}
	}
	return true
}

// parseContentRange parses a single byte interval with a known total size.
func parseContentRange(value string) (start, end, total int64, err error) {
	value, found := strings.CutPrefix(value, "bytes ")
	if !found {
		return 0, 0, 0, errors.New("content range must start with bytes")
	}
	bounds, totalText, found := strings.Cut(value, "/")
	if !found {
		return 0, 0, 0, errors.New("content range is missing '/'")
	}
	startText, endText, found := strings.Cut(bounds, "-")
	if !found {
		return 0, 0, 0, errors.New("content range is missing '-'")
	}

	start, err = parseRangeNumber(startText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range start: %w", err)
	}
	end, err = parseRangeNumber(endText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range end: %w", err)
	}
	total, err = parseRangeNumber(totalText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range total: %w", err)
	}
	if start > end || end >= total {
		return 0, 0, 0, errors.New("content range must satisfy start <= end < total")
	}
	return start, end, total, nil
}

func parseRangeNumber(value string) (int64, error) {
	if value == "" {
		return 0, errors.New("expected a decimal integer")
	}
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return 0, errors.New("expected a decimal integer")
		}
	}
	return strconv.ParseInt(value, 10, 64)
}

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

const (
	partialFilenamePrefix = ".download-"
	partialFilenameSuffix = ".part"
)

// IsPartialFilename reports whether a base name matches the engine's partial files.
func IsPartialFilename(name string) bool {
	return strings.HasPrefix(name, partialFilenamePrefix) && strings.HasSuffix(name, partialFilenameSuffix)
}

func checkpointPartialName(destination, partialPath string) string {
	if !filepath.IsLocal(partialPath) {
		return ""
	}
	partialPath = filepath.Clean(partialPath)
	destination = filepath.Clean(destination)
	name := filepath.Base(partialPath)
	if filepath.Dir(partialPath) != filepath.Dir(destination) || partialPath == destination || !IsPartialFilename(name) {
		return ""
	}
	return name
}

// DiscardPartial removes a job's retained temporary file.
func DiscardPartial(downloadDir, destination string, checkpoint *model.ResumeCheckpoint) error {
	if checkpoint == nil || checkpoint.PartialPath == "" {
		return nil
	}
	name := checkpointPartialName(destination, checkpoint.PartialPath)
	if name == "" || ValidateDestination(destination) != nil {
		return errors.New("invalid checkpoint path")
	}
	root, err := os.OpenRoot(downloadDir)
	if err != nil {
		return err
	}
	defer root.Close()
	path := filepath.Join(filepath.Dir(destination), name)
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("resume partial must be a regular file")
	}
	err = root.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// openResumePartial returns a verified partial file. The caller owns the handle.
func openResumePartial(root *os.Root, checkpoint model.ResumeCheckpoint) (*os.File, error) {
	path := checkpoint.PartialPath
	if !filepath.IsLocal(path) {
		return nil, errors.New("resume partial path must be relative to the download directory")
	}
	if checkpoint.WrittenBytes <= 0 {
		return nil, errors.New("resume checkpoint must have a positive byte offset")
	}

	fileInfo, err := root.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect resume partial: %w", err)
	}
	if !fileInfo.Mode().IsRegular() {
		return nil, errors.New("resume partial must be a regular file")
	}

	file, err := root.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("open resume partial: %w", err)
	}
	openedInfo, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("inspect open resume partial: %w", err)
	}
	if !os.SameFile(fileInfo, openedInfo) {
		file.Close()
		return nil, errors.New("resume partial changed while opening it")
	}
	if size := openedInfo.Size(); size < checkpoint.WrittenBytes {
		file.Close()
		return nil, fmt.Errorf("resume partial has %d bytes, checkpoint requires at least %d", size, checkpoint.WrittenBytes)
	}
	return file, nil
}

// prepareResumePartial checks the opened file after the range response has
// been validated and discards bytes beyond the saved offset.
func prepareResumePartial(parent *os.Root, file *os.File, name, destination string, offset int64) error {
	opened, statErr := file.Stat()
	current, pathErr := parent.Lstat(name)
	if statErr != nil || pathErr != nil {
		return failure(KindFilesystem, "inspect resume partial before appending", errors.Join(statErr, pathErr))
	}
	if !os.SameFile(opened, current) {
		return failure(KindFilesystem, "prepare resume partial", safeDetail("resume partial changed"))
	}

	// A crash after publication can leave both paths linked to the same file.
	if _, err := parent.Lstat(filepath.Base(destination)); err == nil {
		return failure(KindFilesystem, "check resume destination", fmt.Errorf("%q: %w", destination, os.ErrExist))
	} else if !errors.Is(err, os.ErrNotExist) {
		return failure(KindFilesystem, "check resume destination", err)
	}

	if opened.Size() > offset {
		if err := file.Truncate(offset); err != nil {
			return failure(KindFilesystem, "trim resume partial to checkpoint", err)
		}
	}
	return nil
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
