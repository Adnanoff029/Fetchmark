package download

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Adnanoff029/Downloader/internal/model"
)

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

// requiredPartialSize validates the saved byte count and returns the minimum
// file size needed to contain every completed byte.
func requiredPartialSize(checkpoint model.ResumeCheckpoint) (int64, bool) {
	if checkpoint.WrittenBytes <= 0 {
		return 0, false
	}
	count := checkpoint.RangeCount
	mask := checkpoint.CompletedMask
	if count == 0 {
		return checkpoint.WrittenBytes, mask == 0
	}
	if !checkpoint.TotalKnown || count < 2 || count > model.MaxParallelRanges || int64(count) > checkpoint.TotalBytes {
		return 0, false
	}
	if mask == 0 || mask>>count != 0 {
		return 0, false
	}

	var completed, required int64
	for i, interval := range splitRanges(checkpoint.TotalBytes, int(count)) {
		if mask&(1<<i) == 0 {
			continue
		}
		completed += interval.end - interval.start + 1
		required = max(required, interval.end+1)
	}
	return required, completed == checkpoint.WrittenBytes
}

// CheckSavedPartial reports whether a regular partial covers the saved ranges.
func CheckSavedPartial(root *os.Root, destination string, checkpoint *model.ResumeCheckpoint) (bool, error) {
	if checkpoint == nil {
		return false, nil
	}
	required, valid := requiredPartialSize(*checkpoint)
	if !valid {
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

	return info.Mode().IsRegular() && info.Size() >= required, nil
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
	// Only a single-stream checkpoint guarantees a contiguous prefix.
	if checkpoint.RangeCount != 0 || checkpoint.CompletedMask != 0 {
		return nil, errors.New("parallel checkpoint cannot be resumed from a single offset")
	}
	return openSavedPartial(root, checkpoint.PartialPath, checkpoint.WrittenBytes)
}

func openSavedPartial(root *os.Root, path string, required int64) (*os.File, error) {
	if !filepath.IsLocal(path) {
		return nil, errors.New("resume partial path must be relative to the download directory")
	}
	if required <= 0 {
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
	if size := openedInfo.Size(); size < required {
		file.Close()
		return nil, fmt.Errorf("resume partial has %d bytes, checkpoint requires at least %d", size, required)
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
