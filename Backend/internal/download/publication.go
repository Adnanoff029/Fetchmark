package download

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
)

// publishPartial keeps the partial name once its publication has been staged,
// even if creating the final link fails.
func publishPartial(ctx context.Context, parent *os.Root, file *os.File, closeFile func() error, name, destination string, size int64,
	options *checkpointOptions, expectedSHA256 *model.SHA256Digest,
) (bool, error) {
	opened, statErr := file.Stat()
	current, pathErr := parent.Lstat(name)
	if statErr != nil || pathErr != nil {
		return false, failure(KindFilesystem, "inspect finished partial", errors.Join(statErr, pathErr, closeFile()))
	}
	if !os.SameFile(opened, current) || opened.Size() != size {
		return false, failure(KindFilesystem, "verify finished partial", errors.Join(safeDetail("finished partial changed"), closeFile()))
	}
	if err := verifySHA256(ctx, file, size, expectedSHA256); err != nil {
		return false, errors.Join(err, closeFile())
	}

	stage := options != nil && options.stagePublication != nil
	var syncErr error
	if stage {
		syncErr = fsstate.SyncFile(file)
		if syncErr == nil {
			syncErr = fsstate.SyncRoot(parent)
		}
	}
	if closeErr := closeFile(); syncErr != nil || closeErr != nil {
		return false, failure(KindFilesystem, "sync or close finished partial", errors.Join(syncErr, closeErr))
	}
	if stage {
		publication := model.PendingPublication{PartialPath: filepath.Join(filepath.Dir(destination), name), Size: size}
		if recorded, err := options.stagePublication(publication); err != nil {
			return recorded, failure(KindFilesystem, "stage publication", err)
		}
		current, err := parent.Lstat(name)
		if err != nil {
			return true, failure(KindFilesystem, "inspect staged partial", err)
		}
		if !os.SameFile(opened, current) || current.Size() != size {
			return true, failure(KindFilesystem, "verify staged partial", safeDetail("staged partial changed"))
		}
	}
	if err := parent.Link(name, filepath.Base(destination)); err != nil {
		return stage, failure(KindFilesystem, "publish download", err)
	}
	if stage {
		if err := fsstate.SyncRoot(parent); err != nil {
			return true, failure(KindFilesystem, "sync publication directory", err)
		}
	}
	return stage, nil
}

// RecoverPublication publishes a staged partial or verifies that it was
// already published. The caller can save completion before removing its name.
func RecoverPublication(root *os.Root, destination string, publication model.PendingPublication, expectedSHA256 *model.SHA256Digest) error {
	parent, name, err := openPublicationParent(root, destination, publication)
	if err != nil {
		return err
	}
	defer parent.Close()
	finalName := filepath.Base(destination)
	linked, err := inspectPublication(parent, name, finalName, publication.Size)
	if err != nil {
		return err
	}
	if expectedSHA256 != nil {
		file, err := parent.Open(name)
		if err != nil {
			return err
		}
		if err := errors.Join(verifySHA256(context.Background(), file, publication.Size, expectedSHA256), file.Close()); err != nil {
			return err
		}
	}
	if !linked {
		if err := parent.Link(name, finalName); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		linked, err = inspectPublication(parent, name, finalName, publication.Size)
		if err != nil {
			return err
		}
	}
	if !linked {
		return fmt.Errorf("published file %q: %w", destination, os.ErrNotExist)
	}
	return fsstate.SyncRoot(parent)
}

// DiscardPublishedPartial removes the partial name after the completed job has
// been saved. A final file sharing its inode must still exist.
func DiscardPublishedPartial(root *os.Root, destination string, publication model.PendingPublication) error {
	parent, name, err := openPublicationParent(root, destination, publication)
	if err != nil {
		return err
	}
	defer parent.Close()
	linked, err := inspectPublication(parent, name, filepath.Base(destination), publication.Size)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !linked {
		return fmt.Errorf("published file %q: %w", destination, os.ErrNotExist)
	}
	if err := parent.Remove(name); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return fsstate.SyncRoot(parent)
}

func openPublicationParent(root *os.Root, destination string, publication model.PendingPublication) (*os.Root, string, error) {
	if err := ValidateDestination(destination); err != nil {
		return nil, "", err
	}
	name := checkpointPartialName(destination, publication.PartialPath)
	if name == "" || publication.Size < 0 {
		return nil, "", errors.New("invalid staged publication")
	}
	parent, err := root.OpenRoot(filepath.Dir(destination))
	return parent, name, err
}

func inspectPublication(parent *os.Root, name, finalName string, size int64) (bool, error) {
	partial, err := parent.Lstat(name)
	if err != nil {
		return false, err
	}
	if !partial.Mode().IsRegular() {
		return false, errors.New("staged partial must be a regular file")
	}
	if partial.Size() != size {
		return false, &SizeMismatchError{Expected: size, Received: partial.Size()}
	}
	finalInfo, err := parent.Lstat(finalName)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !os.SameFile(partial, finalInfo) {
		return false, fmt.Errorf("destination %q refers to a different file: %w", finalName, os.ErrExist)
	}
	return true, nil
}
