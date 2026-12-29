package download

import (
	"fmt"
	"os"
	"syscall"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
)

// The estimate can change during a transfer. Writes, syncs and close must
// still report failures, including for responses with an unknown length.
func checkDiskSpace(file *os.File, required int64) error {
	if required <= 0 {
		return nil
	}
	available, known := fsstate.AvailableBytes(file)
	if !known || uint64(required) <= available {
		return nil
	}
	return failure(KindFilesystem, "check available disk space",
		fmt.Errorf("need %d bytes, have %d: %w", required, available, syscall.ENOSPC))
}
