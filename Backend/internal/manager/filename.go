package manager

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// Resolve and reserve the basename under the lifecycle lock, before writing
// any partial data. Subsequent attempts and recovery use the saved destination.
func (m *Manager) resolveName(state *model.DownloadState, name string) (string, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	job := state.Snapshot()
	if job.Status != model.StatusDownloading {
		return "", ErrInvalidState
	}
	if !job.AutoName {
		return job.Destination, nil
	}
	if err := download.ValidateDestination(name); err != nil || filepath.Base(name) != name {
		return "", errors.New("invalid suggested filename")
	}
	root, err := os.OpenRoot(m.downloadDir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	reserved := make(map[string]bool)
	for _, other := range m.registry {
		current := other.Snapshot()
		if !current.AutoName && current.Status != model.StatusCanceled && current.Status != model.StatusFailed {
			reserved[strings.ToLower(current.Destination)] = true
		}
	}
	ext := filepath.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	for n := 1; ; n++ {
		candidate := name
		if n > 1 {
			candidate = fmt.Sprintf("%s (%d)%s", stem, n, ext)
		}
		if reserved[strings.ToLower(candidate)] {
			continue
		}
		if _, err := root.Lstat(candidate); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		state.SetDestination(candidate, false)
		if err := m.saveLocked(); err != nil {
			if !store.WasReplaced(err) {
				state.SetDestination(job.Destination, true)
			}
			return "", err
		}
		m.publishStatus(job.ID, job.Status)
		return candidate, nil
	}
}
