package manager

import (
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// reportOrphans identifies unreferenced transfer and snapshot files without
// deleting them. A crash can leave an orphan as the only copy of some bytes.
func reportOrphans(metadataDir, downloadDir string, snapshot store.Snapshot) {
	partials, err := unreferencedPartials(downloadDir, snapshot)
	if err != nil {
		slog.Warn("could not finish scanning for unreferenced partials", "error", err)
	}
	for _, name := range partials {
		slog.Warn("preserved unreferenced partial candidate", "path", filepath.Join(downloadDir, name))
	}
	entries, err := os.ReadDir(metadataDir)
	if err != nil {
		slog.Warn("could not scan for abandoned snapshot files", "error", err)
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && store.IsTemporarySnapshotFilename(entry.Name()) {
			slog.Warn("preserved abandoned snapshot file", "path", filepath.Join(metadataDir, entry.Name()))
		}
	}
}

func unreferencedPartials(downloadDir string, snapshot store.Snapshot) ([]string, error) {
	root, err := os.OpenRoot(downloadDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	referenced := make(map[string]bool)
	var identities []os.FileInfo
	addReference := func(path string, protectAliases bool) {
		if !filepath.IsLocal(path) {
			return
		}
		path = filepath.Clean(path)
		referenced[path] = true
		if protectAliases {
			if info, err := root.Stat(path); err == nil && info.Mode().IsRegular() {
				identities = append(identities, info)
			}
		}
	}
	for _, job := range snapshot.Jobs {
		addReference(job.Destination, false)
		if job.Checkpoint != nil {
			addReference(job.Checkpoint.PartialPath, true)
		}
		if job.PendingPublication != nil {
			addReference(job.PendingPublication.PartialPath, true)
		}
	}

	var orphans []string
	err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			slog.Warn("could not scan download path", "path", path, "error", walkErr)
			return nil
		}
		name := filepath.FromSlash(path)
		if !entry.Type().IsRegular() || !download.IsPartialFilename(entry.Name()) || referenced[name] {
			return nil
		}
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		if !slices.ContainsFunc(identities, func(reference os.FileInfo) bool { return os.SameFile(info, reference) }) {
			orphans = append(orphans, name)
		}
		return nil
	})
	return orphans, err
}
