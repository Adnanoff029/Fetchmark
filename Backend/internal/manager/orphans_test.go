package manager

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Adnanoff029/Downloader/internal/store"
)

func TestFindUnreferencedPartialsPreservesFiles(t *testing.T) {
	dir := t.TempDir()
	nested := filepath.Join(dir, "nested")
	if err := os.Mkdir(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join("nested", ".download-orphan.part")
	checkpoint := filepath.Join("nested", ".download-checkpoint.part")
	publication := ".download-publication.part"
	destination := ".download-output.part"
	for _, path := range []string{orphan, checkpoint, publication, destination, "ordinary.txt"} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte("retained"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const alias = ".download-alias.part"
	if err := os.Link(filepath.Join(dir, destination), filepath.Join(dir, alias)); err != nil {
		t.Fatal(err)
	}
	snapshot := store.Snapshot{Jobs: []store.JobRecord{{
		Destination:        destination,
		Checkpoint:         &store.CheckpointRecord{PartialPath: checkpoint},
		PendingPublication: &store.PublicationRecord{PartialPath: publication},
	}}}
	got, err := unreferencedPartials(dir, snapshot)
	if err != nil || !slices.Equal(got, []string{alias, orphan}) {
		t.Fatalf("unreferenced partials = %v, error = %v, want [%s %s]", got, err, alias, orphan)
	}
	if data, err := os.ReadFile(filepath.Join(dir, orphan)); err != nil || string(data) != "retained" {
		t.Errorf("orphan contents = %q, error = %v, want retained", data, err)
	}
}
