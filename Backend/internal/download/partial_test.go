package download

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func TestCheckSavedPartial(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	const partial = ".download-test.part"
	for _, test := range []struct {
		name    string
		count   uint8
		mask    uint16
		written int64
		size    int64
		want    bool
	}{
		{name: "single stream", written: 3, size: 3, want: true},
		{name: "short single stream", written: 3, size: 2},
		{name: "mask without ranges", mask: 1, written: 3, size: 10},
		{name: "first range", count: 3, mask: 0b001, written: 4, size: 4, want: true},
		{name: "last range missing", count: 3, mask: 0b100, written: 3, size: 3},
		{name: "last range complete", count: 3, mask: 0b100, written: 3, size: 10, want: true},
		{name: "gap before last range", count: 3, mask: 0b101, written: 7, size: 10, want: true},
		{name: "gap and truncated last range", count: 3, mask: 0b101, written: 7, size: 9},
		{name: "empty mask", count: 3, written: 3, size: 10},
		{name: "out of bounds bit", count: 3, mask: 0b1100, written: 3, size: 10},
		{name: "wrong byte count", count: 3, mask: 0b100, written: 4, size: 10},
		{name: "one range", count: 1, mask: 1, written: 10, size: 10},
		{name: "more ranges than bytes", count: 11, mask: 1, written: 1, size: 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := root.WriteFile(partial, make([]byte, test.size), 0o600); err != nil {
				t.Fatal(err)
			}
			checkpoint := model.ResumeCheckpoint{
				PartialPath:   partial,
				TotalKnown:    true,
				TotalBytes:    10,
				WrittenBytes:  test.written,
				RangeCount:    test.count,
				CompletedMask: test.mask,
			}
			got, err := CheckSavedPartial(root, "file", &checkpoint)
			if err != nil || got != test.want {
				t.Errorf("CheckSavedPartial = %v, %v, want %v, nil", got, err, test.want)
			}
		})
	}
}

func TestRequiredPartialSizeRejectsInvalidPlans(t *testing.T) {
	for _, checkpoint := range []model.ResumeCheckpoint{
		{RangeCount: 3, TotalBytes: 10, CompletedMask: 1, WrittenBytes: 4},
		{RangeCount: model.MaxParallelRanges + 1, TotalKnown: true, TotalBytes: 100, CompletedMask: 1, WrittenBytes: 6},
	} {
		if _, valid := requiredPartialSize(checkpoint); valid {
			t.Errorf("accepted invalid checkpoint: %+v", checkpoint)
		}
	}
}

func TestOpenResumePartial(t *testing.T) {
	dir := t.TempDir()
	partial := filepath.Join("nested", ".download-test.part")
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, partial), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	t.Run("parallel checkpoint cannot use a single offset", func(t *testing.T) {
		file, err := openResumePartial(root, model.ResumeCheckpoint{
			PartialPath: partial, WrittenBytes: 2, TotalKnown: true, TotalBytes: 4, RangeCount: 2, CompletedMask: 0b10,
		})
		if file != nil {
			file.Close()
		}
		if err == nil || file != nil {
			t.Fatal("accepted a parallel checkpoint as a contiguous prefix")
		}
	})

	for _, test := range []struct {
		name     string
		path     string
		offset   int64
		wantFile bool
	}{
		{name: "matching partial", path: partial, offset: 4, wantFile: true},
		{name: "partial is too short", path: partial, offset: 5},
		{name: "partial has bytes beyond the checkpoint", path: partial, offset: 3, wantFile: true},
		{name: "missing partial", path: "missing.part", offset: 4},
		{name: "directory", path: "nested", offset: 4},
		{name: "empty path", offset: 4},
		{name: "outside root", path: filepath.Join("..", "outside.part"), offset: 4},
		{name: "zero offset", path: partial},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := openResumePartial(root, model.ResumeCheckpoint{PartialPath: test.path, WrittenBytes: test.offset})
			if file != nil {
				defer file.Close()
			}
			if !test.wantFile {
				if err == nil || file != nil {
					t.Fatalf("expected an error and no file, got file %v, error %v", file, err)
				}
				return
			}
			if err != nil || file == nil {
				t.Fatalf("expected an open file, got file %v, error %v", file, err)
			}
			body, err := io.ReadAll(file)
			if err != nil || string(body) != "data" {
				t.Errorf("partial contents = %q, error = %v, want %q", body, err, "data")
			}
		})
	}

	t.Run("symlink", func(t *testing.T) {
		const link = "link.part"
		if err := os.Symlink(partial, filepath.Join(dir, link)); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		file, err := openResumePartial(root, model.ResumeCheckpoint{PartialPath: link, WrittenBytes: 4})
		if file != nil {
			defer file.Close()
		}
		if err == nil || file != nil {
			t.Fatalf("expected an error and no file, got file %v, error %v", file, err)
		}
	})
}
