package download

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestValidateDestinationAcceptsOrdinaryNames(t *testing.T) {
	for _, name := range []string{
		"file.txt", "report 2026.pdf", "version.1.tar.gz", ".hidden",
		"nested/file.txt", filepath.Join("nested", "file.txt"),
		"資料/résumé.txt", "data/😀.bin", "my-CON.txt", "console.txt",
		"COM0.txt", "COM10.txt", "LPT10.txt", "company.txt", "auxiliary.txt",
		"a..b", "%2e%2e.txt", "100%.txt", "report (final).pdf",
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateDestination(name); err != nil {
				t.Fatalf("rejected valid destination %q: %v", name, err)
			}
		})
	}
}

func TestValidateDestinationRejectsUnsafeComponents(t *testing.T) {
	for _, name := range []string{
		"", ".", "..", "../escape", "/absolute.txt", "C:/file.txt", "C:relative.txt",
		`C:\file.txt`, `\\server\share\file.txt`, "nested/../file.txt", "nested/./file.txt",
		"./file.txt", "nested//file.txt", "nested/", "file.", "file ", "   ",
		"nested./file.txt", "nested /file.txt", "bad<name", "bad>name", `bad"name`,
		"bad|name", "bad?name", "bad*name", "file.txt:stream", "nested/bad:directory/file.txt",
		"bad\x00name", "bad\nname", "bad\rname", "bad\tname", "bad\x7fname", "bad\u0085name",
		"nested/bad\nname/file.txt", "invalid\xffname",
	} {
		t.Run(strconv.Quote(name), func(t *testing.T) {
			if err := ValidateDestination(name); err == nil {
				t.Fatalf("accepted invalid destination %q", name)
			}
		})
	}
	if filepath.Separator != '\\' {
		if err := ValidateDestination(`nested\file.txt`); err == nil {
			t.Fatal("backslashes must not be accepted as Unix filename characters")
		}
	}
}

func TestValidateDestinationRejectsReservedNames(t *testing.T) {
	names := []string{"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³"}
	for i := 1; i <= 9; i++ {
		names = append(names, "COM"+strconv.Itoa(i), "LPT"+strconv.Itoa(i))
	}
	for _, name := range names {
		for _, destination := range []string{
			name, strings.ToLower(name), name + ".txt", name + ".tar.gz", name + " .txt",
			"nested/" + name + ".bin", name + "/file.txt",
		} {
			t.Run(destination, func(t *testing.T) {
				if err := ValidateDestination(destination); err == nil {
					t.Fatalf("accepted reserved destination %q", destination)
				}
			})
		}
	}
}

func TestDownloadRejectsUnsafeNamesBeforeNetwork(t *testing.T) {
	root := t.TempDir()
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Error("unsafe filename must be rejected before a network request")
		return nil, errors.New("unexpected network request")
	})}
	for _, destination := range []string{"NUL.txt", "file.txt:stream", "bad\nname.txt", "file.", "file "} {
		t.Run(strconv.Quote(destination), func(t *testing.T) {
			err := Download(context.Background(), client, "https://example.com/file", root, destination, time.Second)
			if err == nil {
				t.Fatalf("accepted unsafe destination %q", destination)
			}
		})
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("invalid destinations left files behind: %v", entries)
	}
}

func TestDownloadPreservesUnicodeAndSpaces(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "資料"), 0o700); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return textResponse(r, http.StatusOK, "hello"), nil
	})}
	destination := filepath.Join("資料", "résumé final.txt")
	if err := Download(context.Background(), client, "https://example.com/file", root, destination, time.Second); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(root, destination))
	if err != nil || string(body) != "hello" {
		t.Fatalf("body=%q, error=%v", body, err)
	}
}
