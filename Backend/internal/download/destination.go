package download

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidateDestination applies the same conservative filename policy on every OS.
// It rejects invalid input instead of cleaning or renaming it. Filesystem access
// still needs os.Root: lexical validation alone cannot prevent symlink escapes.
func ValidateDestination(destination string) error {
	if !utf8.ValidString(destination) {
		return errors.New("destination must be valid UTF-8")
	}
	if !filepath.IsLocal(destination) {
		return errors.New("destination must be a non-empty relative file path inside the download directory")
	}
	if filepath.Separator != '\\' && strings.Contains(destination, `\`) {
		return errors.New("destination must use forward slashes as directory separators")
	}
	// Accept native Windows separators as well as forward slashes on Windows.
	// Split before any cleaning so traversal and empty components are rejected.
	path := destination
	if filepath.Separator == '\\' {
		path = strings.ReplaceAll(path, `\`, "/")
	}
	for i, component := range strings.Split(path, "/") {
		if component == "" || component == "." || component == ".." {
			return fmt.Errorf("destination component %d must be a filename, not empty, dot, or dot-dot", i+1)
		}
		if strings.ContainsAny(component, `<>:"|?*`) || strings.ContainsFunc(component, unicode.IsControl) {
			return fmt.Errorf("destination component %d contains a reserved character or control character", i+1)
		}
		if strings.HasSuffix(component, " ") || strings.HasSuffix(component, ".") {
			return fmt.Errorf("destination component %d must not end with a space or period", i+1)
		}
		if isReservedFilename(component) {
			return fmt.Errorf("destination component %d uses a reserved device name", i+1)
		}
	}
	return nil
}

func isReservedFilename(name string) bool {
	// Windows device names remain reserved with an extension. Spaces before
	// the extension must not disguise a reserved basename (for example NUL .txt).
	base, _, _ := strings.Cut(name, ".")
	base = strings.ToUpper(strings.TrimRight(base, " "))
	switch base {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
		digit := base[3:]
		return (len(digit) == 1 && digit[0] >= '1' && digit[0] <= '9') ||
			digit == "¹" || digit == "²" || digit == "³"
	}
	return false
}
