package download

import (
	"bufio"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"
	"unicode"
)

// Prefer common extensions where platform MIME databases disagree.
var preferredExtensions = map[string]string{
	"application/pdf":               ".pdf",
	"application/zip":               ".zip",
	"application/gzip":              ".gz",
	"application/x-gzip":            ".gz",
	"application/x-7z-compressed":   ".7z",
	"application/x-rar-compressed":  ".rar",
	"application/vnd.rar":           ".rar",
	"application/x-apple-diskimage": ".dmg",
	"application/json":              ".json",
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document":   ".docx",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":         ".xlsx",
	"application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
	"application/xml":  ".xml",
	"text/plain":       ".txt",
	"text/html":        ".html",
	"text/csv":         ".csv",
	"image/jpeg":       ".jpg",
	"image/png":        ".png",
	"image/webp":       ".webp",
	"image/gif":        ".gif",
	"image/svg+xml":    ".svg",
	"audio/mpeg":       ".mp3",
	"audio/mp4":        ".m4a",
	"audio/wave":       ".wav",
	"audio/wav":        ".wav",
	"video/mp4":        ".mp4",
	"video/webm":       ".webm",
	"video/quicktime":  ".mov",
	"video/x-matroska": ".mkv",
}

func extensionForType(contentType string) string {
	if ext := preferredExtensions[contentType]; ext != "" {
		return ext
	}
	if contentType == "" || contentType == "application/octet-stream" {
		return ""
	}
	extensions, _ := mime.ExtensionsByType(contentType)
	if len(extensions) > 0 {
		return extensions[0]
	}
	return ""
}

// A server can suggest a basename only. Keep control characters, hidden files,
// device names and path components out of the destination.
func safeFilename(name string) string {
	name = path.Base(strings.ReplaceAll(name, `\`, "/"))
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || strings.ContainsRune(`<>:"|?*`, r) {
			return '_'
		}
		return r
	}, name)
	name = strings.Trim(name, " .")
	if len(name) > 220 || ValidateDestination(name) != nil {
		return ""
	}
	return name
}

func urlFilename(source string) string {
	address, err := url.Parse(source)
	if err != nil || strings.HasSuffix(address.Path, "/") {
		return ""
	}
	name := safeFilename(path.Base(address.Path))
	stem := strings.TrimSuffix(name, path.Ext(name))
	// Opaque IDs, signed tokens and generic endpoints are poor file labels.
	if stem == "" {
		return ""
	}
	if strings.Trim(stem, "0123456789") == "" || (len(stem) >= 16 && !strings.ContainsAny(stem, " .") &&
		strings.IndexFunc(stem, unicode.IsDigit) >= 0) {
		return "Download" + path.Ext(name)
	}
	switch strings.ToLower(stem) {
	case "download", "file", "get", "attachment", "fetch", "export", "view", "index":
		if path.Ext(name) == "" {
			return ""
		}
	}
	return name
}

func responseFilename(header http.Header, effectiveURL string, reader io.Reader) (string, io.Reader) {
	_, params, _ := mime.ParseMediaType(header.Get("Content-Disposition"))
	name := safeFilename(params["filename"])
	fromHeader := name != ""
	if !fromHeader {
		name = urlFilename(effectiveURL)
	}
	if name == "" {
		name = "Download"
	}
	ext := path.Ext(name)
	switch strings.ToLower(ext) {
	case "", ".bin":
	case ".php", ".asp", ".aspx", ".jsp", ".cgi", ".do":
		if fromHeader {
			return name, reader
		}
	default:
		return name, reader
	}
	contentType, _, _ := mime.ParseMediaType(header.Get("Content-Type"))
	suggested := extensionForType(contentType)
	if suggested == "" && reader != nil {
		// Read only the first available block. The buffered reader replays it
		// to the normal copy loop, including any error from the underlying read.
		buffered := bufio.NewReaderSize(reader, 512)
		if _, err := buffered.Peek(1); err == nil {
			data, _ := buffered.Peek(buffered.Buffered())
			detected, _, _ := mime.ParseMediaType(http.DetectContentType(data))
			suggested = extensionForType(detected)
		}
		reader = buffered
	}
	if suggested == "" {
		if ext != "" {
			return name, reader
		}
		suggested = ".bin"
	}
	name = strings.TrimSuffix(name, ext) + suggested
	if ValidateDestination(name) != nil {
		return "Download.bin", reader
	}
	return name, reader
}
