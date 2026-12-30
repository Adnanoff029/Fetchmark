package download

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func resumeValidatorMatches(header http.Header, validator string) bool {
	field := "ETag"
	if _, err := http.ParseTime(validator); err == nil {
		field = "Last-Modified"
	}
	values := header.Values(field)
	return len(values) == 0 || (len(values) == 1 && values[0] == validator)
}

func resumeValidator(header http.Header) string {
	etags := header.Values("ETag")
	if len(etags) != 0 {
		if len(etags) == 1 && isStrongETag(etags[0]) {
			return etags[0]
		}
		return ""
	}
	modified, dates := header.Values("Last-Modified"), header.Values("Date")
	if len(modified) != 1 || len(dates) != 1 {
		return ""
	}
	modifiedAt, modifiedErr := http.ParseTime(modified[0])
	responseAt, dateErr := http.ParseTime(dates[0])
	// Require a conservative margin between the two server timestamps.
	if modifiedErr == nil && dateErr == nil && responseAt.Sub(modifiedAt) >= time.Minute {
		return modified[0]
	}
	return ""
}

func isStrongETag(tag string) bool {
	if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return false
	}
	for i := 1; i < len(tag)-1; i++ {
		b := tag[i]
		if b != '!' && (b < '#' || b > '~') && b < 0x80 {
			return false
		}
	}
	return true
}

// parseContentRange parses a single byte interval with a known total size.
func parseContentRange(value string) (start, end, total int64, err error) {
	value, found := strings.CutPrefix(value, "bytes ")
	if !found {
		return 0, 0, 0, errors.New("content range must start with bytes")
	}
	bounds, totalText, found := strings.Cut(value, "/")
	if !found {
		return 0, 0, 0, errors.New("content range is missing '/'")
	}
	startText, endText, found := strings.Cut(bounds, "-")
	if !found {
		return 0, 0, 0, errors.New("content range is missing '-'")
	}

	start, err = parseRangeNumber(startText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range start: %w", err)
	}
	end, err = parseRangeNumber(endText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range end: %w", err)
	}
	total, err = parseRangeNumber(totalText)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid content range total: %w", err)
	}
	if start > end || end >= total {
		return 0, 0, 0, errors.New("content range must satisfy start <= end < total")
	}
	return start, end, total, nil
}

func parseRangeNumber(value string) (int64, error) {
	if value == "" {
		return 0, errors.New("expected a decimal integer")
	}
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return 0, errors.New("expected a decimal integer")
		}
	}
	return strconv.ParseInt(value, 10, 64)
}
