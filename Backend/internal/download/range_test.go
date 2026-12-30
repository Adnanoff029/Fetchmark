package download

import (
	"net/http"
	"testing"
)

func TestResumeValidator(t *testing.T) {
	const modified = "Mon, 02 Jan 2006 15:04:05 GMT"
	const oldEnough = "Mon, 02 Jan 2006 15:05:05 GMT"
	for _, test := range []struct {
		name string
		date string
		etag string
		want string
	}{
		{name: "usable date", date: oldEnough, want: modified},
		{name: "etag takes precedence", date: oldEnough, etag: `"v1"`, want: `"v1"`},
		{name: "weak etag blocks date fallback", date: oldEnough, etag: `W/"v1"`},
		{name: "recently modified", date: "Mon, 02 Jan 2006 15:05:04 GMT"},
		{name: "missing response date"},
	} {
		t.Run(test.name, func(t *testing.T) {
			header := http.Header{"Last-Modified": {modified}}
			if test.date != "" {
				header.Set("Date", test.date)
			}
			if test.etag != "" {
				header.Set("ETag", test.etag)
			}
			if got := resumeValidator(header); got != test.want {
				t.Errorf("resumeValidator = %q, want %q", got, test.want)
			}
		})
	}
	if resumeValidatorMatches(http.Header{"Last-Modified": {oldEnough}}, modified) {
		t.Error("accepted a different Last-Modified validator")
	}
}
func TestParseContentRange(t *testing.T) {
	for _, test := range []struct {
		value             string
		start, end, total int64
	}{
		{value: "bytes 4-9/10", start: 4, end: 9, total: 10},
		{value: "bytes 0-0/1", total: 1},
		{
			value: "bytes 9223372036854775806-9223372036854775806/9223372036854775807",
			start: 9223372036854775806,
			end:   9223372036854775806,
			total: 9223372036854775807,
		},
	} {
		t.Run(test.value, func(t *testing.T) {
			start, end, total, err := parseContentRange(test.value)
			if err != nil {
				t.Fatal(err)
			}
			if start != test.start || end != test.end || total != test.total {
				t.Errorf("parsed (%d, %d, %d), want (%d, %d, %d)", start, end, total, test.start, test.end, test.total)
			}
		})
	}
}

func TestParseContentRangeRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{
		"",
		"items 4-9/10",
		"bytes 4-9",
		"bytes 4/10",
		"bytes 4-/10",
		"bytes +4-9/10",
		"bytes 4- 9/10",
		"bytes 4-9/*",
		"bytes */10",
		"bytes 9-4/10",
		"bytes 4-10/10",
		"bytes 4-9/9223372036854775808",
		"bytes 4-9/10, bytes 10-19/20",
	} {
		t.Run(value, func(t *testing.T) {
			if _, _, _, err := parseContentRange(value); err == nil {
				t.Error("expected an error")
			}
		})
	}
}
