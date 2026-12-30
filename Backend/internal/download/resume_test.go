package download

import (
	"errors"
	"github.com/Adnanoff029/Downloader/internal/model"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
)

func TestAppendResumeBody(t *testing.T) {
	const original = "abcd"
	const expected = 6
	readErr := errors.New("response read failed")
	for _, test := range []struct {
		name    string
		body    string
		readErr error
		wantErr bool
	}{
		{name: "exact body", body: "efghij"},
		{name: "short body", body: "efghi", wantErr: true},
		{name: "oversized body", body: "efghijk", wantErr: true},
		{name: "copy error", body: "efg", readErr: readErr, wantErr: true},
		{name: "probe error", body: "efghij", readErr: readErr, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "partial-*.part")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.WriteString(original); err != nil {
				t.Fatal(err)
			}

			var body io.Reader = strings.NewReader(test.body)
			if test.readErr != nil {
				body = io.MultiReader(body, iotest.ErrReader(test.readErr))
			}
			offset := int64(len(original))
			rollbackCalls := 0
			rollback := func() error {
				rollbackCalls++
				return file.Truncate(offset)
			}
			var readSizes []int
			reader := readFunc(func(p []byte) (int, error) {
				readSizes = append(readSizes, len(p))
				return body.Read(p)
			})
			_, err = appendResumeBody(t.Context(), file, reader, offset, expected, nil, nil, rollback)
			if len(test.body) >= expected && (len(readSizes) != 2 || readSizes[1] != 1) {
				t.Errorf("read sizes = %v, want a single extra byte after the expected body", readSizes)
			}
			if (err != nil) != test.wantErr {
				t.Fatalf("appendResumeBody error = %v, want error: %t", err, test.wantErr)
			}
			if test.readErr != nil && !errors.Is(err, test.readErr) {
				t.Errorf("appendResumeBody error = %v, want wrapped error %v", err, test.readErr)
			}

			want := original
			wantRollbacks := 0
			if test.wantErr {
				wantRollbacks = 1
			} else {
				want += test.body
			}
			if rollbackCalls != wantRollbacks {
				t.Errorf("rollback called %d times, want %d", rollbackCalls, wantRollbacks)
			}
			data, err := os.ReadFile(file.Name())
			if err != nil || string(data) != want {
				t.Errorf("file contents = %q, error = %v, want %q", data, err, want)
			}
		})
	}
}
func TestSetResumeHeaders(t *testing.T) {
	const partialPath = ".download-test.part"
	const etag = `"v1"`
	for _, test := range []struct {
		name       string
		checkpoint model.ResumeCheckpoint
		wantResume bool
	}{
		{
			name:       "usable checkpoint",
			checkpoint: model.ResumeCheckpoint{PartialPath: partialPath, WrittenBytes: 4, IfRange: etag},
			wantResume: true,
		},
		{
			name:       "missing path",
			checkpoint: model.ResumeCheckpoint{WrittenBytes: 4, IfRange: etag},
		},
		{
			name:       "zero offset",
			checkpoint: model.ResumeCheckpoint{PartialPath: partialPath, IfRange: etag},
		},
		{
			name:       "negative offset",
			checkpoint: model.ResumeCheckpoint{PartialPath: partialPath, WrittenBytes: -1, IfRange: etag},
		},
		{
			name:       "missing validator",
			checkpoint: model.ResumeCheckpoint{PartialPath: partialPath, WrittenBytes: 4},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequest(http.MethodGet, "https://example.com/file", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Accept-Encoding", "gzip")
			want := request.Header.Clone()
			if test.wantResume {
				want.Set("Accept-Encoding", "identity")
				want.Set("Range", "bytes=4-")
				want.Set("If-Range", etag)
			}

			if got := setResumeHeaders(request, test.checkpoint); got != test.wantResume {
				t.Errorf("setResumeHeaders returned %t, want %t", got, test.wantResume)
			}
			if !reflect.DeepEqual(request.Header, want) {
				t.Errorf("request headers = %v, want %v", request.Header, want)
			}
		})
	}
}
func TestValidateResumeResponse(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*http.Response, *model.ResumeCheckpoint)
		want   int64
	}{
		{name: "complete remaining range", want: 6},
		{name: "unknown lengths", want: 6, change: func(response *http.Response, checkpoint *model.ResumeCheckpoint) {
			response.ContentLength = -1
			checkpoint.TotalKnown = false
			checkpoint.TotalBytes = 0
		}},
		{name: "explicit identity encoding", want: 6, change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Encoding", "identity")
		}},
		{name: "full response", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.StatusCode = http.StatusOK
		}},
		{name: "encoded response", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Encoding", "gzip")
		}},
		{name: "decompressed response", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Uncompressed = true
		}},
		{name: "missing range", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Del("Content-Range")
		}},
		{name: "repeated range", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Add("Content-Range", "bytes 4-9/10")
		}},
		{name: "malformed range", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Range", "bytes 4-9/*")
		}},
		{name: "wrong start", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Range", "bytes 5-9/10")
			response.ContentLength = 5
		}},
		{name: "changed total", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Range", "bytes 4-10/11")
			response.ContentLength = 7
		}},
		{name: "incomplete remaining range", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.Header.Set("Content-Range", "bytes 4-8/10")
			response.ContentLength = 5
		}},
		{name: "wrong content length", change: func(response *http.Response, _ *model.ResumeCheckpoint) {
			response.ContentLength = 7
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := &http.Response{
				StatusCode:    http.StatusPartialContent,
				Header:        http.Header{"Content-Range": {"bytes 4-9/10"}},
				ContentLength: 6,
			}
			checkpoint := model.ResumeCheckpoint{WrittenBytes: 4, TotalBytes: 10, TotalKnown: true}
			if test.change != nil {
				test.change(response, &checkpoint)
			}

			got, err := validateResumeResponse(response, checkpoint)
			if test.want == 0 {
				if err == nil {
					t.Errorf("expected invalid response to fail, got length %d", got)
				}
				return
			}
			if err != nil || got != test.want {
				t.Errorf("length = %d, error = %v, want length %d", got, err, test.want)
			}
		})
	}
}
