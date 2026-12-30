package download

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestDownloadParallelRange(t *testing.T) {
	for _, test := range []struct {
		name    string
		status  int
		etag    string
		want    string
		wantErr bool
	}{
		{name: "valid range", status: http.StatusPartialContent, etag: `"v1"`, want: "....abc..."},
		{name: "ignored range", status: http.StatusOK, etag: `"v1"`, want: "..........", wantErr: true},
		{name: "changed validator", status: http.StatusPartialContent, etag: `"v2"`, want: "..........", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/file", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Accept-Encoding", "gzip")
			original := request.Header.Clone()
			file, err := os.CreateTemp(t.TempDir(), "partial-*.part")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.WriteString(".........."); err != nil {
				t.Fatal(err)
			}

			body := &probeBody{Reader: strings.NewReader("abc")}
			get := func(worker *http.Request) (*http.Response, error) {
				if worker.Header.Get("Range") != "bytes=4-6" || worker.Header.Get("If-Range") != `"v1"` ||
					worker.Header.Get("Accept-Encoding") != "identity" {
					t.Fatalf("unexpected worker headers: %v", worker.Header)
				}
				return &http.Response{
					StatusCode:    test.status,
					Header:        http.Header{"Content-Range": {"bytes 4-6/10"}, "Etag": {test.etag}},
					ContentLength: 3,
					Body:          body,
				}, nil
			}
			err = downloadParallelRange(request, get, file, byteRange{start: 4, end: 6}, 10, `"v1"`, time.Second, nil)
			if (err != nil) != test.wantErr {
				t.Errorf("worker error = %v, want error = %v", err, test.wantErr)
			}
			if !body.closed {
				t.Error("worker left the response body open")
			}
			if !reflect.DeepEqual(request.Header, original) {
				t.Error("worker changed the original request headers")
			}
			data, err := os.ReadFile(file.Name())
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != test.want {
				t.Errorf("file contents = %q, want %q", data, test.want)
			}
		})
	}
}

func TestDownloadParallelRangeIdleTimeout(t *testing.T) {
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(t.TempDir(), "partial-*.part")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	get := func(worker *http.Request) (*http.Response, error) {
		reader, writer := io.Pipe()
		context.AfterFunc(worker.Context(), func() {
			writer.CloseWithError(worker.Context().Err())
		})
		return &http.Response{
			StatusCode:    http.StatusPartialContent,
			Header:        http.Header{"Content-Range": {"bytes 4-6/10"}, "Etag": {`"v1"`}},
			ContentLength: 3,
			Body:          reader,
		}, nil
	}
	err = downloadParallelRange(request, get, file, byteRange{start: 4, end: 6}, 10, `"v1"`, 10*time.Millisecond, nil)
	if !errors.Is(err, ErrTransferIdleTimeout) {
		t.Fatalf("got %v, want idle timeout", err)
	}
	if request.Context().Err() != nil {
		t.Error("worker canceled the original request")
	}
}

func TestWriteParallelBody(t *testing.T) {
	for _, test := range []struct {
		name    string
		body    string
		want    string
		wantErr bool
	}{
		{name: "exact", body: "abc", want: "....abc..."},
		{name: "short", body: "ab", want: "....ab....", wantErr: true},
		{name: "oversized", body: "abcd", want: "....abc...", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "partial-*.part")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.WriteString(".........."); err != nil {
				t.Fatal(err)
			}

			err = writeParallelBody(file, strings.NewReader(test.body), byteRange{start: 4, end: 6}, nil)
			var protocolErr *Error
			if test.wantErr && (!errors.As(err, &protocolErr) || protocolErr.Kind != KindProtocol) {
				t.Errorf("got %v, want protocol error", err)
			}
			if !test.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			data, err := os.ReadFile(file.Name())
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != test.want {
				t.Errorf("file contents = %q, want %q", data, test.want)
			}
		})
	}
}

func TestSplitRanges(t *testing.T) {
	for _, test := range []struct {
		name    string
		total   int64
		workers int
		want    []byteRange
	}{
		{name: "empty file", workers: 3},
		{name: "negative size", total: -1, workers: 3},
		{name: "no workers", total: 10},
		{name: "negative workers", total: 10, workers: -1},
		{name: "one worker", total: 10, workers: 1, want: []byteRange{{0, 9}}},
		{name: "even split", total: 6, workers: 3, want: []byteRange{{0, 1}, {2, 3}, {4, 5}}},
		{name: "one extra byte", total: 10, workers: 3, want: []byteRange{{0, 3}, {4, 6}, {7, 9}}},
		{name: "two extra bytes", total: 11, workers: 3, want: []byteRange{{0, 3}, {4, 7}, {8, 10}}},
		{name: "more workers than bytes", total: 2, workers: 4, want: []byteRange{{0, 0}, {1, 1}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := splitRanges(test.total, test.workers)
			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("splitRanges(%d, %d) = %v, want %v", test.total, test.workers, got, test.want)
			}
		})
	}
}
func TestValidateParallelRangeResponse(t *testing.T) {
	for _, test := range []struct {
		name    string
		change  func(*http.Response)
		wantErr bool
	}{
		{name: "exact interval"},
		{name: "unknown body length", change: func(r *http.Response) {
			r.ContentLength = -1
		}},
		{name: "ignored range", wantErr: true, change: func(r *http.Response) {
			r.StatusCode = http.StatusOK
		}},
		{name: "compressed", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("Content-Encoding", "gzip")
		}},
		{name: "missing range", wantErr: true, change: func(r *http.Response) {
			r.Header.Del("Content-Range")
		}},
		{name: "duplicate range", wantErr: true, change: func(r *http.Response) {
			r.Header.Add("Content-Range", "bytes 4-6/10")
		}},
		{name: "unknown total", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 4-6/*")
		}},
		{name: "wrong start", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 3-6/10")
			r.ContentLength = 4
		}},
		{name: "overlaps next worker", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 4-9/10")
			r.ContentLength = 6
		}},
		{name: "changed total", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 4-6/11")
		}},
		{name: "missing validator", wantErr: true, change: func(r *http.Response) {
			r.Header.Del("ETag")
		}},
		{name: "changed validator", wantErr: true, change: func(r *http.Response) {
			r.Header.Set("ETag", `"v2"`)
		}},
		{name: "wrong body length", wantErr: true, change: func(r *http.Response) {
			r.ContentLength = 2
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: 3,
				Header: http.Header{
					"Content-Range": {"bytes 4-6/10"},
					"Etag":          {`"v1"`},
				},
			}
			if test.change != nil {
				test.change(response)
			}
			err := validateParallelRangeResponse(response, byteRange{start: 4, end: 6}, 10, `"v1"`)
			if (err != nil) != test.wantErr {
				t.Fatalf("got error %v, want error = %v", err, test.wantErr)
			}
		})
	}
}

type probeBody struct {
	io.Reader
	closed bool
}

func (b *probeBody) Close() error {
	b.closed = true
	return nil
}

func TestProbeParallelRange(t *testing.T) {
	for _, test := range []struct {
		name    string
		status  int
		body    string
		wantOK  bool
		wantErr error
	}{
		{name: "eligible", status: http.StatusPartialContent, body: "a", wantOK: true},
		{name: "ignored range", status: http.StatusOK, body: "ab"},
		{name: "empty body", status: http.StatusPartialContent, wantErr: io.EOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequest(http.MethodGet, "https://example.com/file", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Accept-Encoding", "gzip")
			content := strings.NewReader(test.body)
			body := &probeBody{Reader: content}
			get := func(probe *http.Request) (*http.Response, error) {
				if probe.Header.Get("Range") != "bytes=0-0" || probe.Header.Get("Accept-Encoding") != "identity" {
					t.Fatal("missing probe headers")
				}
				return &http.Response{
					StatusCode:    test.status,
					Header:        http.Header{"Content-Range": {"bytes 0-0/1000"}, "Etag": {`"v1"`}},
					ContentLength: -1,
					Body:          body,
				}, nil
			}

			total, validator, ok, err := probeParallelRange(request, get, time.Second)
			if !errors.Is(err, test.wantErr) || ok != test.wantOK {
				t.Fatalf("got ok=%v, err=%v, want ok=%v, err=%v", ok, err, test.wantOK, test.wantErr)
			}
			if ok && (total != 1000 || validator != `"v1"`) {
				t.Fatalf("unexpected probe metadata (%d, %q)", total, validator)
			}
			if !ok && (total != 0 || validator != "") {
				t.Fatalf("rejected probe returned metadata (%d, %q)", total, validator)
			}
			if !body.closed {
				t.Error("probe body left open")
			}
			if test.status == http.StatusOK && content.Len() != len(test.body) {
				t.Error("probe read the full response")
			}
			if request.Header.Get("Range") != "" || request.Header.Get("Accept-Encoding") != "gzip" {
				t.Error("probe changed the original request headers")
			}
		})
	}
}

func TestProbeParallelRangeIdleTimeout(t *testing.T) {
	request, err := http.NewRequest(http.MethodGet, "https://example.com/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	get := func(probe *http.Request) (*http.Response, error) {
		reader, writer := io.Pipe()
		context.AfterFunc(probe.Context(), func() {
			writer.CloseWithError(probe.Context().Err())
		})
		return &http.Response{
			StatusCode:    http.StatusPartialContent,
			Header:        http.Header{"Content-Range": {"bytes 0-0/1000"}, "Etag": {`"v1"`}},
			ContentLength: -1,
			Body:          reader,
		}, nil
	}
	_, _, ok, err := probeParallelRange(request, get, 10*time.Millisecond)
	if ok || !errors.Is(err, ErrTransferIdleTimeout) {
		t.Fatalf("got ok=%v, err=%v, want idle timeout", ok, err)
	}
	if request.Context().Err() != nil {
		t.Error("probe canceled the original request")
	}
}

func TestParallelProbeHeaders(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*http.Response)
		wantOK bool
	}{
		{name: "one byte", wantOK: true},
		{name: "unknown body length", wantOK: true, change: func(r *http.Response) {
			r.ContentLength = -1
		}},
		{name: "ignored range", change: func(r *http.Response) {
			r.StatusCode = http.StatusOK
		}},
		{name: "compressed", change: func(r *http.Response) {
			r.Header.Set("Content-Encoding", "gzip")
		}},
		{name: "wrong body length", change: func(r *http.Response) {
			r.ContentLength = 2
		}},
		{name: "missing range", change: func(r *http.Response) {
			r.Header.Del("Content-Range")
		}},
		{name: "duplicate range", change: func(r *http.Response) {
			r.Header.Add("Content-Range", "bytes 0-0/1000")
		}},
		{name: "wrong start", change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 1-1/1000")
		}},
		{name: "wrong end", change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 0-1/1000")
		}},
		{name: "unknown total", change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 0-0/*")
		}},
		{name: "one-byte file", change: func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 0-0/1")
		}},
		{name: "missing validator", change: func(r *http.Response) {
			r.Header.Del("ETag")
		}},
		{name: "weak validator", change: func(r *http.Response) {
			r.Header.Set("ETag", `W/"v1"`)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: 1,
				Header: http.Header{
					"Content-Range": {"bytes 0-0/1000"},
					"Etag":          {`"v1"`},
				},
			}
			if test.change != nil {
				test.change(response)
			}
			total, validator, ok := parallelProbeHeaders(response)
			if ok != test.wantOK {
				t.Fatalf("ok = %v, want %v", ok, test.wantOK)
			}
			if ok && (total != 1000 || validator != `"v1"`) {
				t.Errorf("got (%d, %q), want (1000, %q)", total, validator, `"v1"`)
			}
			if !ok && (total != 0 || validator != "") {
				t.Errorf("rejected probe returned (%d, %q)", total, validator)
			}
		})
	}
}

func TestValidateParallelProbeBody(t *testing.T) {
	if err := validateParallelProbeBody(strings.NewReader("a")); err != nil {
		t.Fatalf("one byte: %v", err)
	}
	if err := validateParallelProbeBody(strings.NewReader("")); !errors.Is(err, io.EOF) {
		t.Fatalf("empty body: got %v, want EOF", err)
	}
	var protocolErr *Error
	if err := validateParallelProbeBody(strings.NewReader("ab")); !errors.As(err, &protocolErr) || protocolErr.Kind != KindProtocol {
		t.Fatalf("oversized body: got %v, want protocol error", err)
	}
	readErr := errors.New("response read failed")
	body := io.MultiReader(strings.NewReader("a"), iotest.ErrReader(readErr))
	if err := validateParallelProbeBody(body); !errors.Is(err, readErr) {
		t.Fatalf("read failure after one byte: got %v, want %v", err, readErr)
	}
}
