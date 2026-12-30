package download

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// Each HTTP request gets its own delay, simulating a per-request speed limit.
type pacedReader struct {
	*bytes.Reader
}

func (r *pacedReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p[:min(len(p), 32*1024)])
	if n > 0 {
		time.Sleep(time.Millisecond)
	}
	return n, err
}

func BenchmarkDownloadParallel(b *testing.B) {
	benchmarkDownloadParallel(b, false)
}

func BenchmarkDownloadParallelPaced(b *testing.B) {
	benchmarkDownloadParallel(b, true)
}

func benchmarkDownloadParallel(b *testing.B, paced bool) {
	const size = 16 * 1024 * 1024
	data := make([]byte, size)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		source := bytes.NewReader(data)
		var reader io.ReadSeeker = source
		if paced {
			reader = &pacedReader{Reader: source}
		}
		http.ServeContent(w, r, "file.bin", time.Time{}, reader)
	}))
	defer server.Close()

	for _, workers := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			var full, partial atomic.Int64
			transport := server.Client().Transport
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				response, err := transport.RoundTrip(r)
				if err == nil {
					switch response.StatusCode {
					case http.StatusOK:
						full.Add(1)
					case http.StatusPartialContent:
						partial.Add(1)
					}
				}
				return response, err
			})}
			dir := b.TempDir()
			path := filepath.Join(dir, "file.bin")
			b.ReportAllocs()
			b.SetBytes(size)
			for b.Loop() {
				if err := DownloadParallel(b.Context(), client, server.URL, dir, "file.bin", 30*time.Second, workers, nil); err != nil {
					b.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					b.Fatal(err)
				}
			}

			// Parallel downloads need one probe and one 206 per worker.
			wantFull, wantPartial := int64(b.N), int64(0)
			if workers > 1 {
				wantFull, wantPartial = 0, int64(b.N)*(int64(workers)+1)
			}
			if full.Load() != wantFull || partial.Load() != wantPartial {
				b.Fatalf("got %d full and %d partial responses, want %d and %d",
					full.Load(), partial.Load(), wantFull, wantPartial)
			}
			b.ReportMetric(float64(partial.Load())/float64(b.N), "206/op")
		})
	}
}

func BenchmarkDownload(b *testing.B) {
	for _, size := range []int64{
		1 * 1024 * 1024,
		16 * 1024 * 1024,
		32 * 1024 * 1024,
		64 * 1024 * 1024,
	} {
		b.Run(fmt.Sprintf("%dMB", size/(1024*1024)), func(b *testing.B) {

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
				buf := make([]byte, 32*1024)
				for remaining := size; remaining > 0; {
					chunk := min(int64(len(buf)), remaining)
					n, err := w.Write(buf[:chunk])
					if err != nil || n == 0 {
						return
					}
					remaining -= int64(n)
				}
			}))
			defer server.Close()
			client := server.Client()
			defer client.CloseIdleConnections()

			dir := b.TempDir()
			b.ReportAllocs()
			b.SetBytes(size)
			b.ResetTimer()

			for b.Loop() {
				err := Download(context.Background(), client, server.URL, dir, "file.txt", 30*time.Second)
				if err != nil {
					b.Fatalf("Error while downloading : %v", err)
				}
				if err := os.Remove(filepath.Join(dir, "file.txt")); err != nil {
					b.Fatalf("Remove downlaoded file : %v", err)
				}
			}
		})
	}
}
