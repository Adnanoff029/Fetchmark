package download

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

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
