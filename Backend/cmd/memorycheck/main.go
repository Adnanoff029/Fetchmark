// memorycheck measures the download engine in fresh worker processes, keeping
// the streaming fixture server out of the measured Go heap.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Adnanoff029/Downloader/internal/download"
)

type options struct {
	mode       string
	sizes      string
	repeats    int
	interval   time.Duration
	chunkDelay time.Duration
	forceGC    bool
	serverURL  string
	sizeBytes  int64
}

type measurement struct {
	SizeBytes           int64   `json:"size_bytes"`
	Run                 int     `json:"run"`
	DurationMS          float64 `json:"duration_ms"`
	Samples             int     `json:"samples"`
	BaselineHeapBytes   uint64  `json:"baseline_heap_bytes"`
	PeakHeapBytes       uint64  `json:"sampled_peak_heap_bytes"`
	PeakInuseBytes      uint64  `json:"sampled_peak_heap_inuse_bytes"`
	BaselineLiveBytes   uint64  `json:"baseline_gc_live_bytes"`
	PeakLiveBytes       uint64  `json:"sampled_peak_gc_live_bytes"`
	RetainedHeapBytes   uint64  `json:"retained_heap_after_gc_bytes"`
	RetainedLiveBytes   uint64  `json:"retained_gc_live_bytes"`
	TotalAllocatedBytes uint64  `json:"total_allocated_bytes"`
}

type report struct {
	GoVersion    string        `json:"go_version"`
	Platform     string        `json:"platform"`
	Interval     string        `json:"sample_interval"`
	ChunkDelay   string        `json:"server_chunk_delay"`
	ForceGC      bool          `json:"force_gc_each_sample"`
	WarmupBytes  int64         `json:"warmup_bytes"`
	Measurements []measurement `json:"measurements"`
}

func main() {
	var opts options
	flag.StringVar(&opts.mode, "mode", "run", "run, server, or worker (server/worker are internal helper modes)")
	flag.StringVar(&opts.sizes, "sizes-mib", "1,16,32,64", "comma-separated transfer sizes in MiB (1 through 1024)")
	flag.IntVar(&opts.repeats, "repeats", 3, "fresh worker processes per size")
	flag.DurationVar(&opts.interval, "interval", 5*time.Millisecond, "heap sampling interval")
	flag.DurationVar(&opts.chunkDelay, "chunk-delay", time.Millisecond, "fixture pacing between 32 KiB chunks")
	flag.BoolVar(&opts.forceGC, "force-gc", false, "force GC before each sample (intrusive live-heap measurement)")
	flag.StringVar(&opts.serverURL, "server-url", "", "internal: fixture URL")
	flag.Int64Var(&opts.sizeBytes, "size-bytes", 0, "internal: worker transfer size")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := execute(ctx, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func execute(ctx context.Context, opts options) error {
	if opts.interval <= 0 || opts.chunkDelay < 0 || opts.repeats < 1 {
		return errors.New("interval and repeats must be positive; chunk-delay must not be negative")
	}
	switch opts.mode {
	case "server":
		return serveFixture(ctx, opts.chunkDelay)
	case "worker":
		if opts.sizeBytes < 1 || opts.sizeBytes > 1<<30 || opts.serverURL == "" {
			return errors.New("worker requires server-url and size-bytes between 1 and 1 GiB")
		}
		result, err := measure(ctx, opts)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "run":
		return run(ctx, opts)
	default:
		return errors.New("mode must be run, server, or worker")
	}
}

func run(ctx context.Context, opts options) error {
	var sizes []int64
	for _, item := range strings.Split(opts.sizes, ",") {
		n, err := strconv.ParseInt(strings.TrimSpace(item), 10, 64)
		if err != nil || n < 1 || n > 1024 {
			return errors.New("sizes-mib must contain integers from 1 through 1024")
		}
		sizes = append(sizes, n*1024*1024)
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	serverCtx, stopServer := context.WithCancel(ctx)
	defer stopServer()
	server := exec.CommandContext(serverCtx, executable, "-mode=server", "-chunk-delay="+opts.chunkDelay.String())
	server.Stderr = os.Stderr
	stdout, err := server.StdoutPipe()
	if err != nil {
		return err
	}
	if err := server.Start(); err != nil {
		return err
	}
	defer func() {
		stopServer()
		_ = server.Wait()
	}()
	// Bound fixture startup even if the child fails before writing its URL.
	startupTimer := time.AfterFunc(10*time.Second, stopServer)
	var address struct{ URL string }
	err = json.NewDecoder(stdout).Decode(&address)
	startupTimer.Stop()
	if err != nil {
		return fmt.Errorf("start fixture server: %w", err)
	}
	result := report{
		GoVersion: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH,
		Interval: opts.interval.String(), ChunkDelay: opts.chunkDelay.String(),
		ForceGC: opts.forceGC, WarmupBytes: 1024,
	}
	for _, size := range sizes {
		for trial := 1; trial <= opts.repeats; trial++ {
			workerCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			worker := exec.CommandContext(workerCtx, executable,
				"-mode=worker", "-server-url="+address.URL,
				"-size-bytes="+strconv.FormatInt(size, 10),
				"-interval="+opts.interval.String(), "-force-gc="+strconv.FormatBool(opts.forceGC))
			worker.Stderr = os.Stderr
			output, err := worker.Output()
			cancel()
			if err != nil {
				return fmt.Errorf("measure %d MiB, run %d: %w", size/(1024*1024), trial, err)
			}
			var sample measurement
			if err := json.Unmarshal(output, &sample); err != nil {
				return err
			}
			sample.Run = trial
			result.Measurements = append(result.Measurements, sample)
		}
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}

func serveFixture(ctx context.Context, delay time.Duration) error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	buffer := make([]byte, 32*1024) // Immutable and shared by fixture requests.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /download", func(w http.ResponseWriter, r *http.Request) {
		size, err := strconv.ParseInt(r.URL.Query().Get("bytes"), 10, 64)
		if err != nil || size < 1 || size > 1<<30 {
			http.Error(w, "invalid fixture size", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		var ticks <-chan time.Time
		if delay > 0 {
			ticker := time.NewTicker(delay)
			defer ticker.Stop()
			ticks = ticker.C
		}
		for remaining := size; remaining > 0; {
			if ticks != nil {
				select {
				case <-r.Context().Done():
					return
				case <-ticks:
				}
			}
			n, err := w.Write(buffer[:min(int64(len(buffer)), remaining)])
			if err != nil || n == 0 {
				return
			}
			remaining -= int64(n)
			w.(http.Flusher).Flush()
		}
	})
	if err := json.NewEncoder(os.Stdout).Encode(struct{ URL string }{"http://" + listener.Addr().String()}); err != nil {
		return err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
		return nil
	}
	return err
}

type snapshot struct {
	heap, inuse, live, allocated uint64
}

func readSnapshot(samples []metrics.Sample) snapshot {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	metrics.Read(samples)
	return snapshot{stats.HeapAlloc, stats.HeapInuse, samples[0].Value.Uint64(), stats.TotalAlloc}
}

func measure(parent context.Context, opts options) (measurement, error) {
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "downloader-memory-*")
	if err != nil {
		return measurement{}, err
	}
	defer os.RemoveAll(dir)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // The fixture is always local; do not use proxy settings.
	transport.DialContext = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = 5 * time.Second
	client := &http.Client{Transport: transport}
	defer client.CloseIdleConnections()
	url := func(size int64) string { return opts.serverURL + "/download?bytes=" + strconv.FormatInt(size, 10) }
	if err := download.Download(ctx, client, url(1024), dir, "warmup", 10*time.Second); err != nil {
		return measurement{}, err
	}
	if err := os.Remove(filepath.Join(dir, "warmup")); err != nil {
		return measurement{}, err
	}
	metric := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	runtime.GC()
	baseline := readSnapshot(metric)
	stop := make(chan struct{})
	ready := make(chan struct{})
	finished := make(chan measurement, 1)
	go func() {
		peak := measurement{PeakHeapBytes: baseline.heap, PeakInuseBytes: baseline.inuse, PeakLiveBytes: baseline.live}
		ticker := time.NewTicker(opts.interval)
		defer ticker.Stop()
		sample := func() {
			if opts.forceGC {
				runtime.GC()
			}
			current := readSnapshot(metric)
			peak.PeakHeapBytes = max(peak.PeakHeapBytes, current.heap)
			peak.PeakInuseBytes = max(peak.PeakInuseBytes, current.inuse)
			peak.PeakLiveBytes = max(peak.PeakLiveBytes, current.live)
			peak.Samples++
		}
		close(ready)
		for {
			select {
			case <-ticker.C:
				sample()
			case <-stop:
				sample()
				finished <- peak
				return
			}
		}
	}()
	<-ready
	started := time.Now()
	err = download.Download(ctx, client, url(opts.sizeBytes), dir, "payload", 10*time.Second)
	duration := time.Since(started)
	close(stop)
	result := <-finished
	if err != nil {
		return measurement{}, err
	}
	info, err := os.Stat(filepath.Join(dir, "payload"))
	if err != nil {
		return measurement{}, err
	}
	if info.Size() != opts.sizeBytes {
		return measurement{}, errors.New("measured transfer has an incorrect file size")
	}
	runtime.GC()
	after := readSnapshot(metric)
	runtime.KeepAlive(client) // Retained memory includes the reusable HTTP client.
	result.SizeBytes = opts.sizeBytes
	result.DurationMS = float64(duration) / float64(time.Millisecond)
	result.BaselineHeapBytes = baseline.heap
	result.BaselineLiveBytes = baseline.live
	result.RetainedHeapBytes = after.heap
	result.RetainedLiveBytes = after.live
	result.TotalAllocatedBytes = after.allocated - baseline.allocated
	return result, nil
}
