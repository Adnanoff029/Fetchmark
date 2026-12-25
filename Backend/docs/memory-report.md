# Download memory measurements

This checkpoint measures the existing transfer engine, with its per-read idle timers, in fresh worker processes. The fixture HTTP server runs in another process, so its buffers are excluded from worker heap statistics.

## Method

- Tool: `cmd/memorycheck`; go1.27.1, darwin/arm64.
- File sizes: 1, 16, 32, and 64 MiB; three fresh workers per size for each sampling mode.
- Each worker warms the HTTP client with a 1 KiB transfer, removes that file, and collects garbage before recording its baseline.
- The fixture streams through a reusable 32 KiB buffer, paced at approximately one chunk per millisecond. Pacing makes short transfers observable; these runs are not throughput benchmarks.
- Samples are requested every 5 ms and once after the download returns. Scheduler delays and GC can change the actual interval.
- Normal mode samples `runtime.MemStats.HeapAlloc` and `HeapInuse` without forcing collections during the transfer.
- Forced-GC mode collects garbage before each sample and reads `/gc/heap/live:bytes`, the live objects marked by the previous GC. This is intrusive and changes timing and collection behavior.
- Both modes force a final collection to measure retained heap, verify the completed file size, and remove temporary data afterward. The reusable HTTP client remains alive during the retained-heap measurement.

## Results

Values are medians of three workers, in KiB (1024 bytes). They are absolute process Go heap sizes, including the runtime, HTTP client, and measurement instrumentation; they are not additional buffers allocated by the download alone.

| File size | Baseline heap, normal | Sampled peak HeapAlloc, normal | Retained HeapAlloc after GC, normal | Sampled peak GC-live heap, forced GC |
| --- | ---: | ---: | ---: | ---: |
| 1 MiB | 297.1 | 352.8 | 307.6 | 348.2 |
| 16 MiB | 292.6 | 408.5 | 307.5 | 363.1 |
| 32 MiB | 296.9 | 477.4 | 307.8 | 368.7 |
| 64 MiB | 291.9 | 602.7 | 308.0 | 380.4 |

Across the measured sizes, sampled peak HeapAlloc remained below 1 MiB. The 64 MiB transfer had about 603 KiB sampled peak heap occupancy in normal mode and about 380 KiB sampled peak live heap in the separate forced-GC run. Retained heap in normal mode was approximately 308 KiB for all sizes. These observations support streaming without holding a payload-sized Go heap buffer for the tested workload.

HeapAlloc includes unreachable objects that have not yet been swept. Its increase with file size can include stopped timers awaiting GC; it is not the same measurement as GC-live heap or cumulative allocations.

## Limits

- Sampled peaks are observed lower bounds, not guaranteed high-water marks. Short-lived spikes between samples can be missed.
- The forced-GC live figure describes objects marked in each collection, not an instantaneous census at every point in the transfer.
- This does not measure RSS, native allocations, goroutine stacks outside the Go heap, kernel socket buffers, or filesystem page cache.
- Warm-up excludes cold-start effects. Process/runtime and profiler overhead remain included. Total allocation counters from this tool include instrumentation and should not be compared directly with benchmark B/op.
- Only one active download was measured at a time. The results are empirical evidence for these sizes and settings, not a proof of a fixed bound for arbitrary files or concurrent workloads.
- No platform-dependent memory threshold was added to the ordinary unit tests.

## Reproduce

From `Backend/`, with loopback listeners and child processes permitted:

```sh
go run ./cmd/memorycheck > /tmp/downloader-memory-normal.json
go run ./cmd/memorycheck -force-gc > /tmp/downloader-memory-forced-gc.json
```

Optional controls: `-sizes-mib=1,16,32,64`, `-repeats=3`, `-interval=5ms`, and `-chunk-delay=1ms`. Use `-help` for all options. The server and worker modes are internal helpers. The launcher stops helper processes on interruption or failure; each worker has a safety deadline.

Raw measurements: [normal GC](memory-normal.json) and [forced GC](memory-forced-gc.json).
