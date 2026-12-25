# Go Download Manager — Backend Development Roadmap

This document is the development path for the Go backend. Milestones 0–2 are complete for the tested single-transfer workflow. The engine streams downloads to disk, handles cancellation and stalled reads, and reports progress through synchronized snapshots. Milestone 3 is in progress. The manager queues jobs and limits concurrent downloads, with per-job cancellation and worker shutdown still pending.

The goal is a reliable local download manager that a separate frontend can control. Build correctness and recovery first, then improve throughput and add advanced features.

## New-chat handoff

**Current checkpoint.** Milestones 0–2 are complete. Milestone 3 has synchronized status transitions, a job registry, FIFO claiming, and a scheduler that starts the next queued transfer when a slot opens.

**Working style:** the user is learning Go and generally wants to write the code themselves. Explain one manageable next step, review their changes, and help interpret errors. Implement changes directly when the user explicitly asks to do so.

**Immediate next step.** Give each active transfer its own cancelable context. Keep its cancel function in the manager by job ID, and add cancellation for queued and active jobs. Test that canceling one active job lets the engine clean up its partial file and leaves other transfers running.

Important context to preserve:

- Module: `github.com/Adnanoff029/Downloader`; Go version in `go.mod`: `1.27.1`. Run Go commands from `Backend/`.
- The transfer API is `download.Download(ctx, client, sourceURL, downloadDir, destination, idleTimeout) error`. The destination is relative to the download directory; parent directories must already exist.
- `download.DownloadWithProgress` exposes byte counts and response size. `download.DownloadWithState` takes the source and destination from a `model.DownloadState`, updates it during the transfer, and optionally publishes `model.ProgressSnapshot` values.
- The parent context is supplied by the caller. The engine creates a child with `context.WithCancelCause`, uses it for the request, and checks its cause after copying. An idle timeout cancels the child while leaving the parent active.
- The engine currently removes partial files on failure or cancellation. Retaining/checkpointing them for pause and resume belongs to later milestones.
- `download.Error` exposes `Kind`, `Op`, and a wrapped cause. Use `errors.As` for categories/status details and `errors.Is` for cancellation, idle timeout, and filesystem sentinel errors.
- The running executable exposes only `/healthz`. The scheduler is implemented in `internal/manager` and is exercised by package tests. Wiring it into `cmd/downloader` and exposing download controls are still pending.
- Correctness tests are in `internal/download/*_test.go`. Allocation benchmarks include the local server; `cmd/memorycheck` instead uses isolated processes. Results and limitations are in [docs/memory-report.md](docs/memory-report.md).
- The full `go test -race -count=1 ./...` suite passed after the percentage and ETA changes. After adding the scheduler, `go test -race -count=1 ./internal/manager ./internal/model` and `go vet ./...` passed.

Suggested opening message for the next chat:

> Read Backend/README.md and inspect the current code. The FIFO scheduler is working in `internal/manager`. Guide me through per-job cancellation, one step at a time.

## Current progress and next session

- [x] Milestone 0: configuration, structured logging, health endpoint, and graceful shutdown.
- [x] Milestone 1: stream a single HTTP/HTTPS download into a temporary file, close it, check its known length, and publish without overwriting an existing file.
- [x] Validate source and redirect URLs; keep destinations inside the download directory with `os.Root`, including protection against symlink escapes.
- [x] Create a shared HTTP client in `cmd/downloader/main.go` with configured connection, TLS handshake, and response-header timeouts. It is not yet connected to a manager or download API.
- [x] Tests cover URL/path validation, symlink escapes, successful small and 64 MiB transfers, existing destinations, redirect policies, unknown lengths, HTTP errors, and truncated-response cleanup.
- [x] Test cancellation during an active request and removal of partial files.
- [x] Add a configurable transfer idle timeout and test stalled-transfer cleanup, the specific timeout error, and isolation from the parent context.
- [x] Reject zero or negative transfer idle timeouts in configuration and direct engine calls; keep the transfer timeout independent of the server idle timeout.
- [x] Define and test the destination filename policy, including directory components, control characters, and reserved device names.
- [x] Classify validation, HTTP, network, filesystem, protocol, redirect, cancellation, and timeout failures while preserving underlying causes.
- [x] Test that continued progress allows a transfer to exceed the idle-timeout duration.
- [x] Add allocation benchmarks for 1, 16, 32, and 64 MiB transfers using a reusable 32 KiB server buffer.
- [x] Measure sampled heap occupancy, GC-live heap, and post-GC retained heap in fresh downloader workers with a separate fixture server.
- [x] Milestone 2: define lifecycle states, test valid and invalid transitions, and report byte progress through synchronized snapshots.
- [x] Publish progress snapshots at most once per 250 ms during writes, with a final flush and a five-second rolling speed estimate. Include percentage and ETA when the data supports them.
- [x] Add synchronized status transitions. Tests cover rejected transitions and concurrent claims.
- [x] Add a job registry, FIFO queue, and active transfer limit. Workers release their slots after successful and failed transfers.
- [ ] **Next.** Add per-job cancellation, then stop admission and drain workers on shutdown.

The transfer timeout is distinct from the server's keep-alive timeout. Each response body read has a timer; a blocked read cancels the download's child context with `ErrTransferIdleTimeout`. The parent context remains active. The timer runs while waiting on the network reader, not while writing the received bytes to disk.

`TestDownloadIdleTimeout` sends initial data, stalls, and checks that `errors.Is(err, ErrTransferIdleTimeout)` is true and the download directory is empty. Its longer parent deadline is a test safety limit. The 64 MiB test verifies output size. The memory tool measures heap usage separately.

`TestDownloadContinuesWithProgress` sends and flushes 20 chunks, 100 milliseconds apart. It verifies that a roughly two-second transfer succeeds with a one-second idle timeout, contains all expected bytes, leaves only the completed file, and keeps the parent context active. Its ten-second parent deadline bounds failures; the idle timeout applies to each body read rather than the overall transfer.

The [memory measurement report](docs/memory-report.md) records three fresh workers per file size and sampling mode. At 64 MiB, median sampled peak heap occupancy was about 603 KiB under normal GC; the separate forced-GC run observed about 380 KiB sampled peak live heap. Retained heap under normal GC was approximately 308 KiB across all four sizes. These are process Go heap observations for the tested workload, not RSS measurements or guaranteed peak bounds.

Resume work in this order:

1. Add per-job contexts and cancellation. Cover cancellation of queued and active jobs, cleanup, and cancellation isolation.
2. Add manager shutdown. Stop admitting jobs, cancel active transfers, and wait for cleanup and final status updates.
3. Wire the manager into `cmd/downloader` with the configured client, `MaxActive`, download directory, and transfer idle timeout. Durable metadata and restart recovery are covered in Milestone 5.

## Run the backend (Milestone 0)

Use Go 1.27.1 or later, as declared in `go.mod`. The module is already initialized as `github.com/Adnanoff029/Downloader`; do not run `go mod init` again.

```sh
cd Backend
go run ./cmd/downloader
```

The server listens at `127.0.0.1:8080`. Check it from another terminal:

```sh
curl http://127.0.0.1:8080/healthz
# {"status":"ok"}
```

Press Ctrl+C to shut down gracefully. JSON logs go to stderr and include resolved configuration at startup. SIGTERM also triggers graceful shutdown. Invalid configuration, directory errors, and occupied ports cause a nonzero exit.

Configuration uses command-line flags; run `go run ./cmd/downloader -help` for all options.

| Flag | Default | Purpose |
| --- | --- | --- |
| `-listen` | `127.0.0.1:8080` | Loopback IP and port; `[::1]:8080` also works |
| `-download-dir` | `./downloads` | Download output directory |
| `-metadata-dir` | `./.downloader` | Backend metadata directory |
| `-max-active` | `3` | Active-download limit for the future manager |
| `-connect-timeout` | `10s` | Outbound connection timeout |
| `-tls-handshake-timeout` | `10s` | Outbound TLS timeout |
| `-response-header-timeout` | `30s` | Outbound response-header timeout |
| `-transfer-idle-timeout` | `30s` | Maximum blocking time for each download body read |
| `-read-header-timeout` | `5s` | Incoming HTTP header timeout |
| `-idle-timeout` | `1m` | Incoming keep-alive idle timeout |
| `-shutdown-timeout` | `10s` | Maximum time to drain active requests |

Relative paths resolve from the process working directory. Startup creates missing data directories with private permissions and checks writability; it preserves permissions on existing directories. The two directories must be different. All timeouts and the active-download limit must be positive. Public listen addresses and hostnames are rejected; use an explicit loopback IP. Port `0` chooses an available port, reported in the startup log.

Example with custom settings:

```sh
go run ./cmd/downloader -listen 127.0.0.1:9090 -download-dir ./downloads -max-active 5
```

Only `/healthz` is available through the running server. The transfer function exists in `internal/download` and is exercised by tests; the executable does not yet start downloads. Queue enforcement, persistent metadata, and frontend control routes will be added in later milestones.

## 1. Scope and first release

The first release should support:

- Downloading files over HTTP and HTTPS.
- Adding, listing, inspecting, pausing, resuming, and canceling downloads.
- A queue with a configurable limit on active downloads.
- Progress reporting, transfer speed, and estimated time remaining.
- Persistent download metadata and recovery after a restart.
- Safe filenames, temporary files, and clear error messages.
- A local API for the frontend.

Defer torrents, FTP, browser extensions, scheduled downloads, cloud synchronization, and media extraction until the core is stable. Parallel range downloading is a later milestone rather than a requirement for the first working version.

Assume a single local user and a backend bound to loopback. Serving remote users requires a separate authentication, authorization, and deployment design.

## 2. Suggested project structure

Start small and introduce packages as their milestones require them:

```text
Backend/
├── README.md
├── go.mod
├── cmd/
│   ├── downloader/
│   │   └── main.go          # Composition, configuration, startup, shutdown
│   └── memorycheck/
│       └── main.go          # Isolated diagnostic heap measurements
├── docs/                    # Memory report and raw measurement data
├── internal/
│   ├── api/                 # HTTP routes, validation, response types, events
│   ├── config/              # Configuration loading and validation
│   ├── download/            # Transfer engine, HTTP handling, resume logic
│   ├── manager/             # Queue, state transitions, worker coordination
│   ├── model/               # Download state and shared domain types
│   └── store/               # Persistence and recovery
└── testdata/                # Small deterministic test fixtures
```

Keep `main.go` focused on wiring components together. The transfer engine should not depend on HTTP API handlers, and the manager should own lifecycle decisions. Use small interfaces at boundaries that need substitution, such as storage and the transfer runner; avoid creating an abstraction for every type.

## 3. Milestone 0 — Initialize the project (complete)

1. Install Go 1.27.1 or later and Git.
2. The backend module is initialized as `github.com/Adnanoff029/Downloader`. From the repository root, start it with:

   ```sh
   cd Backend
   go run ./cmd/downloader
   ```

3. `cmd/downloader/main.go` loads configuration for the listen address, download directory, metadata directory, active-download limit, and HTTP timeouts.
4. Startup validates configuration and directory writability, failing with actionable errors.
5. Structured logs use `log/slog`. Interrupt/termination signals trigger graceful HTTP shutdown through `context`.

Prefer the standard library initially: `net/http`, `context`, `io`, `os`, `path/filepath`, `encoding/json`, `sync`, and `testing` cover the first milestones.

**Complete when:** the application starts, reports its configuration without secrets, and exits cleanly on interruption.

## 4. Milestone 1 — Download one file reliably (complete)

Implement a transfer function independently of the API and queue.

The current engine in `internal/download` uses this signature:

```go
err := download.Download(ctx, client, sourceURL, cfg.DownloadDir, "files/report.pdf", cfg.TransferIdleTimeout)
```

The destination is relative to the configured download directory; that directory and any parent subdirectories must already exist. Absolute paths and paths escaping the directory are rejected. File operations use `os.Root` to prevent symlink traversal outside the directory, and publication never replaces an existing destination. HTTP/HTTPS URL validation also applies to redirects, preserving the supplied client's redirect policy or the default ten-request limit.

Destination validation lives in `internal/download/destination.go` and runs before opening directories or sending requests. It applies these rules on every supported desktop OS:

| Input | Policy |
| --- | --- |
| Relative subdirectories | Allowed when each component is valid and the directories already exist |
| Unicode, spaces within a name, dotfiles, multiple extensions | Allowed; the supplied spelling is preserved |
| Invalid UTF-8 or Unicode control characters | Rejected in any component |
| Absolute paths, empty components, `.` or `..` components | Rejected, including paths that could be cleaned into a valid path |
| `< > : " \| ? *` | Rejected, including colons used for Windows drive paths or alternate data streams |
| A component ending in a space or period | Rejected |
| Device names such as `CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`, `CONIN$`, `CONOUT$` | Rejected without regard to case, including extensions and directory components |
| `COM`/`LPT` with superscript `¹`, `²`, or `³` | Rejected as device-name aliases |
| Directory separators | Forward slash is supported everywhere; native backslashes are also accepted on Windows and rejected on Unix |

Reserved basenames cannot be disguised with spaces before an extension, such as `NUL .txt`. These device-name, character, and trailing-character restrictions follow a conservative policy based on [Windows filename conventions](https://learn.microsoft.com/en-us/windows/win32/fileio/naming-a-file), applied on all platforms so a name accepted on one OS is not a device name on another.

Validation rejects invalid input instead of silently sanitizing, cleaning, or renaming it. The caller still supplies the filename; deriving it from the URL or `Content-Disposition` is not implemented. Filesystem-specific path-length limits and existing name collisions are handled by the filesystem operations. `os.Root` remains necessary because filename validation alone does not protect against symlinks.

The engine streams through `io.Copy` into an exclusively created partial file and checks copy errors, close errors, and the expected length before publication. A hard link publishes the completed file without replacing an existing name; filesystems without hard-link support return an error. Deferred cleanup removes the partial filename on success or failure. Retaining partial files for resume is planned for Milestone 4.

Cancellation flows from the caller's context to a per-download child context. The HTTP request uses that child; the idle reader can cancel it with a specific cause while leaving the caller's context active. The engine reads `context.Cause(downloadCtx)` after copying and closing the partial file, so the timeout cause remains discoverable:

```go
switch {
case errors.Is(err, download.ErrTransferIdleTimeout):
    // A response body read stalled for the configured duration.
case errors.Is(err, context.Canceled):
    // The caller canceled the transfer.
case errors.Is(err, context.DeadlineExceeded):
    // The caller's context deadline expired.
case err != nil:
    // Inspect or report another transfer failure.
}
```

The idle timer starts for each body read and stops when that read returns. Connection setup, TLS negotiation, and waiting for response headers use the separate transport timeouts. No short whole-download timeout is set on the shared client. The executable currently creates that client for future integration; calling the engine still requires supplying a client explicitly.

Active-request cancellation, 64 MiB output size, unknown-length responses, non-200 responses, stalled-transfer cleanup, healthy progress beyond the idle-timeout duration, filename validation, and error classification are covered by tests. Isolated measurements provide sampled heap evidence for 1, 16, 32, and 64 MiB transfers; see the report for methodology and limits. The configured client exists in `run` but will be passed to the manager when that component is introduced. The transfer timeout must be positive; callers can identify a stalled transfer with `errors.Is(err, download.ErrTransferIdleTimeout)`.

### Handling download errors

`internal/download/errors.go` defines `download.Error`, which exposes `Kind`, `Op`, and the wrapped `Err`. Use `errors.As` to inspect the first categorized error, and use `errors.Is` or another `errors.As` call for its original cause. Error messages are for people and are not the classification API.

| Kind | Meaning |
| --- | --- |
| `KindValidation` | Invalid URL, destination, timeout, or required argument; also an invalid redirect URL |
| `KindHTTP` | A response status other than `200 OK`; inspect `*download.HTTPStatusError` for `StatusCode` |
| `KindNetwork` | Request transport or response body read failure |
| `KindFilesystem` | Opening directories, creating/writing/closing a partial file, or publishing failed |
| `KindProtocol` | A truncated response body or a copied size that differs from the declared size |
| `KindRedirect` | Redirect limit exceeded or a custom redirect policy rejected the request |
| `KindCanceled` | Caller cancellation, including a custom cancellation cause |
| `KindTimeout` | Transfer idle timeout, caller deadline expiration, or a transport error reporting a timeout |

```go
var transferErr *download.Error
if errors.As(err, &transferErr) {
    switch transferErr.Kind {
    case download.KindFilesystem:
        if errors.Is(err, os.ErrExist) {
            // Choose another destination; the existing file was preserved.
        }
    case download.KindHTTP:
        var statusErr *download.HTTPStatusError
        if errors.As(err, &statusErr) {
            // Inspect statusErr.StatusCode, such as 404 or 503.
        }
    case download.KindTimeout:
        if errors.Is(err, download.ErrTransferIdleTimeout) {
            // The response body stalled.
        }
    }
}
```

`*url.Error`, `net.Error`, `*os.PathError`, and sentinel causes such as `os.ErrExist` remain discoverable. Completed copies with a size mismatch expose `*download.SizeMismatchError` with `Expected` and `Received`; shorter bodies also match `io.ErrUnexpectedEOF`. Cancellation preserves custom causes and the standard context error. An idle timeout can consequently also match `context.Canceled`; inspect `KindTimeout` or `ErrTransferIdleTimeout` first when distinguishing it from user cancellation.

Source reads and destination writes are classified separately around `io.Copy`. If copying and closing both fail, both errors are preserved with `errors.Join`; the copy/cancellation error appears first. If the request context is canceled during transfer, its cancellation/timeout category takes precedence while retaining the transfer error. A custom redirect policy's `http.ErrUseLastResponse` is passed through unchanged, allowing the engine to inspect the returned response status.

- Accept a source URL, destination, and `context.Context`.
- Allow only HTTP and HTTPS URLs with a valid host.
- Use a shared, configured HTTP client and transport with connection, TLS handshake, and response-header timeouts. Do not impose a short whole-request timeout on large downloads; use cancellation and an idle-transfer watchdog.
- Check the response status before writing the body. Initially accept `200 OK` for a full download and return useful errors for other statuses.
- Stream data to disk using a bounded buffer; never load an entire file into memory.
- Write to a job-specific partial file in the destination directory. Close and verify it before publishing the final file.
- Use exclusive file creation/reservation to avoid overwriting existing files. Finalization must also enforce the no-overwrite policy; a rename alone is not sufficient on every platform.
- Track bytes successfully written. If a known length does not match, keep the transfer incomplete.
- Return cancellation, network, protocol, and disk errors distinctly.

Treat URL paths and `Content-Disposition` filenames as untrusted suggestions. Strip path components and control characters, reject invalid names, handle platform-reserved names, and ensure the resolved destination stays inside the configured download directory. Account for symlinks and existing files, not just string path prefixes.

**Complete when:** a small file and a large file download correctly with bounded memory, cancellation stops promptly, and failed transfers are never exposed as completed files.

## 5. Milestone 2 — Model state and report progress (complete)

- `model.Download` records the job ID, source, destination, status, byte counts, and timestamps. Its `TotalBytes` pointer distinguishes an unknown size (`nil`) from a known empty file (zero).
- `model.Status.CanTransitionTo` validates lifecycle transitions. Tests cover every pair of defined statuses, plus empty and unknown values.
- `model.DownloadState` synchronizes progress updates and snapshot reads. Each snapshot has its own copy of the total size.
- `download.DownloadWithProgress` reports response size and cumulative bytes written. `download.DownloadWithState` stores those updates and optionally publishes snapshots immediately before copying, at most once per 250 ms during copying, and once after the transfer ends. Use the returned error to determine the transfer outcome.
- Published snapshots report speed over a five-second sample window. Percentage requires a known positive total. ETA also requires a positive available speed and a downloaded count no greater than the total.

The supported lifecycle transitions are:

```text
queued -> downloading -> completed
                    -> pausing -> paused -> queued
                    -> retry_wait -> queued
                    -> failed
queued / downloading / pausing / paused / retry_wait / failed -> canceled
failed -> queued (explicit retry)
```

The manager currently applies the queued, downloading, completed, and failed transitions. Later work introduces cancellation, pause checkpoints, remote validators, and retry metadata.

Run these checks from `Backend/`:

```sh
go test -race -count=1 ./...
go test -race -v -run '^(TestDownloadWithProgress|TestDownloadWithStatePublishesFinalSnapshot|TestProgressReporter.*)$' ./internal/download ./internal/model
```

Tests verify concurrent snapshot reads, unknown and zero-size responses, allowed lifecycle transitions, notification timing, speed, percentage, and ETA.

## 6. Milestone 3 — Queue and bounded concurrency (in progress)

- [x] `Manager.Enqueue` rejects duplicate IDs and adds jobs to the FIFO queue. `claimNext` transitions the oldest queued job to `downloading` and reserves a slot under the manager lock.
- [x] The scheduler runs after an enqueue and after each worker finishes. Workers call `DownloadWithState` outside the manager lock, record `completed` or `failed`, and release their slots.
- [ ] Use a context per active job. Remove a canceled queued job from the pending queue. Let the transfer engine clean up partial files for active jobs and retain the canceled record.
- [ ] Stop admitting work on shutdown, cancel active workers, and wait for cleanup and final status updates. Save consistent metadata when persistence is added in Milestone 5.

The current limit applies to active files. Per-file connection limits and repeated resume requests belong to the later resume and parallel-download work. Keep network requests, disk operations, and event delivery outside the manager lock.

**Complete when:** adding more jobs than the active limit leaves excess jobs queued, canceling one does not affect others, and shutdown leaves no running workers.

## 7. Milestone 4 — Safe pause and resume

Pause should retain partial data. Resume must verify that the server is still serving the same representation.

1. Request identity content encoding and disable automatic decompression for resumable transfers so byte offsets match stored bytes.
2. Record the remote size and validators from actual responses. A `HEAD` request can help, but servers may reject it or provide incomplete metadata; it must not be required for a successful download.
3. When resuming from offset `N`, send `Range: bytes=N-` and `If-Range` with a strong ETag, or a usable Last-Modified validator. A weak ETag is unsuitable for `If-Range`.
4. Append only after receiving `206 Partial Content` and validating `Content-Range`: the start must equal `N`, the range and total must be consistent, and the returned byte count must match the declared interval.
5. If the server returns `200`, it ignored the range or the resource changed. Restart safely from byte zero; never append that body to existing data.
6. Handle `416 Range Not Satisfiable` by reconciling local length, remote length, and validators. Do not mark the file complete from the status code alone.
7. If identity cannot be established, choose the conservative policy: restart the download. Document this behavior in the frontend.

Do not trust `Accept-Ranges` alone as proof of range support. Persist checkpoints only after the associated data is safely written, and reconcile checkpoint offsets against the actual partial file on recovery.

**Complete when:** resume succeeds against a range-capable test server and safely restarts when the server ignores ranges, changes content, or returns malformed range headers.

## 8. Milestone 5 — Persistence and restart recovery

For an initial single-process implementation, a versioned JSON snapshot is sufficient. Store it outside the output files and serialize writes through one owner. If scale or transactional updates later justify a database, replace the store implementation behind a small interface.

- Save job identity, state, validators, paths, byte checkpoints, and retry metadata.
- Write snapshots to a temporary file in the same directory, flush and close, then replace the old snapshot. Account for platform-specific replacement and directory-sync behavior when defining crash durability.
- Checkpoint periodically and at lifecycle transitions rather than on every buffer write.
- On startup, validate the schema and reconcile metadata with partial and final files.
- Restore previously active jobs as paused/recoverable; do not blindly trust saved `downloading` state.
- Handle missing partial files, truncated files, corrupt metadata, and orphaned partial files explicitly.
- Make finalization recoverable if a crash occurs between publishing the file and marking its record complete.
- Prevent two backend processes from modifying the same metadata store and partial files.

**Complete when:** stopping and restarting the process preserves queued/paused jobs and never silently loses or duplicates completed data. Include crash-recovery tests around checkpointing and finalization.

## 9. Milestone 6 — Expose a frontend API

Use `net/http` to expose a versioned JSON API. Implement handlers after the manager works independently.

| Method | Route | Behavior |
| --- | --- | --- |
| GET | `/healthz` | Report process readiness |
| POST | `/api/v1/downloads` | Validate and enqueue a URL; return `201` with its record |
| GET | `/api/v1/downloads` | List records with pagination/filtering |
| GET | `/api/v1/downloads/{id}` | Return a download snapshot |
| POST | `/api/v1/downloads/{id}/pause` | Request pause |
| POST | `/api/v1/downloads/{id}/resume` | Queue a paused download |
| POST | `/api/v1/downloads/{id}/cancel` | Stop work and clean up partial data |
| POST | `/api/v1/downloads/{id}/retry` | Queue a failed download |
| DELETE | `/api/v1/downloads/{id}` | Remove an inactive record; retain the completed file |
| GET | `/api/v1/events` | Stream progress and lifecycle events using SSE |

Return `202` for accepted asynchronous transitions, `404` for unknown IDs, `409` for invalid state transitions, and `400` for invalid input. Document idempotent responses for repeated actions. Use a stable error shape such as `{"error":{"code":"invalid_url","message":"An HTTP or HTTPS URL is required"}}`.

Limit request bodies, validate fields, and set server timeouts appropriately. Allow long-lived SSE connections without a short global write timeout; use heartbeats and bounded subscriber queues. Slow or disconnected clients must not block download workers. On reconnect, clients should fetch a fresh snapshot unless event replay is explicitly implemented.

Keep the service on loopback, require a per-session API token for control and event access, validate request origins, and allow only explicitly configured frontend origins through CORS. Loopback binding alone does not prevent requests from malicious websites. Avoid tokens in query strings; the frontend can consume SSE through authenticated streaming `fetch`.

**Complete when:** the frontend can control jobs and observe progress, with documented request/response examples and tests for validation, errors, authentication, and state conflicts.

## 10. Milestone 7 — Retries, integrity, and resource limits

- Retry transient transport failures and selected server responses with bounded exponential backoff and jitter.
- Honor valid `Retry-After` values within configured limits. Do not automatically retry permanent input, permission, or disk-space errors.
- Reuse safe resume rules for retries and make backoff interruptible by pause/cancel/shutdown.
- Add total and per-host connection limits, queue limits, buffer limits, and an idle-transfer timeout.
- Handle unavailable disk-space information and out-of-space write failures. A free-space precheck cannot guarantee success.
- Optionally accept an expected SHA-256 digest from a trusted source and verify the finished file before publishing it. A locally computed checksum alone does not prove authenticity.
- Redact URL query secrets, authorization headers, and cookies from logs, errors, and frontend events. Protect persisted URLs with restrictive file permissions.
- Revalidate redirect targets and enforce a redirect limit. For a local desktop app, explicitly decide whether private-network downloads are allowed; a remotely accessible service needs strict destination restrictions and network-level protections against SSRF.

**Complete when:** retries terminate predictably, resource usage stays bounded under load, and corruption is detected when an expected digest is supplied.

## 11. Milestone 8 — Optional parallel range downloads

Only begin this milestone after single-stream resume and recovery are reliable.

- Require a known size, demonstrated range support, and a stable representation validator.
- Divide the file into non-overlapping byte intervals and use a small configurable connection limit.
- Validate every response's status, `Content-Range`, validator, and byte count.
- Write disjoint ranges with `WriteAt`, or use separate chunk files with a verified assembly step.
- Persist completed intervals; file size alone cannot prove all chunks are present, especially after preallocation.
- When a worker detects changed content or ignored ranges, cancel and join all chunk workers before safely restarting as a single stream.
- Verify full coverage and optional checksum before final publication.

**Complete when:** out-of-order chunks assemble correctly, interrupted chunks recover, and integration tests detect missing, duplicate, overlapping, and invalid ranges. Benchmark against single-stream transfers before enabling this by default.

## 12. Testing and release checks

Use deterministic local servers through `net/http/httptest`; ordinary tests should not depend on public download URLs.

Run these commands from `Backend/`, where `go.mod` is located:

```sh
# Run the download tests and show each test name and any t.Log output.
go test -v ./internal/download

# Run only the truncated-response test, without cached results.
go test -count=1 -v -run '^TestDownloadTruncatedResponse$' ./internal/download

# Check cancellation and stalled-transfer handling.
go test -v -run '^TestDownload(Cancellation|IdleTimeout|ContinuesWithProgress|RejectsInvalidIdleTimeout)$' ./internal/download

# Run every backend package with the race detector.
go test -race ./...
```

`go test` runs tests in the current package; `go test ./...` includes its subpackages. There are no Go files directly in `internal/`, so from there use `go test ./...` or `go test ./download` rather than plain `go test`.

Tests live in `*_test.go` files and use functions such as `func TestDownloadCancellation(t *testing.T)`. `t.Fatal` fails and stops the current test. For an expected failure, assert that the returned error is present (`if err == nil { t.Fatal(...) }`). Directories created with `t.TempDir()` are automatically removed after each test; successful test downloads will not remain on disk afterward. The truncated-response test should leave no output even before that automatic cleanup.

The transfer integration tests use temporary loopback listeners to exercise the real transfer function. Run them in an environment that permits local listeners. The manager tests use a controlled HTTP transport to verify FIFO scheduling and that successful and failed transfers both release their slots. Run the manager and model checks with `go test -race -count=1 ./internal/manager ./internal/model`.

Current transfer tests include:

| Test | What it checks |
| --- | --- |
| `TestDownloadCancellation` | Caller cancellation returns a recognizable error and leaves no partial output |
| `TestDownloadIdleTimeout` | A stalled body read returns the timeout cause, cleans up, and leaves the parent active |
| `TestDownloadContinuesWithProgress` | A roughly two-second transfer succeeds with a one-second idle timeout while data keeps arriving |
| `TestDownloadRejectsInvalidIdleTimeout` | Direct calls reject non-positive timeouts before sending a request |
| `TestDownloadTruncatedResponse` | An incomplete known-length body returns an error and is not published |
| `TestDownloadRejectsHTTPError` | An HTTP 404 response is not saved as a downloaded file |
| `TestDownloadUnknownLength` | A response without a known length is saved with the expected contents |
| `TestDownloadLargeFile` | A streamed 64 MiB response produces a file of the expected size |

Additional tests cover URL validation, path validation, symlink escapes, existing destinations, small successful transfers, redirect validation, and custom/default redirect policies. Config tests cover the transfer timeout's default, override, independence from server idle timeout, and rejection of zero or negative values.

`internal/download/destination_test.go` checks accepted Unicode/space-containing names, invalid path components, control characters, reserved names with case/extension variations, and rejection before network access. An integration test confirms that a valid nested Unicode destination is written successfully. The existing symlink and no-overwrite tests continue to cover filesystem containment and publication behavior.

`internal/download/errors_test.go` verifies error categories and preservation of typed/sentinel causes. Cases include invalid arguments, HTTP status details, DNS failures, transport timeouts, filesystem errors, response-read versus file-write failures, short writes, size mismatches, custom cancellation, caller deadlines, and `http.ErrUseLastResponse`. Existing transfer tests also assert the categories for real truncated responses, active cancellation, idle timeouts, redirects, and existing destinations.

Allocation benchmarks live in `internal/download/download_bench_test.go`. Run them from `Backend/`:

```sh
go test -run '^$' -bench '^BenchmarkDownload$' -benchmem -benchtime=3x -count=3 ./internal/download
```

The benchmark's `MB` labels currently represent MiB (multiples of 1024 × 1024 bytes). `B/op` is total allocated bytes per download/cleanup operation, and `allocs/op` is its heap allocation count. Both include the local server because it runs in the same process. The server streams through a reusable 32 KiB buffer rather than allocating the whole payload. Per-read timer allocations can still increase with file size; these cumulative measurements must not be interpreted as peak memory or proof that memory usage is bounded.

For isolated heap measurements, run the diagnostic tool without the race detector:

```sh
go run ./cmd/memorycheck > /tmp/downloader-memory-normal.json
go run ./cmd/memorycheck -force-gc > /tmp/downloader-memory-forced-gc.json
```

The tool uses a separate fixture process and a fresh worker for each size/repeat, warms the client, samples at 5 ms intervals, verifies the file size, and cleans up its files and child processes. Normal mode reports sampled heap occupancy; `-force-gc` collects before each sample to observe GC-live heap. Both report post-GC retained heap. Pacing and instrumentation affect runtime, so these runs are memory diagnostics rather than throughput benchmarks. [Recorded results and limitations](docs/memory-report.md) include the raw JSON data. Samples can miss short spikes and exclude non-Go-heap memory; concurrency and other platforms require separate measurement.

| Area | Essential cases |
| --- | --- |
| Basic transfer | Empty file, known/unknown length, redirects, slow body, truncated body |
| Resume | Valid ranges, ignored ranges, changed validators, malformed `206`, `416` |
| Lifecycle | Queue limits, duplicate actions, pause/cancel/completion races, shutdown |
| Persistence | Restart, corrupt snapshot, missing partial file, interrupted finalization |
| Filesystem | Name collisions, traversal attempts, symlinks, permission errors, failed writes |
| API | Invalid input, unauthorized requests, wrong origin, missing ID, state conflict, slow SSE client |
| Performance | Large streamed file, bounded memory, worker limits, many progress subscribers |

After the corresponding Go files exist, run from `Backend/`:

```sh
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
go build ./cmd/downloader
go run ./cmd/downloader
```

The race detector requires a supported platform and toolchain. Add formatting, vet, tests, and build checks to CI; run race checks on a supported runner. Test filesystem behavior and builds on each operating system you intend to support.

Before a release, document configuration, API examples, data locations, cleanup behavior, recovery limitations, and how the frontend starts and authenticates with the backend. Include manual checks for a large download, process restart, network interruption, and graceful shutdown.

## 13. Recommended implementation order

1. **Foundation:** module, configuration, logging, graceful shutdown.
2. **Working prototype:** one streamed download with safe temporary files.
3. **Download management:** state model, progress, queue, cancellation.
4. **Reliability:** validated resume, durable metadata, restart recovery.
5. **Frontend integration:** authenticated local API, events, error contract.
6. **Release hardening:** retry policy, integrity checks, resource limits, CI, platform checks.
7. **Performance enhancements:** measured parallel downloading and bandwidth controls.

Finish each milestone's completion criteria before taking on the next. The first useful vertical slice is: submit a URL, see progress, cancel it, and download a verified complete file successfully.
