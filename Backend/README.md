# Go Download Manager — Backend Development Roadmap

Milestones 0–8 are complete. The engine streams downloads to disk and reports synchronized progress. The manager schedules jobs in FIFO order, limits concurrent transfers, supports cancellation and pause/resume, and persists jobs for restart recovery. Clients can control downloads, remove finished records, and stream progress and lifecycle events through the authenticated loopback API.

The goal is a reliable local download manager that a separate frontend can control. Build correctness and recovery first, then improve throughput and add advanced features.

## New-chat handoff

**Current checkpoint.** Authenticated submission, lookup, and the SSE stream are verified against the running backend. API tests cover download listing with status filtering and pagination, plus pause, resume, cancel, retry, and record deletion. `cmd/downloader` holds exclusive ownership of its data directories through startup recovery, scheduling, and worker shutdown. The persistent manager loads and saves `jobs.json` in the configured metadata directory.

**Working style:** the user is learning Go and generally wants to write the code themselves. Explain one manageable next step, review their changes, and help interpret errors. Implement changes directly when the user explicitly asks to do so.

**Immediate next step.** Review the [release checks](#12-testing-and-release-checks) for the intended platforms. Parallel downloads are opt-in through `-parallel-workers`.

Important context to preserve:

- Module: `github.com/Adnanoff029/Downloader`; Go version in `go.mod`: `1.27.1`. Run Go commands from `Backend/`.
- The transfer API is `download.Download(ctx, client, sourceURL, downloadDir, destination, idleTimeout) error`. The destination is relative to the download directory; parent directories must already exist.
- `download.DownloadWithProgress` exposes byte counts and response size. `download.DownloadWithState` takes the source and destination from a `model.DownloadState`, updates it during the transfer, and optionally publishes `model.ProgressSnapshot` values.
- The parent context is supplied by the caller. The engine creates a child with `context.WithCancelCause`, uses it for the request, and checks its cause after copying. An idle timeout cancels the child while leaving the parent active.
- A paused job keeps a checkpoint with a relative partial path, bytes written, the remote size when known, the final response URL, and a validator when available. The checkpoint can represent a pause before any file exists.
- `download.Error` exposes `Kind`, `Op`, and a wrapped cause. Use `errors.As` for categories/status details and `errors.Is` for cancellation, idle timeout, and filesystem sentinel errors.
- Route registration lives in `internal/api/routes.go`. Endpoint implementations are in `internal/api/handlers/`. The API uses the manager for enqueueing and snapshots and shares the transfer engine's URL and destination validators.
- `internal/manager/events.go` delivers progress and lifecycle events to subscribers. `internal/api/handlers/get_events.go` converts them to public SSE messages. The stream omits source URLs and checkpoint details.
- Correctness tests are in `internal/download/*_test.go`. Allocation benchmarks include the local server; `cmd/memorycheck` instead uses isolated processes. Results and limitations are in [docs/memory-report.md](docs/memory-report.md).
- The full `go test -race -count=1 ./...` suite covers the transfer workflow, lifecycle persistence, and recovery after a worker process is forcibly stopped.

Suggested opening message for the next chat:

> Read Backend/README.md and inspect the current code. Milestone 8 is complete. Guide me through the release checks.

## Current progress and next session

- [x] Milestone 0: configuration, structured logging, health endpoint, and graceful shutdown.
- [x] Milestone 1: stream a single HTTP/HTTPS download into a temporary file, close it, check its known length, and publish without overwriting an existing file.
- [x] Validate source and redirect URLs; keep destinations inside the download directory with `os.Root`, including protection against symlink escapes.
- [x] Create a shared HTTP client in `cmd/downloader/main.go` with configured connection, TLS handshake, and response-header timeouts.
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
- [x] Cancel queued and active jobs, verify partial-file cleanup, and keep unrelated transfers running.
- [x] Stop admission and drain active workers on shutdown. Wire the manager into the executable and verify the full backend race suite.
- [x] Milestone 4 — pause active jobs, resume them through the FIFO queue, validate partial responses, and restart safely from byte zero when needed.
- [x] Load and save version 1 job snapshots, validate job records and FIFO order, restore paused and interrupted jobs, and save lifecycle changes.
- [x] Save periodic checkpoints for full and ranged responses. Restore the original saved offset before truncating a rejected range.
- [x] Recover partials with extra bytes by trimming to the saved offset after validating the range response and checking the final destination.
- [x] Pause active downloads during persistent-manager shutdown and save their synced checkpoints.
- [x] Start restored queued jobs automatically in FIFO order once the HTTP listener binds.
- [x] Recover interrupted publication using a saved partial path and verified size. Save completion before removing the partial name.
- [x] Lock overlapping data directories, report and preserve orphan candidates, and verify checkpoint and publication recovery after forced process exit.
- [x] Milestone 5 — persistence and restart recovery.
- [x] Register the API routes in one place and expose authenticated download lookup.
- [x] Validate and enqueue downloads through the authenticated JSON API.
- [x] Add download listing with filtering and pagination.
- [x] Expose the manager's pause operation through the API.
- [x] Expose the manager's resume operation through the API.
- [x] Expose the manager's cancel operation through the API.
- [x] Add a manager operation and API endpoint to retry a failed job.
- [x] Add a manager operation and API endpoint to remove an inactive job record.
- [x] Stream progress and lifecycle events through the authenticated SSE endpoint.
- [x] Classify retryable failures and schedule bounded retries with jitter and `Retry-After`.
- [x] Persist retry counts and deadlines, resume saved partials, and interrupt retry waits on pause, cancel, or shutdown.
- [x] Limit outbound HTTP connections per host and test that a third HTTP/1.1 request waits for a free connection.
- [x] Limit the number of queued jobs and return HTTP 503 when the queue is full.
- [x] Check available disk space for known-size transfers and handle disk-full write failures.
- [x] Limit total outbound connections across hosts and test idle connection reuse under pressure.
- [x] Limit transfer reads to 32 KiB and use a one-byte probe to detect oversized resume responses.
- [x] Verify an optional expected SHA-256 digest before publication and during recovery.
- [x] Keep request credentials out of errors, logs, and frontend events and restrict access to snapshots.
- [x] Limit redirect chains to 10 requests, validate rewritten targets, and configure private-network access.
- [x] Probe for range support, validate worker responses, and assemble disjoint ranges in a shared partial file.
- [x] Save completed intervals, resume missing ranges after restart, and fall back to a fresh stream when the validator changes.
- [x] Verify that missing, duplicate, overlapping, and invalid ranges cannot produce a corrupt final file in the integration tests.
- [x] Compare single-stream and parallel throughput with local unpaced and per-request paced servers.
- [x] Milestone 8 — optional parallel range downloads.

The transfer timeout is distinct from the server's keep-alive timeout. Each response body read has a timer; a blocked read cancels the download's child context with `ErrTransferIdleTimeout`. The parent context remains active. The timer runs while waiting on the network reader, not while writing the received bytes to disk.

`TestDownloadIdleTimeout` sends initial data, stalls, and checks that `errors.Is(err, ErrTransferIdleTimeout)` is true and the download directory is empty. Its longer parent deadline is a test safety limit. The 64 MiB test verifies output size. The memory tool measures heap usage separately.

`TestDownloadContinuesWithProgress` sends and flushes 20 chunks, 100 milliseconds apart. It verifies that a roughly two-second transfer succeeds with a one-second idle timeout, contains all expected bytes, leaves only the completed file, and keeps the parent context active. Its ten-second parent deadline bounds failures; the idle timeout applies to each body read rather than the overall transfer.

The [memory measurement report](docs/memory-report.md) records three fresh workers per file size and sampling mode. At 64 MiB, median sampled peak heap occupancy was about 603 KiB under normal GC; the separate forced-GC run observed about 380 KiB sampled peak live heap. Retained heap under normal GC was approximately 308 KiB across all four sizes. These are process Go heap observations for the tested workload, not RSS measurements or guaranteed peak bounds.

## Run the backend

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
| `-frontend-origin` | Empty | Exact allowed browser origin, including scheme and port if present |
| `-allow-private-network` | `true` | Allow localhost and private-network downloads. Set to `false` for direct public-only connections. |
| `-download-dir` | `./downloads` | Download output directory |
| `-metadata-dir` | `./.downloader` | Backend metadata directory |
| `-max-active` | `3` | Maximum number of active downloads |
| `-max-queued` | `100` | Maximum number of jobs waiting in the FIFO queue |
| `-max-conns` | `8` | Maximum outbound HTTP connections across all hosts, including connections being opened, in use, or idle |
| `-max-conns-per-host` | `2` | Maximum outbound HTTP connections per host, including connections being opened, in use, or idle |
| `-parallel-workers` | `1` | Maximum range workers per download, from 1 to 16. Values above 1 enable the range probe. Connection limits still apply. |
| `-max-retries` | `3` | Automatic retries per download. Use `0` to disable them. |
| `-retry-initial-delay` | `1s` | Initial backoff before jitter |
| `-retry-max-delay` | `30s` | Maximum delay, including `Retry-After`. Must be at least the initial delay. |
| `-connect-timeout` | `10s` | Outbound connection timeout |
| `-tcp-keep-alive` | `30s` | Outbound TCP keep-alive interval |
| `-tls-handshake-timeout` | `10s` | Outbound TLS timeout |
| `-response-header-timeout` | `30s` | Outbound response-header timeout |
| `-transfer-idle-timeout` | `30s` | Maximum blocking time for each download body read |
| `-checkpoint-interval` | `5s` | Minimum interval between active download checkpoint attempts |
| `-read-header-timeout` | `5s` | Incoming HTTP header timeout |
| `-max-header-bytes` | `16384` | Incoming HTTP request header limit in bytes |
| `-idle-timeout` | `1m` | Incoming keep-alive idle timeout |
| `-shutdown-timeout` | `10s` | Maximum time to drain active HTTP requests |

Relative paths resolve from the process working directory. Startup creates missing data directories with private permissions and checks writability. It preserves permissions on existing directories. The two directories must be different. Timeouts, intervals, and limits must be positive, except that `-max-retries` accepts zero. Public listen addresses and hostnames are rejected. Use an explicit loopback IP. Port `0` chooses an available port, reported in the startup log.

Example with custom settings:

```sh
go run ./cmd/downloader -listen 127.0.0.1:9090 -download-dir ./downloads -max-active 5
```

### Download submission, lookup, listing, and job control

Give the backend and its client the same fresh session token. The backend reads it from `DOWNLOADER_API_TOKEN`, and the client sends it in the `Authorization: Bearer` header. `/healthz` is public. For a browser client, set `-frontend-origin` to the exact origin the browser sends, including its scheme and port if present.

```sh
export DOWNLOADER_API_TOKEN="$(openssl rand -hex 32)"
go run ./cmd/downloader -frontend-origin http://localhost:5173
```

Submit a job from a shell with the same token.

```sh
curl -i -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"source_url":"https://example.com/","destination":"example.html"}' \
  http://127.0.0.1:8080/api/v1/downloads
```

Send one JSON object with `source_url` and `destination`. The source must use HTTP or HTTPS, and the destination must be a valid path relative to the configured download directory. Parent directories must already exist for the transfer to succeed. The API checks the URL and path syntax before enqueueing. It limits the body to 16 KiB and rejects unknown fields.

Optionally include `expected_sha256` as a string of 64 hexadecimal characters from a trusted source. Uppercase and lowercase digits are accepted. Omit the field to skip verification. An invalid value returns `400 Bad Request` before the job enters the queue. A valid digest is checked after the transfer, so a mismatch appears as a `failed` job when you fetch the snapshot.

A successful response returns `201 Created` with the current job snapshot. The worker may have started by the time the response arrives. Browser clients can read the `Location` response header when using the configured origin.

```http
HTTP/1.1 201 Created
Content-Type: application/json
Location: /api/v1/downloads/EXAMPLE_JOB_ID

{"id":"EXAMPLE_JOB_ID","destination":"example.html","status":"downloading","downloaded_bytes":0,"total_bytes":null}
```

Use the returned `Location` path or the job ID to fetch its current snapshot.

```sh
curl -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID
```

Lookup returns `200 OK` with the same JSON fields. `total_bytes` is `null` for an unknown size and `0` for a known empty file.

List the first 20 paused downloads.

```sh
curl -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  'http://127.0.0.1:8080/api/v1/downloads?status=paused&limit=20&offset=0'
```

The list returns `200 OK` with a JSON array of snapshots, newest first. Jobs with the same creation time appear in ascending ID order. The API filters by status before applying the offset and limit. An empty page returns `[]`.

| Optional parameter | Behavior |
| --- | --- |
| `status` | Omit or leave empty for all jobs. Otherwise use one of `queued`, `downloading`, `pausing`, `paused`, `retry_wait`, `completed`, `failed`, or `canceled`. |
| `limit` | Maximum number of jobs to return, from 1 to 100. Defaults to 50. |
| `offset` | Number of matching jobs to skip. Defaults to 0. |

For the next page, keep the same filter and limit and increase the offset by the number of jobs returned. Each request reads the current jobs, so new jobs or status changes can shift page boundaries.

Request a pause while a job is downloading or waiting to retry.

```sh
curl -i -X POST -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID/pause
```

An accepted request returns `202 Accepted` with an empty body and a `Location` header pointing to `/api/v1/downloads/JOB_ID`. Fetch that path to check the outcome. An active worker saves its checkpoint asynchronously. A job in `retry_wait` moves directly to `paused`. Repeating the request while the job is `pausing` or `paused` returns `409 Conflict`.

Resume a paused job after its worker has released the slot.

```sh
curl -i -X POST -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID/resume
```

The manager places the job at the end of the FIFO queue and starts it when a slot is available. The response is `202 Accepted` with an empty body and a `Location` header for checking the job. Repeating the request while the job is queued or downloading returns `409 Conflict`.

Cancel a queued, downloading, paused, or retrying job.

```sh
curl -i -X POST -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID/cancel
```

The API returns `202 Accepted` with an empty body and a `Location` header pointing to the job. Fetch that path to check the outcome of an active transfer, since the worker may still be stopping. Cancellation removes a waiting job from the queue or discards a paused job's partial file. The manager keeps the canceled record. Repeating the request for an already canceled job returns `202` again. A worker still finishing a pause or a completed or failed job yields `409 Conflict`.

Retry a failed download.

```sh
curl -i -X POST -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID/retry
```

The manager resets progress to zero, clears the known total, and places the same job at the end of the FIFO queue. The next transfer starts from byte zero. An accepted request returns `202 Accepted` with an empty body and a `Location` header pointing to the job. Only a failed job without an active worker or pending publication can be retried. A repeated request while the job is queued or downloading returns `409 Conflict`.

Remove a finished job record while keeping the downloaded file.

```sh
curl -i -X DELETE -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/downloads/JOB_ID
```

The manager removes the record from memory and the saved snapshot. A successful request returns `204 No Content`. A subsequent lookup or repeated delete returns `404 Not Found`. Only `completed`, `failed`, and `canceled` jobs qualify. Jobs with an active worker or a pending publication return `409 Conflict`. To remove a paused job, cancel it first so the manager can clean up its partial file.

Application errors use `{"error":{"code":"...","message":"..."}}`.

| Status | Code | When it occurs |
| --- | --- | --- |
| `400` | `invalid_json` | The body is malformed, contains an unknown field or wrong field type, or fails the single-object requirement |
| `400` | `invalid_url` | The source URL is missing or invalid |
| `400` | `invalid_destination` | The destination is missing or fails the filename policy |
| `400` | `invalid_sha256` | The supplied `expected_sha256` is not a string of 64 hexadecimal characters |
| `400` | `invalid_query` | The list query string is malformed |
| `400` | `invalid_status` | The status is unknown or repeated |
| `400` | `invalid_limit` | The limit is repeated or outside the integer range 1–100 |
| `400` | `invalid_offset` | The offset is repeated or fails non-negative integer validation |
| `401` | `unauthorized` | The backend token is unset or the request lacks a valid bearer token |
| `403` | `origin_not_allowed` | The request's `Origin` differs from the configured frontend origin |
| `403` | `method_not_allowed` | The browser preflight requests a method outside that route's allowed methods |
| `404` | `download_not_found` | The requested job ID is unknown |
| `409` | `invalid_state` | The job or worker state prevents the requested action |
| `413` | `request_body_too_large` | The body exceeds 16 KiB |
| `500` | `download_create_failed` | The backend could not enqueue the job or read its created snapshot |
| `500` | `download_pause_failed` | The manager could not process the pause request |
| `500` | `download_resume_failed` | The manager could not process the resume request |
| `500` | `download_cancel_failed` | The manager could not process the cancellation or clean up a retained partial file |
| `500` | `download_retry_failed` | The manager could not process the retry request |
| `500` | `download_delete_failed` | The manager could not remove the job record or confirm that the snapshot was saved |
| `503` | `queue_full` | The FIFO is full when a client submits, resumes, or retries a job |

### Progress and lifecycle events

Open the authenticated Server-Sent Events (SSE) stream before submitting a download. The `-N` option tells curl to display messages as they arrive.

```sh
curl -N -H "Authorization: Bearer $DOWNLOADER_API_TOKEN" \
  http://127.0.0.1:8080/api/v1/events
```

The server returns `200 OK` with `Content-Type: text/event-stream`. Each event ends with a blank line. A stream can contain messages like these.

```text
: connected

event: status
data: {"id":"job-1","status":"queued"}

event: status
data: {"id":"job-1","status":"downloading"}

event: progress
data: {"id":"job-1","downloaded_bytes":10,"total_bytes":20,"bytes_per_second":5,"percent_completed":50,"eta_seconds":2}

event: progress
data: {"id":"job-1","downloaded_bytes":20,"total_bytes":20,"bytes_per_second":5,"percent_completed":100,"eta_seconds":0}

event: status
data: {"id":"job-1","status":"completed"}

event: deleted
data: {"id":"job-1"}

```

Progress reports use `null` for unknown totals and omit speed, percentage, and ETA when unavailable. The final progress report precedes the worker's outcome. Use the `status` event to confirm completion. A pause produces `pausing` followed by `paused` when the worker saves its checkpoint. A `deleted` event tells the client to remove that record from its list.

The server sends a `: heartbeat` comment every 15 seconds and allows five seconds for each write. If a subscriber's 32-event queue is full when the next event arrives, the manager closes that subscription. The server also closes subscriptions during shutdown.

The stream carries live events only. After connecting or reconnecting, fetch `GET /api/v1/downloads` to refresh the current records. Browser clients can use streaming `fetch` with the bearer token in the `Authorization` header.

### Restart and recovery

Restart with the same `-metadata-dir` and `-download-dir` so the backend can find both the snapshot and the partial files it references. The default snapshot is `./.downloader/jobs.json`. A missing snapshot starts an empty manager. Restored queued jobs start after the listener binds. Transfers interrupted before finalization return as paused.

The snapshot contains the full source and resume URLs, including query parameters. The store requires a regular file with a single link. On Unix it creates snapshots with mode `0600` and removes group and other permissions from older snapshots before loading them. On Windows it applies a protected access list for the current user. If the store cannot restrict access, it returns an error before reading or writing the contents.

| Startup message | What it means |
| --- | --- |
| `data directory is already in use by a backend` | Another instance owns an overlapping data directory. Stop that instance or choose separate directory trees. |
| `load job snapshot` | The snapshot could not be read or validated. Startup stops so the existing metadata and files can be inspected. |
| `could not recover publication` | The affected job could not be finalized, for example because an unrelated file occupies the destination. Recovery keeps the pending record so a later startup can retry after the conflict is resolved. |
| `preserved unreferenced partial candidate` or `preserved abandoned snapshot file` | Startup found a file outside normal recovery and left it on disk. |

See [Milestone 5](#8-milestone-5--persistence-and-restart-recovery-complete) for the recovery rules and [Testing and release checks](#12-testing-and-release-checks) for the restart tests.

## 1. Scope and first release

The first release should support:

- Downloading files over HTTP and HTTPS.
- Adding, listing, inspecting, pausing, resuming, and canceling downloads.
- A queue with a configurable limit on active downloads.
- Progress reporting, transfer speed, and estimated time remaining.
- Persistent download metadata and recovery after a restart.
- Safe filenames, temporary files, and clear error messages.
- A local API for the frontend.

Defer torrents, FTP, browser extensions, scheduled downloads, cloud synchronization, and media extraction until the core is stable. Parallel range downloading is available through `-parallel-workers` and defaults to one stream.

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
│   ├── api/                 # HTTP routes, authentication, and CORS
│   │   └── handlers/        # Endpoint implementations, JSON responses, and SSE
│   ├── config/              # Configuration loading and validation
│   ├── download/            # Transfer engine, HTTP handling, resume logic
│   ├── fsstate/             # Directory ownership and filesystem sync
│   ├── manager/             # Queue, state transitions, workers, and event delivery
│   ├── model/               # Download state and shared domain types
│   └── store/               # Persistence and recovery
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

The destination is relative to the configured download directory; that directory and any parent subdirectories must already exist. Absolute paths and paths escaping the directory are rejected. File operations use `os.Root` to prevent symlink traversal outside the directory, and publication never replaces an existing destination. Each HTTP redirect chain allows up to ten requests, including the initial request. A supplied redirect policy may stop the chain earlier.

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

The engine streams through `io.CopyBuffer` into an exclusively created partial file and checks copy errors, close errors, and the expected length before publication. A hard link publishes the completed file without replacing an existing name. Filesystems without hard-link support return an error. A pause or a retryable failure with a saved checkpoint can retain the partial for resumption.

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

Active-request cancellation, 64 MiB output size, unknown-length responses, non-200 responses, stalled-transfer cleanup, healthy progress beyond the idle-timeout duration, filename validation, and error classification are covered by tests. Isolated measurements provide sampled heap evidence for 1, 16, 32, and 64 MiB transfers. See the report for methodology and limits. The manager uses the HTTP client configured in `cmd/downloader.run`. The transfer timeout must be positive. Callers can identify a stalled transfer with `errors.Is(err, download.ErrTransferIdleTimeout)`.

### Handling download errors

`internal/download/errors.go` defines `download.Error`, which exposes `Kind`, `Op`, and the wrapped `Err`. Use `errors.As` to inspect the first categorized error, and use `errors.Is` or another `errors.As` call for its original cause. Error messages are for people and are not the classification API.

| Kind | Meaning |
| --- | --- |
| `KindValidation` | Invalid URL, destination, timeout, or required argument, including a rejected redirect target or non-public address in public-only mode |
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

Source reads and destination writes are classified separately around `io.CopyBuffer`. If copying and closing both fail, `errors.Join` preserves both errors with the copy or cancellation error first. If the request context is canceled during transfer, its cancellation/timeout category takes precedence while retaining the transfer error. A custom redirect policy's `http.ErrUseLastResponse` is passed through unchanged, allowing the engine to inspect the returned response status.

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
- `model.DownloadState` synchronizes progress updates and snapshot reads. Each snapshot has its own copy of the total size and resume checkpoint.
- `download.DownloadWithProgress` reports response size and cumulative bytes written. `download.DownloadWithState` stores those updates and optionally publishes snapshots immediately before copying, at most once per 250 ms during copying, and once after the transfer ends. Use the returned error to determine the transfer outcome.
- Published snapshots report speed over a five-second sample window. Percentage requires a known positive total. ETA also requires a positive available speed and a downloaded count no greater than the total.

The manager uses `retry_wait` for automatic retries and accepts explicit retries from `failed`.

```text
queued -> downloading -> completed
                    -> pausing -> paused -> queued
                    -> retry_wait -> queued
                                  -> paused -> queued
                    -> failed
pausing -> completed / failed (transfer finishes during pause)
queued / downloading / pausing / paused / retry_wait / failed -> canceled
failed -> queued (explicit retry)
```

The manager applies transitions for queueing, starting, pausing, resuming, completing, failing, and canceling jobs. A pause that races with completion or failure can transition directly from `pausing` to the transfer's final status.

Run these checks from `Backend/`:

```sh
go test -race -count=1 ./...
go test -race -v -run '^(TestDownloadWithProgress|TestDownloadWithStatePublishesFinalSnapshot|TestProgressReporter.*)$' ./internal/download ./internal/model
```

Tests verify concurrent snapshot reads, unknown and zero-size responses, allowed lifecycle transitions, notification timing, speed, percentage, and ETA.

## 6. Milestone 3 — Queue and bounded concurrency (complete)

- [x] `Manager.Enqueue` rejects duplicate IDs and adds jobs to the FIFO queue. `claimNext` transitions the oldest queued job to `downloading` and reserves a slot under the manager lock.
- [x] The scheduler runs at startup, after enqueue or resume, and after a worker finishes. Workers run the transfer outside the manager state lock, record the outcome, and release their slots.
- [x] Each active job has its own cancelable context. Canceling a waiting job removes it from the queue. Canceling an active job lets the engine clean up its partial file before the worker releases its slot. Both paths retain the canceled record in the registry.
- [x] `Shutdown` stops admitting and claiming jobs, signals active workers, and waits for them to finish. The in-memory manager cancels active transfers. The persistent manager pauses them and keeps waiting jobs in FIFO order.

The active limit applies to both fresh and resumed downloads.

**Complete when:** adding more jobs than the active limit leaves excess jobs queued, canceling one does not affect others, and shutdown leaves no running workers.

## 7. Milestone 4 — Safe pause and resume (complete)

- `Manager.Pause(id)` signals an active worker. After syncing and closing the partial, the worker records the checkpoint and paused status together, then releases its slot. A pause before any data is available can have an empty checkpoint. `Manager.Resume(id)` requeues the paused job at the end of the FIFO once its worker has released the slot.
- The engine opens the retained partial through `os.Root` and checks its size before using a saved offset. It requests identity encoding and sends `Range: bytes=N-` and `If-Range` only to the URL that supplied the checkpoint. It prefers a strong ETag. With no ETag, it can use a valid `Last-Modified` when the response's `Date` is at least a minute later. The download works with GET alone. [HTTP validator rules](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8.2.2)
- A valid `206 Partial Content` must cover the remaining file at the saved offset. The engine checks the encoding, the range and total, any returned validator, and the actual body length. A second pause can preserve additional bytes and advance the offset.
- A full `200 OK` uses a fresh temporary file and starts at byte zero. A `416 Range Not Satisfiable` or unusable `206` triggers one unconditional GET. Even a `416` reporting the local file's length uses that conservative restart policy. Missing validators and missing or inconsistent local partials also start from zero.
- Publication keeps the no-overwrite guarantee. A successful replacement retires the previous partial. Canceling a paused job removes its retained partial and clears the checkpoint.

The tests cover a real range-capable HTTP server, byte-zero fallbacks, changed validators and redirect targets, repeat pauses, FIFO requeueing, and partial-file cleanup.

## 8. Milestone 5 — Persistence and restart recovery (complete)

Version 1 of `jobs.json` stores job IDs, source URLs, destinations, lifecycle states, timestamps, resume checkpoints, pending publications, and FIFO queue order. The store syncs and closes a temporary file in the metadata directory before replacing the previous snapshot.

- Startup validates the version, job IDs, statuses, and queue consistency. Jobs saved as `downloading` or `pausing` come back as `paused`. Recovery checks that a regular partial reaches the saved offset for a single stream or the end of every completed range for a parallel transfer. A missing or shorter partial resets progress to zero.
- Startup leaves extra bytes on disk. After a valid `206`, the engine trims those bytes from the opened partial before appending. If the final destination already exists, the engine stops before changing the partial because the two paths may be hard links to the same file.
- The manager saves enqueue, claim, resume, cancellation, and worker outcomes, including a completed pause. A write failure before snapshot replacement rolls back a queue change. A sync failure after replacement reports that the new snapshot is visible and retains any partial file either version may need.
- For a full response with a usable resume validator or a validated ranged response, the manager attempts a checkpoint on the first successful write after `-checkpoint-interval` has elapsed since the transfer started or the last attempt finished. The engine syncs the partial and its directory before saving the offset. A periodic save failure is logged and the transfer continues.
- If a ranged response must be rolled back after a checkpoint attempt, the manager saves the original offset before truncating the partial. A failed reset stops the fallback and surfaces the error.
- On graceful shutdown, the persistent manager requests a pause for each active transfer and waits for its worker to save the outcome. Paused jobs and waiting jobs are available after restart.
- After the HTTP listener binds, startup schedules restored queued jobs in FIFO order within `-max-active`. Paused jobs wait for an explicit resume.
- Before publication, the engine syncs the complete partial and the manager saves its path and verified size in a pending publication record. The engine creates the final name with a no-overwrite hard link. The manager saves `completed` before removing the partial name.
- Startup can publish a staged partial or recognize a final name that points to the same file. If an unrelated file occupies the destination, startup marks the affected job failed and preserves both files and the pending record for later recovery.
- Startup scans the download tree for unreferenced `.download-*.part` files and the metadata directory for abandoned `.snapshot-*.tmp` files. It logs and preserves those files for inspection. A partial referenced by a checkpoint or a pending publication stays available to recovery.

Keep the manager's `lifecycleMu` during development. It serializes lifecycle changes and snapshot writes while the manager releases `mu` during disk I/O. At the end of project development, review whether the separate lock serves a concrete purpose, such as letting read-only operations proceed during a save. If no use has emerged, remove `lifecycleMu` and preserve lifecycle and snapshot ordering with one manager mutex.

### Filesystem behavior

Run the backend as a single local user on local filesystems that support hard links and the platform's advisory locks. The backend takes exclusive locks on its metadata and download trees and shared locks on their ancestors. It releases the locks after workers finish, and the OS releases them after process exit. Linux and macOS lock the directories directly. Windows uses per-user byte-range locks keyed by directory identity. [Windows file locking](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-lockfileex)

On Linux, the backend syncs file data and the containing directory around checkpoint and publication commits. On macOS, it also requests `F_FULLFSYNC` where the filesystem supports it. On Windows, it flushes file data and requests write-through snapshot replacement in the same directory. Windows has no directory sync step in this implementation, so its recovery contract covers process restart. Physical power-loss behavior depends on the filesystem and storage device. [Linux fsync](https://man7.org/linux/man-pages/man2/fsync.2.html) · [Apple fsync](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html) · [Windows MoveFileEx](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexw)

The process-restart tests kill a child downloader after a checkpoint and at both publication boundaries. They verify that a second backend cannot use overlapping directories, that queued and paused jobs can be recovered, and that two successive restarts preserve a single completed file.

The race suite and process-restart tests ran on macOS. Linux and Windows builds were verified by cross-compiling. Physical power-loss behavior was not tested.

## 9. Milestone 6 — Expose a frontend API (complete)

The backend uses `net/http` for its versioned JSON API and event stream. [Route registrations](internal/api/routes.go)

| Method | Route | Status | Behavior |
| --- | --- | --- | --- |
| GET | `/healthz` | Available | Report process readiness |
| POST | `/api/v1/downloads` | Available | Validate and enqueue a URL, then return `201` with its snapshot |
| GET | `/api/v1/downloads/{id}` | Available | Return a download snapshot |
| GET | `/api/v1/downloads` | Available | List records with status filtering and pagination |
| POST | `/api/v1/downloads/{id}/pause` | Available | Request pause |
| POST | `/api/v1/downloads/{id}/resume` | Available | Queue a paused download |
| POST | `/api/v1/downloads/{id}/cancel` | Available | Stop work and clean up partial data |
| POST | `/api/v1/downloads/{id}/retry` | Available | Queue a failed download |
| DELETE | `/api/v1/downloads/{id}` | Available | Remove a finished record and retain the completed file |
| GET | `/api/v1/events` | Available | Stream progress and lifecycle events using SSE |

The API returns `202` for accepted control requests, `204` for successful record deletion, `404` for unknown IDs, `409` for state conflicts, and `400` for invalid input. [Job control examples](#download-submission-lookup-listing-and-job-control) cover repeated requests and error responses.

The server binds to loopback and requires a session token for job control and events. It validates browser origins against the configured frontend origin. [The SSE handler](internal/api/handlers/get_events.go) flushes each message and sets a deadline per write. [The manager](internal/manager/events.go) publishes through bounded channels so a slow client cannot block a worker.

**Verified:** a live download produced `queued → downloading → progress → progress → completed` and the server shut down cleanly with the stream open. The number of progress messages varies with transfer duration. Tests cover authentication, origin checks, state conflicts, event formatting, and slow subscribers.

## 10. Milestone 7 — Retries, integrity, and resource limits (complete)

The [retry classifier](internal/download/retry.go) accepts stalled transfers, connection resets, temporary DNS failures, and HTTP 408, 429, 500, 502, 503, and 504. When the retry limit is reached, the job becomes `failed`. An explicit retry resets the count and starts from byte zero.

The [manager](internal/manager/retry.go) doubles the backoff after each retry up to the configured cap. It chooses a random delay between half and all of that backoff. A valid `Retry-After` in seconds or as an HTTP date can extend the delay up to the same cap.

Jobs in `retry_wait` release their transfer slot. The manager saves the retry count and deadline in `jobs.json` and appends the job to the FIFO queue when the delay expires. A retry uses the existing resume checks when a saved partial is available. Pause and cancel stop the timer. Shutdown stops timers and preserves the deadlines for restart. If a saved retry exceeds the new limit at startup, the job becomes `paused`.

The manager limits active downloads across all hosts with `-max-active`. The shared HTTP transport applies `-max-conns-per-host` independently. With the default limit of two, a third HTTP/1.1 request to the same host waits for a connection. HTTP/2 can carry multiple requests over one connection.

The shared client reserves one of `-max-conns` slots before each dial and releases it on dial failure or connection close. Idle connections count toward the limit. When all slots are occupied, the client closes idle connections and waits for a free slot. The dialer tries IPv4 and IPv6 addresses sequentially so one slot covers at most one socket.

The `-max-queued` limit counts jobs in `queued`. A full queue rejects submissions, resumes, and manual retries with HTTP 503 and code `queue_full`. The manager preserves the existing jobs and their progress. Starting or canceling a queued job frees a slot. Automatic retries whose deadlines have passed stay in `retry_wait` until a slot opens, then join the tail of the FIFO in order of timer expiration.

If a restart lowers the limit below the saved queue length, the manager keeps the saved order and accepts new jobs once the queue falls below the limit.

For a known response size, the engine checks space available to the caller on the destination filesystem before reading the body. A fresh transfer checks the full length. A validated resume checks the remaining range. If the estimate is too small, the engine returns a filesystem error wrapping `ENOSPC`. It removes a newly created partial and preserves the saved resume offset.

The check uses [fstatfs](https://man7.org/linux/man-pages/man2/statfs.2.html) on Linux and macOS and [GetDiskFreeSpaceExW](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-getdiskfreespaceexw) on Windows. Unknown response lengths and unavailable estimates allow the transfer to proceed. Space can change during a transfer, so the engine also checks write, sync, and close errors. Disk-full failures stop automatic retries.

Each fresh or resumed transfer copies the response body with its own 32 KiB buffer. With the default `-max-active 3`, three simultaneous body copies use 96 KiB of copy buffers. After a range copy, a separate one-byte probe checks for data beyond the declared range. The HTTP client, timers, and other allocations use additional memory.

The manager stores `expected_sha256` in `jobs.json` when supplied. The engine hashes the entire partial with a 32 KiB buffer before staging or linking it, including bytes written before a pause. A mismatch fails the job without automatic retry. An explicit retry uses the same digest. Recovery checks the digest again before finishing a staged publication. On a recovery mismatch the manager marks the job failed and preserves the pending record and existing files.

Transfer errors expose the operation and known causes. Formatting omits URLs, header values, and arbitrary text from wrapped or joined errors. The original causes remain available to `errors.Is` and `errors.As`. HTTP diagnostics record their source without raw request or response text. Progress events omit source URLs and checkpoints. The snapshot retains the full URLs for recovery.

The engine checks every redirect target and revalidates any URL rewritten by a custom callback. The ten-request limit applies even when the callback approves every redirect. The initial request counts toward the limit, leaving room for nine redirects.

The local backend allows localhost and private networks by default. With `-allow-private-network=false`, the shared download client connects directly and ignores environment proxies. The [dialer](internal/download/network.go) checks each resolved IP before connecting, including redirect targets. It rejects loopback, private, link-local, shared, and other restricted addresses, including IPv4 addresses mapped into IPv6. A blocked connection returns `ErrNonPublicAddress` and fails without automatic retry. This setting applies to the backend's shared client. Callers of the download package supply their own client.

**Complete when:** retries terminate predictably, resource usage stays bounded under load, and corruption is detected when an expected digest is supplied.

## 11. Milestone 8 — Optional parallel range downloads (complete)

Set `-parallel-workers=2` to try parallel downloads. The engine probes with a one-byte GET and requires a known file size, identity encoding, and a usable validator. It writes each range directly into the shared partial file.

The manager saves the original range count and a mask of completed intervals. It attempts a periodic checkpoint when a worker finishes a verified range after the checkpoint interval has elapsed. Pause and graceful shutdown save the verified intervals immediately. After restart, the engine checks the final URL, total size, and validator before requesting only missing intervals. Changing the worker limit preserves the original interval boundaries when parallel mode stays enabled.

Workers check the status, `Content-Range`, validator, and actual byte count. When the server ignores a range or returns inconsistent range headers, the coordinator cancels the other workers, waits for them to exit, and starts a fresh single-stream download. A short or oversized body fails the transfer. Publication requires full interval coverage and a matching SHA-256 digest when supplied.

The [download integration tests](internal/download/parallel_download_test.go) cover out-of-order writes, missing and duplicate ranges, gaps, overlaps, invalid bounds, and failed fallback. The [manager recovery test](internal/manager/parallel_test.go) interrupts a worker mid-range, reopens the job with a different worker limit, and verifies that resume overwrites unverified bytes and retains the completed range.

Run both [parallel benchmarks](internal/download/download_bench_test.go) from `Backend/`.

```sh
go test -run '^$' -bench '^BenchmarkDownloadParallel(Paced)?$' -benchtime=3x -count=3 ./internal/download
```

The table shows median throughput from three runs of three 16 MiB downloads per worker count on an Apple M5. Each benchmark checks that parallel transfers receive one `206` response for the probe and one for each worker.

| Workers | Local server | Local server with per-request pacing |
| ---: | ---: | ---: |
| 1 | 2,557 MB/s | 27.49 MB/s |
| 2 | 3,477 MB/s | 54.90 MB/s |
| 4 | 3,568 MB/s | 105.84 MB/s |

The paced server delays each 32 KiB read by 1 ms independently for each request. A shared bandwidth limit can reduce the benefit of additional workers. The default remains one worker.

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

# Check API authentication, request validation, and the POST-to-GET flow.
go test -race -count=1 ./internal/api

# Check SSE framing, access, heartbeats, and subscriber cleanup.
go test -race -count=1 -run '^Test(Events|Subscribe|Publish|CloseSubscriptions)' ./internal/api ./internal/manager

# Run every backend package with the race detector.
go test -race ./...
```

`go test` runs tests in the current package; `go test ./...` includes its subpackages. There are no Go files directly in `internal/`, so from there use `go test ./...` or `go test ./download` rather than plain `go test`.

Tests live in `*_test.go` files and use functions such as `func TestDownloadCancellation(t *testing.T)`. `t.Fatal` fails and stops the current test. For an expected failure, assert that the returned error is present (`if err == nil { t.Fatal(...) }`). Directories created with `t.TempDir()` are automatically removed after each test; successful test downloads will not remain on disk afterward. The truncated-response test should leave no output even before that automatic cleanup.

The transfer integration tests use temporary loopback listeners to exercise the real transfer function. Run them in an environment that permits local listeners. The manager tests use a controlled HTTP transport to verify FIFO scheduling, slot release, cancellation isolation, repeat pauses, partial-file cleanup, and shutdown waiting for workers. Run the manager and model checks with `go test -race -count=1 ./internal/manager ./internal/model`.

The persistence tests cover snapshot validation and replacement, exclusive ownership, orphan reporting, saved FIFO order, checkpoints, rollback after a failed save, and loading the snapshot at startup. Run them with `go test -race -count=1 ./internal/fsstate ./internal/store ./internal/manager ./cmd/downloader`. Use `go test -race -count=1 -run '^TestProcessRestart' ./internal/manager` to run only the subprocess recovery tests.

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
| `TestDownloadWithStateResumesPartial` | An HTTP server supplies the remaining bytes and the final snapshot reflects the full file |
| `TestDownloadWithStateRestartsOnFullResponse` | A range request that receives a full response starts at byte zero |
| `TestDownloadWithStateRetriesUnusableRange` | An unsatisfiable, malformed, or mismatched range triggers one unconditional GET |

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
