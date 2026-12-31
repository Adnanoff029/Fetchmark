# Fetchmark desktop app

Build a fast, lightweight download manager for macOS, Windows, and Linux. The first working version should let someone paste a URL, choose a filename, watch progress, cancel a transfer, and download a file successfully.

## Using Fetchmark

Paste an HTTP or HTTPS URL, and select **Download**. Leave **Save as** blank to use the server’s filename or a name based on the final URL and file type. Enter a filename to override the automatic choice. If a name is already in use, automatic naming adds a number before the extension. For a file with a published checksum, select **Add SHA-256** and enter the 64 hexadecimal characters. Use **Open folder** to see the downloaded files. **Remove from history** keeps the file on disk.

Use Command+L on macOS or Ctrl+L on Windows and Linux to focus the URL field. Command+F or Ctrl+F focuses filename search.

The desktop app runs the [Go backend](../Backend/README.md) in the same process. It uses the default limits of three active transfers, 100 queued jobs, and one stream per download. On shutdown the manager saves checkpoints for interrupted transfers. On startup it restores those jobs as paused and starts the saved queue.

New installations save downloads in `Downloads/Fetchmark` in your home directory. You can enter a relative path to an existing subfolder. The manager stores its private `jobs.json` in the following directory. If you upgrade from Downloader, Fetchmark uses the existing `Downloader` folders for both files and history.

| Platform | Application data |
| --- | --- |
| macOS | `~/Library/Application Support/Fetchmark` |
| Windows | `%LOCALAPPDATA%\Fetchmark` or `%APPDATA%\Fetchmark` |
| Linux | `$XDG_DATA_HOME/Fetchmark` or `~/.local/share/Fetchmark` |

## Stack

| Layer | Choice | Responsibility |
| --- | --- | --- |
| Desktop shell | [Wails v3](https://wails.io/) | Windows, native dialogs, app lifecycle, and generated TypeScript bindings |
| Interface | [Svelte 5](https://svelte.dev/docs/svelte/overview), TypeScript, CSS | Download form, list, progress, and job controls |
| Frontend build | [Vite](https://vite.dev/), npm | Development reloads and production assets |
| Download engine | Existing Go module, Go 1.27.1 or later | HTTP transfers, queueing, retries, integrity checks, and recovery |

Wails renders the interface in the system WebView. The Go manager runs in the same process as the desktop shell. File contents go straight to disk. The UI receives job summaries and progress updates.

## Development setup

Install Go 1.27.1 or later, Node.js 24 with npm, and the Wails v3.2.0 CLI. Follow the [Wails installation guide](https://v3.wails.io/quick-start/installation/) for the target platform.

| Platform | Desktop dependencies |
| --- | --- |
| macOS | Xcode Command Line Tools and system WebKit |
| Windows | Microsoft Edge WebView2 Runtime |
| Linux | C compiler, GTK 4, and WebKitGTK 6.0 for the default build |

Check the tools from the repository root.

```sh
go version
node --version
npm --version
wails3 doctor
```

To check the existing backend independently, run the following from the repository root.

```sh
cd Backend
go test ./...
```

### Run and build

From `Frontend/`, run `wails3 dev` for development or `wails3 build` for a production binary in `bin/`. The build installs npm dependencies, generates bindings, and embeds the Vite output. Run `wails3 package` to create the native package for the host platform.

After changing Go service methods or events, run the following checks from `Frontend/`.

```sh
wails3 task common:generate:bindings
npm --prefix frontend run check
wails3 build
go test ./...
```

The desktop module uses a local replacement for `../Backend`. The shared [engine](../Backend/internal/engine/) configures the HTTP client and persistent manager for the desktop app and the standalone API.

### Publish a GitHub release

Push the project, including [the release workflow](../.github/workflows/release.yml), to the default branch of `Adnanoff029/Fetchmark`. On GitHub, open [Publish Fetchmark](https://github.com/Adnanoff029/Fetchmark/actions/workflows/release.yml), click **Run workflow**, select `main`, and enter an unused version such as `v0.2.0`. Click **Run workflow** to start the build and publish the release.

The workflow uses the version you enter for the Git tag and all three packages. It tests the app and publishes the selected commit. Once the run finishes, check the latest entry on [Fetchmark releases](https://github.com/Adnanoff029/Fetchmark/releases) for `Fetchmark-macOS.zip`, `Fetchmark.exe`, and `Fetchmark-linux-amd64.deb`. The [installation guide](../README.md) lists these filenames.

## Backend integration

The desktop app uses [Wails bindings](https://v3.wails.io/contributing/binding-system/) for commands and [Wails events](https://v3.wails.io/reference/events/) for updates. The existing [authenticated HTTP API](../Backend/README.md#download-submission-lookup-listing-and-job-control) remains available for standalone clients. Desktop development requires only the Wails app.

### Startup and shutdown

1. Choose stable, distinct directories for downloads and application metadata. Store `jobs.json` in the per-user application data directory. Use the same paths on subsequent launches.
2. Use the shared client and manager setup in [engine](../Backend/internal/engine/engine.go) for network limits, retries, directory locking, and recovery.
3. Open the persistent manager, attach the event listener, and call `StartQueued()` once the desktop service is ready. Show a clear error if another process owns the directories.
4. On quit, stop accepting commands, unsubscribe, and wait for `Shutdown()` to save checkpoints and finish worker cleanup. Close idle HTTP connections before exiting.

### Commands

The [desktop service](downloads.go) uses the [manager](../Backend/internal/manager/manager.go) as the source of truth.

| Desktop method | Backend operation |
| --- | --- |
| `List()` | Return job summaries, newest first |
| `Get(id)` | Refresh one job after a state change |
| `Add(sourceURL, destination, expectedSHA256?)` | Validate input, generate an ID, enqueue, and return the current job |
| `Pause(id)`, `Resume(id)` | Save a checkpoint or rejoin the FIFO queue |
| `Cancel(id)` | Stop the job and retain its record |
| `Retry(id)` | Requeue a failed job from byte zero |
| `Delete(id)` | Remove a finished record and keep its downloaded file |
| `OpenFolder()` | Open the download folder in the system file manager |

The API and desktop service share [submission rules](../Backend/internal/engine/submit.go). Accept HTTP or HTTPS URLs and destinations relative to the download directory. Parent folders must exist. An optional SHA-256 digest must contain exactly 64 hexadecimal characters.

Return only the ID, destination, status, downloaded bytes, and nullable total bytes in each job summary. Keep source URLs, credentials, and checkpoints in Go. Translate errors into short messages the user can act on, including invalid filenames, a full queue, and conflicting actions.

### Progress and job state

Use [manager subscriptions](../Backend/internal/manager/events.go) to forward the three [event types](../Backend/README.md#progress-and-lifecycle-events) to Svelte.

- **Progress** updates the affected row by job ID. Show bytes transferred, speed, percentage, and ETA when available. Use an indeterminate bar for an unknown total and handle a known zero-byte file separately.
- **Status** determines the available controls. Wait for `completed` before showing success, even when progress reaches 100%.
- **Deleted** removes the record from the list.

The [Svelte state](frontend/src/downloads.svelte.ts) registers listeners before loading the initial list. Buffer events during the load and refresh affected IDs afterward so a late snapshot cannot overwrite a newer state. A slow subscriber can lose its connection when the 32-event buffer fills. Resubscribe and refresh the list when that happens.

| Status | Available actions |
| --- | --- |
| `queued` | Cancel |
| `downloading`, `retry_wait` | Pause, cancel |
| `pausing` | Wait for the worker to finish |
| `paused` | Resume, cancel |
| `failed` | Retry, remove record |
| `completed`, `canceled` | Remove record |

Disable a control while its request is pending. If the manager rejects an action because the worker state changed, refresh that job. Label record deletion **Remove from history** so the user knows the file stays on disk.

## Verification

The desktop service has been exercised with a local HTTP server for queue limits, progress, cancellation, pause, resume, retry, history removal, and restart recovery. The macOS build and Windows cross-build succeeded. The compiled Svelte app was tested with jsdom and a local Wails server.

- [ ] **Release checks.** Verify native window behavior, installation, data paths, keyboard navigation, and clean shutdown on macOS, Windows, and Linux.

## Performance checks

The backend already limits progress reports to four per second per download, with a final update. Key Svelte rows by job ID and update only the affected row. Keep the default of three active jobs and one stream per download for the first measurements.

Use production builds and the same local test server on each platform. Record the median across repeated runs.

| Measure | Test |
| --- | --- |
| Cold startup | Time from launch until the list is visible and accepts input |
| Idle memory | Measure the desktop app and its WebView processes after startup settles |
| Responsiveness | Scroll a long history and pause a job while three transfers are active |
| Throughput | Compare the desktop app and standalone backend using the same files and connection limits |

The [backend memory report](../Backend/docs/memory-report.md) measured about 603 KiB of peak sampled Go heap for one 64 MiB transfer. Measure the full desktop process tree separately to capture UI memory.
