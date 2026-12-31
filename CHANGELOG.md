# Changelog

## 0.2.0

### Breaking changes

- `init_tracing` and `ProgressFormat` are removed. Use your own `tracing-subscriber` with `ProgressWriter`.
- `tracing` support is behind the `tracing` feature.
- Tracing events carry only the progress line, without structured fields.
- `Error::TracingInitialized` is removed and `Error::DestinationBusy` is added.
- `Error`, `Progress`, `Phase`, `ProgressUpdate` and `DownloadReport` are `#[non_exhaustive]`.
- The minimum Rust version is 1.85.

### Added

- `DownloadOptions::status`, `DownloadOptions::with_status`, `Progress::Status` and `print_status`.
- One-line progress output that fits the terminal width.

### Changed

- Retries cover the first request and every single-connection download.
- `stall_timeout` also covers waiting for response headers.
- With `sync_interval` set, the resume state records only synced bytes.
- Parallel downloads need a strong `ETag` or a `Last-Modified` header.
- Body chunks are written without extra copies on Linux and macOS.

### Fixed

- A shortened partial file no longer produces a corrupted download.
- A partial response of unknown length is no longer reported as complete.
- Parallel downloads no longer fail without validators or when ranges are ignored.
- Dropping a download stops its progress task.
- Two downloads can no longer write to the same destination in one process.
