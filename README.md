<div align="center">

# resumo

**A fast, stateful HTTP downloader for Rust.**

Resume interrupted transfers. Split large files across parallel connections. Keep progress exactly where you want it.

[![Crates.io](https://img.shields.io/crates/v/resumo?style=for-the-badge)](https://crates.io/crates/resumo)
[![Documentation](https://img.shields.io/docsrs/resumo?style=for-the-badge)](https://docs.rs/resumo)
[![Deps.rs Repository Dependencies](https://img.shields.io/deps-rs/repo/github/p1mo/resumo?style=for-the-badge)](https://deps.rs/crate/resumo/latest)
[![License](https://img.shields.io/crates/l/resumo?style=for-the-badge)](LICENSE_MIT)

</div>

---

## Overview

`resumo` is an asynchronous Rust library for downloading files over HTTP without starting from zero every time a transfer gets interrupted.

It keeps track of partial downloads, resumes from committed byte offsets, and can split large files into parallel HTTP range requests when the server supports them. Progress reporting is completely opt-in: use a compact tracing progress bar, consume structured updates in your own UI, or keep the downloader silent.

The API is intentionally small. Create a [`Downloader`](https://docs.rs/resumo/latest/resumo/struct.Downloader.html), reuse it for as many transfers as you need, and let `resumo` handle the transfer state.

## Features

- **Resumable downloads** — interrupted transfers keep their partial data and state so the next call can continue instead of starting over.
- **Parallel range requests** — large files can be split across multiple HTTP/1 connections when the server advertises byte-range support and a resource validator.
- **Automatic concurrency** — choose a connection count yourself or let `resumo` scale it according to the remote file size.
- **Retry-aware transfers** — recover from stalls and transient connection failures, continuing from the last committed offset.
- **Validator-aware state** — use remote resource validators to avoid combining bytes from different versions of a file.
- **Opt-in progress** — stay silent, render a one-line tracing bar, or receive structured progress updates for a custom interface.
- **Runtime-friendly writes** — coalesce body chunks into 512 KiB writes and move blocking file operations off the async runtime.
- **Controlled disk syncing** — sync once when the download finishes by default, or configure periodic syncing when power-loss durability matters.
- **Reusable HTTP client** — reuse one downloader across multiple files or provide your own `reqwest::Client`.
- **No unsafe code** — the crate forbids unsafe Rust.

## Installation

Add `resumo` and Tokio to your `Cargo.toml`:

```toml
[dependencies]
resumo = "0.1.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`resumo` requires **Rust 1.85** or newer.

## Quick start

Create a downloader once and reuse it for multiple transfers:

```rust
use resumo::Downloader;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let downloader = Downloader::new()?;

    let report = downloader
        .download(
            "https://example.com/archive.zip",
            "archive.zip",
        )
        .await?;

    println!(
        "Downloaded {} bytes ({} resumed, {} connections)",
        report.bytes,
        report.resumed_bytes,
        report.connections,
    );

    Ok(())
}
```

That's all you need. By default, downloads are silent and use the built-in retry, resume, and concurrency settings.

For a one-off transfer, you can also use the convenience function:

```rust
use resumo::{download, DownloadOptions};

let report = download(
    "https://example.com/archive.zip",
    "archive.zip",
    DownloadOptions::default(),
)
.await?;
```

## Progress reporting

Progress is disabled by default. Choose the reporting style that fits your application.

### Tracing progress bar

Install `resumo`'s formatter once at application startup, then opt individual downloads into progress reporting:

```rust
use resumo::{DownloadOptions, Downloader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    resumo::init_tracing()?;

    let downloader = Downloader::new()?;
    downloader
        .download_with(
            "https://example.com/archive.zip",
            "archive.zip",
            DownloadOptions::tracing(),
        )
        .await?;

    Ok(())
}
```

In an interactive terminal, the progress bar updates on a single line and is rendered through `tracing`. Normal log events continue to use the same formatter.

> `init_tracing()` installs a global tracing subscriber. Call it only once, and do not call it when your application has already installed another global subscriber. For an existing tracing setup, use the public `ProgressFormat` with your own subscriber:

```rust
tracing_subscriber::fmt()
    .event_format(resumo::ProgressFormat::new())
    .with_writer(std::io::stderr)
    .init();
```

### Structured progress channel

Build your own terminal UI, desktop interface, web dashboard, or progress aggregator with `progress_channel`:

```rust
use resumo::{progress_channel, DownloadOptions, Downloader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (tx, mut rx) = progress_channel(32);
    let downloader = Downloader::new()?;

    let task = tokio::spawn(async move {
        downloader
            .download_with(
                "https://example.com/archive.zip",
                "archive.zip",
                DownloadOptions::channel(tx),
            )
            .await
    });

    while let Some(update) = rx.recv().await {
        let progress = update
            .fraction()
            .map(|fraction| format!("{:.1}%", fraction * 100.0))
            .unwrap_or_else(|| format!("{}/s", update.bytes_per_sec));

        println!("{}: {} ({:?})", update.name, progress, update.phase);
    }

    let report = task.await??;
    println!("Finished: {} bytes", report.bytes);

    Ok(())
}
```

`ProgressUpdate` provides:

| Field | Description |
| --- | --- |
| `name` | Destination file name. |
| `downloaded` | Total bytes committed, including bytes resumed from an earlier attempt. |
| `total` | Remote file size, when known. |
| `session_bytes` | Bytes downloaded during the current attempt. |
| `bytes_per_sec` | Average transfer speed for the current attempt. |
| `elapsed` | Time elapsed during the current attempt. |
| `eta` | Estimated remaining time, when it can be calculated. |
| `phase` | `Downloading`, `Completed`, `Interrupted`, or `Failed`. |

Call `update.fraction()` to get the completion ratio when the total size is known.

The channel is bounded and non-blocking for the download workers: intermediate samples may be dropped when the receiver falls behind, while a terminal update gets a brief delivery window.

## Configuration

`DownloadOptions` controls each transfer. Start with the defaults and override only what you need:

```rust
use std::time::Duration;
use resumo::{DownloadOptions, Downloader};

let downloader = Downloader::new()?;

let options = DownloadOptions {
    concurrency: 4,
    parallel_threshold: 16 * 1024 * 1024,
    retries: 6,
    stall_timeout: Duration::from_secs(45),
    sync_interval: Some(64 * 1024 * 1024),
    ..DownloadOptions::default()
};

downloader
    .download_with(
        "https://example.com/archive.zip",
        "archive.zip",
        options,
    )
    .await?;
```

### Options reference

| Option | Default | Description |
| --- | --- | --- |
| `progress` | `Progress::Off` | Progress destination: off, tracing, or a channel. |
| `concurrency` | `0` | `0` selects automatically; a positive value sets the requested number of connections (clamped to 1–32). |
| `parallel_threshold` | `8 MiB` | Minimum object size for parallel range requests. |
| `retries` | `4` | Extra attempts after a stall, disconnect, or temporary server error without forward progress. Set to `0` to try only once. |
| `stall_timeout` | `30 seconds` | Maximum time without receiving response headers or a body chunk. |
| `progress_interval` | `100 ms` | Minimum interval between progress samples. |
| `sync_interval` | `None` | Sync after this many newly written bytes. `None` syncs once at completion. When set, the resume state records only synced bytes. |

Parallel downloads require a known content length and a server that advertises `Accept-Ranges: bytes` and sends a strong `ETag` or a `Last-Modified` header. With automatic concurrency, the downloader chooses up to eight connections based on the object size. If any of these is missing, it falls back to a single connection.

### Reusing a custom HTTP client

`Downloader::with_client` lets you provide a configured `reqwest::Client` when you need custom TLS, proxy, or protocol settings. Add `reqwest` as a direct dependency in your application, then:

```rust
let client = reqwest::Client::builder().build()?;
let downloader = Downloader::with_client(client);
```

When supplying your own client, keep response compression disabled or send `Accept-Encoding: identity`; compressed response bodies are not compatible with byte-range offsets.

## How resuming works

A transfer writes to two sidecar files next to the destination:

```text
archive.zip.part        # Partial file data
archive.zip.state.json  # Resume metadata
```

The state file tracks the source URL, available validators, and completed byte ranges. When the same download is started again, `resumo` checks the saved state and continues from the recorded offsets when it can safely validate the partial data.

After a successful transfer, the partial file is renamed to the destination and the state file is removed. If the remote resource has changed, stale partial data is discarded rather than being appended to a different version.

A non-empty destination file is treated as already downloaded and is left untouched.

## Error handling

All public operations return `Result<_, resumo::Error>`. The error type distinguishes HTTP, filesystem, incomplete-body, stalled-transfer, and other failures.

Use `Error::is_retryable()` when you need to decide whether another call may resume the same partial transfer:

```rust
match downloader.download(url, path).await {
    Ok(report) => println!("Downloaded {} bytes", report.bytes),
    Err(error) if error.is_retryable() => {
        eprintln!("Transfer interrupted; partial data is available for a later retry: {error}");
    }
    Err(error) => return Err(error.into()),
}
```

## Development

```bash
git clone https://github.com/p1mo/resumo.git
cd resumo

cargo check
cargo test
cargo fmt -- --check
```

## License

`resumo` is dual-licensed. You may choose either:

- [MIT License](LICENSE_MIT)
- [Apache License, Version 2.0](LICENSE_APACHE-2.0)

---

<div align="center">

Built for transfers that don't give up halfway.

[**crates.io**](https://crates.io/crates/resumo) · [**Documentation**](https://docs.rs/resumo) · [**Issues**](https://github.com/p1mo/resumo/issues)

</div>
