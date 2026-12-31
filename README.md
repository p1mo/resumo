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

`resumo` is an async Rust library for HTTP downloads that resume where they stopped.

## Features

- ⏯️ Resume interrupted downloads
- ⚡ Parallel range requests with automatic connection count
- 🪶 Body chunks written to disk without extra copies on Linux and macOS
- 🧵 Cloneable `Downloader` for concurrent tasks
- 🔁 Retries for stalls, disconnects and temporary server errors
- 🛡️ `ETag` / `Last-Modified` checks against changed remote files
- 📊 Progress through a callback, a channel or `tracing`
- 📟 One-line progress bar that fits the terminal
- 💾 Optional periodic disk syncing
- 🔌 Bring your own `reqwest::Client`
- 🦀 No unsafe code, Rust 1.85+

## Installation

```toml
[dependencies]
resumo = "0.2"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

| Feature | Default | Adds |
| --- | --- | --- |
| `tracing` | off | `DownloadOptions::tracing`, `Progress::Tracing`, `ProgressWriter` |

## Examples

### Download a file

```rust
use resumo::Downloader;

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    let report = Downloader::new()?
        .download("https://example.com/archive.zip", "archive.zip")
        .await?;

    println!("{} bytes, {} resumed", report.bytes, report.resumed_bytes);
    Ok(())
}
```

### One-off download with a progress bar

```rust
use resumo::{download, print_status, DownloadOptions};

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    let options = DownloadOptions::status(|status| print_status(&status));
    download("https://example.com/archive.zip", "archive.zip", options).await?;
    Ok(())
}
```

### Status function

```rust
use resumo::{download, DownloadOptions, ProgressUpdate};

fn status(status: ProgressUpdate) {
    if let Some(fraction) = status.fraction() {
        eprint!("\r{} {:.0}%", status.name, fraction * 100.0);
    }
}

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    let options = DownloadOptions::status(status);
    download("https://example.com/archive.zip", "archive.zip", options).await?;
    Ok(())
}
```

### Channel

```rust
use resumo::{print_status, progress_channel, DownloadOptions, Downloader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (sender, mut receiver) = progress_channel(32);
    let downloader = Downloader::new()?;

    let task = tokio::spawn(async move {
        let options = DownloadOptions::channel(sender);
        downloader
            .download_with("https://example.com/archive.zip", "archive.zip", options)
            .await
    });

    while let Some(update) = receiver.recv().await {
        print_status(&update);
    }

    task.await??;
    Ok(())
}
```

### Tracing

```toml
[dependencies]
resumo = { version = "0.2", features = ["tracing"] }
tracing-subscriber = "0.3"
```

```rust
use resumo::{download, DownloadOptions, ProgressWriter};

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    tracing_subscriber::fmt()
        .with_writer(ProgressWriter::new)
        .with_target(false)
        .init();

    let options = DownloadOptions::tracing();
    download("https://example.com/archive.zip", "archive.zip", options).await?;
    Ok(())
}
```

Events use the `download_progress` target at `INFO`. The one-line redraw needs `ProgressWriter` on a blocking writer.

### Options

```rust
use std::time::Duration;

use resumo::{download, DownloadOptions};

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    let options = DownloadOptions {
        concurrency: 4,
        retries: 6,
        stall_timeout: Duration::from_secs(45),
        sync_interval: Some(64 * 1024 * 1024),
        ..DownloadOptions::default()
    };

    download("https://example.com/archive.zip", "archive.zip", options).await?;
    Ok(())
}
```

### Several files

```rust
use resumo::Downloader;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let downloader = Downloader::new()?;
    let mut tasks = tokio::task::JoinSet::new();

    for name in ["a.bin", "b.bin", "c.bin"] {
        let downloader = downloader.clone();
        tasks.spawn(async move {
            let url = format!("https://example.com/{name}");
            downloader.download(&url, name).await
        });
    }

    while let Some(result) = tasks.join_next().await {
        println!("{} bytes", result??.bytes);
    }
    Ok(())
}
```

### Error handling

```rust
use resumo::Downloader;

#[tokio::main]
async fn main() -> Result<(), resumo::Error> {
    let downloader = Downloader::new()?;

    match downloader
        .download("https://example.com/archive.zip", "archive.zip")
        .await
    {
        Ok(report) => println!("{} bytes", report.bytes),
        Err(error) if error.is_retryable() => eprintln!("run again to resume: {error}"),
        Err(error) => return Err(error),
    }
    Ok(())
}
```

### Custom client

Add `reqwest` to your dependencies and leave response compression off.

```rust
use resumo::Downloader;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder()
        .user_agent("my-app/1.0")
        .build()?;
    let downloader = Downloader::with_client(client);
    Ok(())
}
```

## Public API

### Functions

| Item | Description |
| --- | --- |
| `download(url, destination, options)` | One download with a fresh client |
| `progress_channel(capacity)` | Bounded sender and receiver for updates |
| `print_status(&update)` | Draws one update on a single stderr line |

### `Downloader`

| Method | Description |
| --- | --- |
| `new()` | Client tuned for bulk transfer |
| `with_client(client)` | Uses your `reqwest::Client` |
| `client()` | Borrows the client |
| `download(url, destination)` | Downloads with default options |
| `download_with(url, destination, options)` | Downloads with your options |

### `DownloadOptions`

| Field | Default | Description |
| --- | --- | --- |
| `progress` | `Progress::Off` | Where updates go |
| `concurrency` | `0` | `0` picks 1–8, otherwise clamped to 1–32 |
| `parallel_threshold` | 8 MiB | Smallest size for parallel ranges |
| `retries` | `4` | Extra attempts without forward progress |
| `stall_timeout` | 30 s | Longest wait for headers or body data |
| `progress_interval` | 100 ms | Time between updates, at least 50 ms |
| `sync_interval` | `None` | Sync every N bytes, `None` syncs at the end |

| Method | Description |
| --- | --- |
| `default()` | Silent download |
| `status(function)` | Updates go to your function, which should return quickly |
| `channel(sender)` | Updates go to a channel, slow receivers miss samples |
| `tracing()` | Updates become `tracing` events (feature `tracing`) |
| `with_status(function)` | Sets a status function |
| `with_progress(progress)` | Sets the `Progress` |
| `with_concurrency(count)` | Sets `concurrency` |
| `with_parallel_threshold(bytes)` | Sets `parallel_threshold` |

### Types

| Type | Contents |
| --- | --- |
| `DownloadReport` | `bytes`, `resumed_bytes`, `connections` |
| `Progress` | `Off`, `Status`, `Channel`, `Tracing` |
| `ProgressUpdate` | `name`, `downloaded`, `total`, `session_bytes`, `bytes_per_sec`, `elapsed`, `eta`, `phase`, `fraction()` |
| `Phase` | `Downloading`, `Completed`, `Interrupted`, `Failed`, `is_terminal()` |
| `ProgressWriter` | Writer for your subscriber (feature `tracing`) |
| `Error` | `Io`, `Http`, `Status`, `Incomplete`, `Empty`, `RemoteChanged`, `RangesIgnored`, `Stalled`, `Cancelled`, `Worker`, `DestinationBusy`, `Invalid`, `is_retryable()` |

## How resuming works

```text
archive.zip.part        partial data
archive.zip.state.json  resume state
```

- Both files are removed or renamed after success.
- A changed remote file discards the partial data.
- A non-empty destination file is left untouched.
- A second download to the same destination fails with `Error::DestinationBusy`. This does not cover other processes.
- Servers that ignore range requests are downloaded with one connection.
- The state file stores the URL as given, including any query tokens.
- Parallel ranges need a known size, `Accept-Ranges: bytes` and a strong `ETag` or `Last-Modified`.

## Changes

See [CHANGELOG.md](CHANGELOG.md).

## Development

```bash
cargo test
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --check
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
