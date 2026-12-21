# fast_downloader

Resumable HTTP download library. Silent unless you opt into a tracing progress
bar or a channel of structured updates.

```rust
use fast_downloader::{progress_channel, DownloadOptions, Downloader};

let downloader = Downloader::new()?;

// Quiet.
downloader.download(url, path).await?;

// One-line bar. Call `init_tracing()` once at startup.
downloader
    .download_with(url, path, DownloadOptions::tracing())
    .await?;

// Your own UI. Intermediate ticks are dropped if the receiver is slow.
let (tx, mut rx) = progress_channel(16);
let task = downloader.download_with(url, path, DownloadOptions::channel(tx));
```

Large objects that send `Accept-Ranges: bytes` are split across several HTTP/1
connections. Writes are coalesced to 512 KiB and moved off the async runtime.
The partial file is synced once at the end, not every megabyte. A stall or a
short body keeps `*.part` plus `*.state.json` so the next call resumes.
