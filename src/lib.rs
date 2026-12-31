//! Resumable HTTP downloads.
//!
//! Compared with a single-connection copy that flushes every few kilobytes,
//! this crate:
//!
//! - coalesces body chunks into 512 KiB writes and runs those writes off the
//!   async runtime
//! - syncs the file when the download finishes, not every megabyte
//! - opens several HTTP/1 connections for large objects that advertise
//!   `Accept-Ranges: bytes`
//! - retries stall and disconnect from the last committed offset
//!
//! Progress is off unless you opt in. [`DownloadOptions::status`] calls your
//! function and [`DownloadOptions::channel`] pushes [`ProgressUpdate`] values
//! for your own UI. The `tracing` feature adds `DownloadOptions::tracing`,
//! which emits events for your own subscriber.
//!
//! # Example
//!
//! ```no_run
//! use resumo::{download, print_status, DownloadOptions};
//!
//! # async fn example() -> Result<(), resumo::Error> {
//! let report = download(
//!     "https://example.com/file.bin",
//!     "file.bin",
//!     DownloadOptions::status(|status| print_status(&status)),
//! )
//! .await?;
//! assert!(report.bytes > 0);
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod engine;
mod error;
mod http;
mod progress;
mod state;

pub use error::Error;
#[cfg(feature = "tracing")]
pub use progress::ProgressWriter;
pub use progress::{print_status, progress_channel, Phase, Progress, ProgressUpdate};

use std::path::Path;
use std::time::Duration;

use reqwest::Client;

/// Bytes written by one [`Downloader::download`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DownloadReport {
    /// Size of the destination file after a successful call.
    pub bytes: u64,
    /// Bytes already on disk when this call started.
    pub resumed_bytes: u64,
    /// Range requests used. `0` when the file was already present.
    pub connections: usize,
}

/// Knobs for one transfer. Fields are public; unknown fields are not required.
#[derive(Clone)]
pub struct DownloadOptions {
    /// Where progress is reported. Default: [`Progress::Off`].
    pub progress: Progress,
    /// Parallel range requests. `0` picks 1–8 from the object size.
    pub concurrency: usize,
    /// Skip parallel ranges below this size unless the server cannot resume.
    pub parallel_threshold: u64,
    /// Extra attempts after a stall, disconnect, or temporary server error
    /// with no forward progress.
    /// `0` tries once.
    pub retries: u32,
    /// Maximum quiet time while waiting for response headers or a body chunk.
    pub stall_timeout: Duration,
    /// Minimum time between progress samples.
    pub progress_interval: Duration,
    /// `fsync` every this many newly written bytes.
    ///
    /// `None` syncs once, at the end. That is process-crash safe (bytes sit in
    /// the kernel page cache) and much faster than syncing every megabyte.
    /// Set this only when you also need to survive power loss mid-download.
    /// The resume state then records only bytes that are already synced.
    pub sync_interval: Option<u64>,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            progress: Progress::Off,
            concurrency: 0,
            parallel_threshold: 8 * 1024 * 1024,
            retries: 4,
            stall_timeout: Duration::from_secs(30),
            progress_interval: Duration::from_millis(100),
            sync_interval: None,
        }
    }
}

impl DownloadOptions {
    /// Progress bar through the `download_progress` tracing target.
    #[cfg(feature = "tracing")]
    pub fn tracing() -> Self {
        Self {
            progress: Progress::Tracing,
            ..Self::default()
        }
    }

    /// Structured progress for a caller-owned UI.
    ///
    /// Build the queue with [`progress_channel`]. Intermediate updates are
    /// dropped if the receiver falls behind; the terminal update is not.
    pub fn channel(sender: tokio::sync::mpsc::Sender<ProgressUpdate>) -> Self {
        Self {
            progress: Progress::Channel(sender),
            ..Self::default()
        }
    }

    /// Set the parallel connection count. `0` means automatic.
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Smallest object that may use more than one connection.
    pub fn with_parallel_threshold(mut self, bytes: u64) -> Self {
        self.parallel_threshold = bytes;
        self
    }

    pub fn status<F>(status: F) -> Self
    where
        F: Fn(ProgressUpdate) + Send + Sync + 'static,
    {
        Self::default().with_status(status)
    }

    pub fn with_status<F>(self, status: F) -> Self
    where
        F: Fn(ProgressUpdate) + Send + Sync + 'static,
    {
        self.with_progress(Progress::Status(std::sync::Arc::new(status)))
    }

    /// Replace the progress sink.
    pub fn with_progress(mut self, progress: Progress) -> Self {
        self.progress = progress;
        self
    }
}

/// HTTP client reused across downloads.
///
/// The client built by [`Downloader::new`] is HTTP/1.1 with Nagle disabled.
/// Parallel ranges then get independent TCP connections instead of sharing one
/// HTTP/2 congestion window. Pass your own client to [`Downloader::with_client`]
/// when you need different TLS, proxy, or protocol settings.
#[derive(Clone)]
pub struct Downloader {
    client: Client,
}

impl Downloader {
    /// Build a client tuned for bulk transfer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`] when the TLS backend fails to initialize.
    pub fn new() -> Result<Self, Error> {
        let client = Client::builder()
            .user_agent(concat!(
                env!("CARGO_PKG_NAME"),
                "/",
                env!("CARGO_PKG_VERSION")
            ))
            .tcp_nodelay(true)
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .tcp_keepalive(Duration::from_secs(30))
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::limited(10))
            .build()?;
        Ok(Self { client })
    }

    /// Reuse an existing client.
    ///
    /// The client should send `accept-encoding: identity` itself or leave
    /// compression disabled. Compressed bodies break byte ranges.
    pub fn with_client(client: Client) -> Self {
        Self { client }
    }

    /// Borrow the underlying client.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Download `url` to `destination`, resuming a partial file when one exists.
    ///
    /// A non-empty destination is left untouched. Progress is silent; use
    /// [`Self::download_with`] to opt into progress reporting.
    ///
    /// # Errors
    ///
    /// Network, filesystem, and truncated-body failures. Retryable errors keep
    /// `destination.part` and `destination.state.json`.
    pub async fn download(
        &self,
        url: &str,
        destination: impl AsRef<Path>,
    ) -> Result<DownloadReport, Error> {
        self.download_with(url, destination, DownloadOptions::default())
            .await
    }

    /// [`Self::download`] with explicit parallelism and progress.
    ///
    /// # Errors
    ///
    /// See [`Self::download`].
    pub async fn download_with(
        &self,
        url: &str,
        destination: impl AsRef<Path>,
        options: DownloadOptions,
    ) -> Result<DownloadReport, Error> {
        engine::download(&self.client, url, destination.as_ref(), &options).await
    }
}

/// Download one URL with a fresh client.
///
/// Prefer [`Downloader`] when transferring more than one file.
///
/// # Errors
///
/// See [`Downloader::download`]. Building the client can also fail.
pub async fn download(
    url: &str,
    destination: impl AsRef<Path>,
    options: DownloadOptions,
) -> Result<DownloadReport, Error> {
    Downloader::new()?
        .download_with(url, destination, options)
        .await
}
