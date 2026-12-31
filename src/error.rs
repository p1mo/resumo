use std::io;
use std::time::Duration;

use reqwest::StatusCode;

/// Failure of a download attempt.
///
/// Retryable variants ([`Error::is_retryable`]) leave a partial file and a
/// state sidecar, so calling [`crate::Downloader::download`] again resumes.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Filesystem failure while reading or writing the partial file or state.
    #[error(transparent)]
    Io(#[from] io::Error),

    /// HTTP client failure (connect, protocol, or a dropped body).
    #[error(transparent)]
    Http(#[from] reqwest::Error),

    /// Non-success status that is not a handled range response.
    #[error("unexpected HTTP status {0}")]
    Status(StatusCode),

    /// The body ended before the server's advertised length.
    #[error("incomplete download: expected {expected} bytes, got {got}")]
    Incomplete { expected: u64, got: u64 },

    /// The server closed a successful response without sending any bytes and
    /// without a `Content-Length: 0`.
    #[error("downloaded file is empty")]
    Empty,

    /// `ETag` / `Last-Modified` no longer matches the partial file.
    #[error("remote resource changed; the partial download was discarded")]
    RemoteChanged,

    /// The server ignored `Range` after advertising byte ranges.
    #[error("server ignored range request")]
    RangesIgnored,

    /// No response headers or body bytes arrived within the stall timeout.
    #[error("download stalled for {0:?}")]
    Stalled(Duration),

    /// A sibling segment failed and this worker was asked to stop.
    #[error("download cancelled")]
    Cancelled,

    /// A blocking worker panicked.
    #[error("worker failed: {0}")]
    Worker(String),

    /// [`crate::init_tracing`] was called twice.
    #[error("tracing subscriber is already installed")]
    TracingInitialized,

    /// State or a header was present but not usable.
    #[error("{0}")]
    Invalid(&'static str),
}

impl Error {
    /// `true` when a later [`crate::Downloader::download`] call can continue
    /// the same partial file.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Stalled(_) | Self::Incomplete { .. } => true,
            Self::Http(error) => {
                error.is_timeout()
                    || error.is_connect()
                    || error.is_body()
                    || error.is_decode()
                    || error.is_request()
            }
            Self::Status(code) => {
                matches!(code.as_u16(), 408 | 425 | 429 | 500 | 502 | 503 | 504)
            }
            Self::Io(error) => matches!(
                error.kind(),
                io::ErrorKind::Interrupted
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ),
            Self::RemoteChanged
            | Self::RangesIgnored
            | Self::Empty
            | Self::Cancelled
            | Self::Worker(_)
            | Self::TracingInitialized
            | Self::Invalid(_) => false,
        }
    }
}
