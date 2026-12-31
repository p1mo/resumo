//! Optional progress: silent, a single tracing line, or a bounded channel.
//!
//! The transfer never blocks on a slow consumer. Intermediate updates use
//! [`tokio::sync::mpsc::Sender::try_send`]. The terminal update waits at most
//! 250ms so completion is not lost when the queue is briefly full.

use std::fmt;
use std::io::{self, IsTerminal};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tracing_core::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::fmt::format::{Format, FormatEvent, FormatFields, Full, Writer};
use tracing_subscriber::fmt::time::Uptime;
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;

use crate::error::Error;

const PROGRESS_TARGET: &str = "download_progress";
const BAR_WIDTH: usize = 40;
const TERMINAL_SEND_TIMEOUT: Duration = Duration::from_millis(250);

/// Where progress goes. The default is [`Progress::Off`].
#[derive(Clone)]
pub enum Progress {
    /// No progress output.
    Off,
    /// `INFO` events on the `download_progress` target.
    ///
    /// [`init_tracing`] renders them as one terminal line. Any other
    /// subscriber still receives the events, as normal log lines.
    Tracing,
    /// Structured updates. Create the pair with [`progress_channel`].
    Channel(tokio::sync::mpsc::Sender<ProgressUpdate>),
}

/// What the current update means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Bytes are still moving.
    Downloading,
    /// The destination file is complete.
    Completed,
    /// This attempt stopped, and the partial file can be resumed.
    Interrupted,
    /// This attempt stopped, and resuming is not possible.
    Failed,
}

impl Phase {
    /// Completed, interrupted, and failed updates end the attempt.
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Downloading)
    }

    fn detail(self) -> &'static str {
        match self {
            Self::Downloading => "downloading",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted - resume available",
            Self::Failed => "failed",
        }
    }
}

/// One progress sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressUpdate {
    /// Destination file name, not the full URL.
    pub name: String,
    /// Bytes committed to the partial file, including resumed bytes.
    pub downloaded: u64,
    /// Remote object size when the server advertised one.
    pub total: Option<u64>,
    /// Bytes written during this attempt (excludes resumed bytes).
    pub session_bytes: u64,
    /// Average throughput of this attempt.
    pub bytes_per_sec: u64,
    /// Time since this attempt started.
    pub elapsed: Duration,
    /// Remaining time at the current average. `None` when the size or rate is unknown.
    pub eta: Option<Duration>,
    /// Lifecycle of this attempt.
    pub phase: Phase,
}

impl ProgressUpdate {
    /// `downloaded / total` in `0.0..=1.0`, when `total` is known and non-zero.
    pub fn fraction(&self) -> Option<f64> {
        let total = self.total.filter(|total| *total > 0)?;
        Some((self.downloaded as f64 / total as f64).clamp(0.0, 1.0))
    }
}

/// Bounded queue of progress updates.
///
/// Capacity is clamped to at least 1. Intermediate samples are dropped when
/// the queue is full; the terminal sample waits briefly.
pub fn progress_channel(
    capacity: usize,
) -> (
    tokio::sync::mpsc::Sender<ProgressUpdate>,
    tokio::sync::mpsc::Receiver<ProgressUpdate>,
) {
    tokio::sync::mpsc::channel(capacity.max(1))
}

pub(crate) fn sample(
    name: &str,
    downloaded: u64,
    total: Option<u64>,
    session_bytes: u64,
    elapsed: Duration,
    phase: Phase,
) -> ProgressUpdate {
    let elapsed_secs = elapsed.as_secs_f64().max(0.001);
    let bytes_per_sec = (session_bytes as f64 / elapsed_secs) as u64;
    let eta = total.and_then(|total| {
        let remaining = total.saturating_sub(downloaded);
        if bytes_per_sec == 0 {
            None
        } else {
            Some(Duration::from_secs_f64(
                remaining as f64 / bytes_per_sec as f64,
            ))
        }
    });
    ProgressUpdate {
        name: name.to_owned(),
        downloaded,
        total,
        session_bytes,
        bytes_per_sec,
        elapsed,
        eta,
        phase,
    }
}

pub(crate) async fn emit(progress: &Progress, update: ProgressUpdate) {
    match progress {
        Progress::Off => {}
        Progress::Tracing => {
            let line = format_progress_line(&update);
            tracing::info!(
                target: PROGRESS_TARGET,
                line = line.as_str(),
                done = update.phase.is_terminal(),
                downloaded = update.downloaded,
                total = update.total.unwrap_or(0),
                bytes_per_sec = update.bytes_per_sec,
                phase = update.phase.detail(),
            );
        }
        Progress::Channel(sender) => {
            if update.phase.is_terminal() {
                let _ = tokio::time::timeout(TERMINAL_SEND_TIMEOUT, sender.send(update)).await;
            } else {
                let _ = sender.try_send(update);
            }
        }
    }
}

pub(crate) fn format_progress_line(update: &ProgressUpdate) -> String {
    let speed = format!("{}/s", format_bytes(update.bytes_per_sec));
    if let Some(total) = update.total.filter(|size| *size > 0) {
        let percent = (update.downloaded as f64 / total as f64 * 100.0).clamp(0.0, 100.0);
        let filled = (percent / 100.0 * BAR_WIDTH as f64).floor() as usize;
        let filled = filled.min(BAR_WIDTH);
        let bar = format!("{}{}", "#".repeat(filled), "-".repeat(BAR_WIDTH - filled));
        let eta = update
            .eta
            .map(|eta| format_duration(eta.as_secs()))
            .unwrap_or_else(|| "--:--".to_owned());
        format!(
            "{} [{bar}] {percent:6.2}% {}/{} {speed} ETA {eta} | {}",
            update.name,
            format_bytes(update.downloaded),
            format_bytes(total),
            update.phase.detail(),
        )
    } else {
        let spinner = ['|', '/', '-', '\\'][(update.elapsed.as_secs() % 4) as usize];
        format!(
            "{} [{spinner}] {} downloaded {speed} elapsed {} | {}",
            update.name,
            format_bytes(update.downloaded),
            format_duration(update.elapsed.as_secs()),
            update.phase.detail(),
        )
    }
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{size:.2} {}", UNITS[unit])
    }
}

fn format_duration(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;
    if hours > 0 {
        format!("{hours}h {minutes:02}m {seconds:02}s")
    } else {
        format!("{minutes:02}m {seconds:02}s")
    }
}

#[derive(Default)]
struct ProgressVisitor {
    line: Option<String>,
    done: bool,
}

impl Visit for ProgressVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "line" {
            self.line = Some(value.to_owned());
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "done" {
            self.done = value;
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "line" => {
                self.line = Some(format!("{value:?}").trim_matches('"').to_owned());
            }
            "done" => {
                self.done = format!("{value:?}") == "true";
            }
            _ => {}
        }
    }
}

/// Tracing formatter that paints download progress on a single terminal line.
///
/// Install it with [`init_tracing`], or pass it to
/// `tracing_subscriber::fmt().event_format(...)` together with
/// `with_writer(std::io::stderr)`.
pub struct ProgressFormat {
    normal: Format<Full, Uptime>,
    started_at: Instant,
    is_terminal: bool,
    progress_active: AtomicBool,
}

impl ProgressFormat {
    /// Formatter for a subscriber that writes to stderr.
    pub fn new() -> Self {
        let started_at = Instant::now();
        let normal = tracing_subscriber::fmt::format()
            .with_target(false)
            .with_timer(Uptime::from(started_at))
            .with_level(true);
        Self {
            normal,
            started_at,
            is_terminal: io::stderr().is_terminal(),
            progress_active: AtomicBool::new(false),
        }
    }
}

impl Default for ProgressFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl<S, N> FormatEvent<S, N> for ProgressFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        if event.metadata().target() != PROGRESS_TARGET {
            if self.is_terminal && self.progress_active.swap(false, Ordering::AcqRel) {
                writer.write_str("\r\x1b[2K")?;
            }
            return self.normal.format_event(ctx, writer, event);
        }

        let mut visitor = ProgressVisitor::default();
        event.record(&mut visitor);
        let Some(line) = visitor.line else {
            return self.normal.format_event(ctx, writer, event);
        };

        if self.is_terminal {
            writer.write_str("\r\x1b[2K")?;
        }

        let elapsed = self.started_at.elapsed();
        let ansi = writer.has_ansi_escapes();
        if ansi {
            writer.write_str("\x1b[2m")?;
        }
        write!(
            writer,
            "{:4}.{:09}s",
            elapsed.as_secs(),
            elapsed.subsec_nanos()
        )?;
        if ansi {
            writer.write_str("\x1b[0m")?;
        }
        writer.write_char(' ')?;
        if ansi {
            writer.write_str("\x1b[32m INFO\x1b[0m ")?;
        } else {
            writer.write_str(" INFO ")?;
        }
        writer.write_str(&line)?;

        if self.is_terminal {
            if visitor.done {
                writer.write_char('\n')?;
                self.progress_active.store(false, Ordering::Release);
            } else {
                self.progress_active.store(true, Ordering::Release);
            }
        } else {
            writer.write_char('\n')?;
            self.progress_active.store(false, Ordering::Release);
        }
        Ok(())
    }
}

/// Install a stderr subscriber that renders download progress as one line.
///
/// # Errors
///
/// Returns [`Error::TracingInitialized`] when a global subscriber already exists.
pub fn init_tracing() -> Result<(), Error> {
    tracing_subscriber::fmt()
        .event_format(ProgressFormat::new())
        .with_writer(io::stderr)
        .with_max_level(tracing::Level::INFO)
        .try_init()
        .map_err(|_| Error::TracingInitialized)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_size_renders_a_bar() {
        let update = sample(
            "file.bin",
            512,
            Some(1024),
            512,
            Duration::from_secs(1),
            Phase::Downloading,
        );
        let line = format_progress_line(&update);
        assert!(line.contains("file.bin"));
        assert!(line.contains("50.00%"));
        assert!(line.contains("downloading"));
        assert!((update.fraction().unwrap() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn unknown_size_uses_a_spinner() {
        let update = sample(
            "file.bin",
            10,
            None,
            10,
            Duration::from_secs(2),
            Phase::Downloading,
        );
        let line = format_progress_line(&update);
        assert!(line.contains("downloaded"));
        assert!(update.fraction().is_none());
        assert!(update.eta.is_none());
    }
}
