//! Optional progress: silent, a single tracing line, or a bounded channel.
//!
//! The transfer never blocks on a slow consumer. Intermediate updates use
//! [`tokio::sync::mpsc::Sender::try_send`]. The terminal update waits at most
//! 250ms so completion is not lost when the queue is briefly full.

#[cfg(feature = "tracing")]
use std::cell::RefCell;
use std::io::{self, IsTerminal, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "tracing")]
const PROGRESS_TARGET: &str = "download_progress";
const BAR_WIDTH: usize = 40;
const MIN_BAR_WIDTH: usize = 10;
#[cfg(feature = "tracing")]
const MIN_PREFIXED_WIDTH: usize = 24;
const TERMINAL_SEND_TIMEOUT: Duration = Duration::from_millis(250);

static DRAWN_WIDTH: AtomicUsize = AtomicUsize::new(0);

#[cfg(feature = "tracing")]
thread_local! {
    static CURRENT: RefCell<Option<(String, ProgressUpdate)>> = const { RefCell::new(None) };
}

/// Where progress goes. The default is [`Progress::Off`].
#[derive(Clone)]
#[non_exhaustive]
pub enum Progress {
    /// No progress output.
    Off,
    /// `INFO` events on the `download_progress` target.
    ///
    /// A subscriber writing through `ProgressWriter` renders them as one
    /// terminal line. Any other writer receives them as normal log lines.
    #[cfg(feature = "tracing")]
    Tracing,
    /// Structured updates. Create the pair with [`progress_channel`].
    Channel(tokio::sync::mpsc::Sender<ProgressUpdate>),
    Status(Arc<dyn Fn(ProgressUpdate) + Send + Sync>),
}

/// What the current update means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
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
#[non_exhaustive]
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
            Duration::try_from_secs_f64(remaining as f64 / bytes_per_sec as f64).ok()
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
        Progress::Status(status) => status(update),
        #[cfg(feature = "tracing")]
        Progress::Tracing => emit_event(update),
        Progress::Channel(sender) => {
            if update.phase.is_terminal() {
                let _ = tokio::time::timeout(TERMINAL_SEND_TIMEOUT, sender.send(update)).await;
            } else {
                let _ = sender.try_send(update);
            }
        }
    }
}

#[cfg(feature = "tracing")]
fn emit_event(update: ProgressUpdate) {
    let line = format_progress_line(&update, None);
    CURRENT.with_borrow_mut(|current| *current = Some((line.clone(), update)));
    tracing::info!(target: PROGRESS_TARGET, "{line}");
    CURRENT.with_borrow_mut(|current| *current = None);
}

pub fn print_status(update: &ProgressUpdate) {
    let columns = terminal_columns();
    let line = format_progress_line(update, columns);
    let (text, width) = redraw(&line, columns);
    let end = if update.phase.is_terminal() {
        DRAWN_WIDTH.store(0, Ordering::Release);
        "\n"
    } else {
        DRAWN_WIDTH.store(width, Ordering::Release);
        ""
    };
    let mut stderr = io::stderr().lock();
    let _ = write!(stderr, "\r{text}{end}");
    let _ = stderr.flush();
}

fn terminal_columns() -> Option<usize> {
    if !io::stderr().is_terminal() {
        return None;
    }
    terminal_size::terminal_size_of(io::stderr())
        .map(|(width, _)| usize::from(width.0).saturating_sub(1))
}

fn redraw(line: &str, columns: Option<usize>) -> (String, usize) {
    let limit = columns.unwrap_or(usize::MAX);
    let mut text = String::new();
    let mut width = 0;
    for character in line.chars() {
        let next = width + char_width(character);
        if next > limit {
            break;
        }
        text.push(character);
        width = next;
    }
    let padding = DRAWN_WIDTH
        .load(Ordering::Acquire)
        .min(limit)
        .saturating_sub(width);
    text.extend(std::iter::repeat_n(' ', padding));
    (text, width)
}

fn char_width(character: char) -> usize {
    if character.is_ascii() {
        1
    } else {
        2
    }
}

fn text_width(text: &str) -> usize {
    text.chars().map(char_width).sum()
}

fn shorten(name: &str, room: usize) -> String {
    if text_width(name) <= room {
        return name.to_owned();
    }
    let mut short = String::new();
    let mut width = 3;
    for character in name.chars() {
        width += char_width(character);
        if width > room {
            break;
        }
        short.push(character);
    }
    short.push_str("...");
    short
}

pub(crate) fn format_progress_line(update: &ProgressUpdate, columns: Option<usize>) -> String {
    let columns = columns.unwrap_or(usize::MAX);
    let speed = format!("{}/s", format_bytes(update.bytes_per_sec));
    let phase = update.phase.detail();
    let name = &update.name;
    if let Some(total) = update.total.filter(|size| *size > 0) {
        let percent = (update.downloaded as f64 / total as f64 * 100.0).clamp(0.0, 100.0);
        let eta = update
            .eta
            .map(|eta| format_duration(eta.as_secs()))
            .unwrap_or_else(|| "--:--".to_owned());
        let full = format!(
            "{percent:6.2}% {}/{} {speed} ETA {eta} | {phase}",
            format_bytes(update.downloaded),
            format_bytes(total),
        );
        let short = if update.phase.is_terminal() {
            format!("{percent:.0}% {phase}")
        } else {
            format!("{percent:.0}% {speed} ETA {eta}")
        };
        for tail in [&full, &short] {
            let room = columns.saturating_sub(text_width(name) + text_width(tail) + 4);
            if room >= MIN_BAR_WIDTH {
                let width = room.min(BAR_WIDTH);
                let filled = (percent / 100.0 * width as f64).floor() as usize;
                let filled = filled.min(width);
                let bar = format!("{}{}", "#".repeat(filled), "-".repeat(width - filled));
                return format!("{name} [{bar}] {tail}");
            }
        }
        let tail = if text_width(name) + text_width(&short) < columns {
            short
        } else {
            format!("{percent:.0}%")
        };
        let name = shorten(name, columns.saturating_sub(text_width(&tail) + 1));
        format!("{name} {tail}")
    } else {
        let spinner = ['|', '/', '-', '\\'][(update.elapsed.as_secs() % 4) as usize];
        let tail = format!(
            "{} downloaded {speed} elapsed {} | {phase}",
            format_bytes(update.downloaded),
            format_duration(update.elapsed.as_secs()),
        );
        let name = shorten(name, columns.saturating_sub(text_width(&tail) + 5));
        format!("{name} [{spinner}] {tail}")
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

#[cfg(feature = "tracing")]
#[derive(Debug, Default, Clone, Copy)]
pub struct ProgressWriter;

#[cfg(feature = "tracing")]
impl ProgressWriter {
    pub fn new() -> Self {
        Self
    }
}

#[cfg(feature = "tracing")]
impl Write for ProgressWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let event = String::from_utf8_lossy(buffer);
        let columns = terminal_columns();
        let mut stderr = io::stderr().lock();
        CURRENT.with_borrow(|current| {
            let drawn = DRAWN_WIDTH.load(Ordering::Acquire);
            let (output, drawn) = compose(&event, current.as_ref(), columns, drawn);
            DRAWN_WIDTH.store(drawn, Ordering::Release);
            stderr.write_all(output.as_bytes())
        })?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()
    }
}

#[cfg(feature = "tracing")]
fn compose(
    event: &str,
    current: Option<&(String, ProgressUpdate)>,
    columns: Option<usize>,
    drawn: usize,
) -> (String, usize) {
    let Some((line, update)) = current else {
        if drawn == 0 {
            return (event.to_owned(), 0);
        }
        return (format!("\r{:drawn$}\r{event}", ""), 0);
    };
    let mut row = event.trim_end_matches('\n').to_owned();
    if let Some(columns) = columns {
        let prefix = visible_width(&row).saturating_sub(text_width(line));
        row = if prefix + MIN_PREFIXED_WIDTH > columns {
            format_progress_line(update, Some(columns))
        } else {
            let fitted = format_progress_line(update, Some(columns - prefix));
            row.replacen(line.as_str(), &fitted, 1)
        };
    }
    let width = visible_width(&row);
    let padding = drawn
        .min(columns.unwrap_or(usize::MAX))
        .saturating_sub(width);
    if update.phase.is_terminal() {
        (format!("\r{row}{:padding$}\n", ""), 0)
    } else {
        (format!("\r{row}{:padding$}", ""), width)
    }
}

#[cfg(feature = "tracing")]
fn visible_width(text: &str) -> usize {
    let mut width = 0;
    let mut escape = false;
    for character in text.chars() {
        if escape {
            escape = !character.is_ascii_alphabetic();
        } else if character == '\x1b' {
            escape = true;
        } else {
            width += char_width(character);
        }
    }
    width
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
        let line = format_progress_line(&update, None);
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
        let line = format_progress_line(&update, None);
        assert!(line.contains("downloaded"));
        assert!(update.fraction().is_none());
        assert!(update.eta.is_none());
    }

    #[test]
    fn narrow_terminals_keep_one_row() {
        let name = "a-very-long-archive-name-for-testing.tar.zst";
        for total in [Some(u64::MAX), None] {
            let update = sample(
                name,
                512,
                total,
                512,
                Duration::from_secs(1),
                Phase::Downloading,
            );
            for columns in [40, 55, 80, 120] {
                let line = format_progress_line(&update, Some(columns));
                let (text, width) = redraw(&line, Some(columns));
                assert!(width <= columns && !text.contains('\n'), "{text}");
            }
        }
    }

    #[cfg(feature = "tracing")]
    #[test]
    fn progress_events_are_fitted_and_redrawn() {
        let update = sample(
            "file.bin",
            512,
            Some(1024),
            512,
            Duration::from_secs(1),
            Phase::Downloading,
        );
        let line = format_progress_line(&update, None);
        let event = format!("\x1b[2m12:00:00\x1b[0m  INFO download_progress: {line}\n");
        let current = (line, update);
        let (output, drawn) = compose(&event, Some(&current), Some(80), 0);
        assert!(
            output.starts_with('\r') && !output.contains('\n'),
            "{output}"
        );
        assert!(
            output.contains("download_progress") && drawn <= 80,
            "{output}"
        );

        let (output, drawn) = compose("warning\n", None, Some(80), drawn);
        assert!(output.ends_with("\rwarning\n"), "{output}");
        assert_eq!(drawn, 0);
    }
}
