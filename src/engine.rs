//! Parallel range transfer with a single-connection fallback.

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use reqwest::header::{ACCEPT_ENCODING, IF_RANGE, RANGE};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use tokio::sync::Mutex;
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::error::Error;
use crate::http::{
    accepts_byte_ranges, choose_concurrency, last_modified, parse_content_range,
    parse_unsatisfied_total, plan_segments, range_header, resume_validator, strong_etag,
    validators_match, SegmentPlan,
};
use crate::progress::{self, Phase};
use crate::state::{
    append_suffix, clear_partial, decide_resume, file_is_present, file_size, finalize_download,
    read_state, snapshot_state, write_state, Resume,
};
use crate::{DownloadOptions, DownloadReport, Progress};

const WRITE_BUFFER: usize = 512 * 1024;

static ACTIVE: std::sync::Mutex<BTreeSet<PathBuf>> = std::sync::Mutex::new(BTreeSet::new());

struct Claim(PathBuf);

impl Claim {
    fn new(destination: &Path) -> Result<Self, Error> {
        let path = std::path::absolute(destination)?;
        let mut active = ACTIVE.lock().unwrap_or_else(PoisonError::into_inner);
        if !active.insert(path.clone()) {
            return Err(Error::DestinationBusy);
        }
        Ok(Self(path))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut active = ACTIVE.lock().unwrap_or_else(PoisonError::into_inner);
        active.remove(&self.0);
    }
}

struct LiveSegment {
    start: u64,
    end: Option<u64>,
    cursor: AtomicU64,
    synced: AtomicU64,
}

impl LiveSegment {
    fn new(plan: SegmentPlan) -> Self {
        Self {
            start: plan.start,
            end: plan.end,
            cursor: AtomicU64::new(plan.cursor),
            synced: AtomicU64::new(plan.cursor),
        }
    }

    fn plan(&self) -> SegmentPlan {
        SegmentPlan {
            start: self.start,
            end: self.end,
            cursor: self.cursor.load(Ordering::Relaxed),
        }
    }

    fn synced_plan(&self) -> SegmentPlan {
        SegmentPlan {
            cursor: self.synced.load(Ordering::Relaxed),
            ..self.plan()
        }
    }

    fn is_complete(&self) -> bool {
        self.plan().is_complete()
    }
}

enum Attempt {
    Finished,
    Partial,
}

struct RetryBudget {
    limit: u32,
    without_progress: u32,
    failures: u32,
}

impl RetryBudget {
    fn new(limit: u32) -> Self {
        Self {
            limit,
            without_progress: 0,
            failures: 0,
        }
    }

    fn next_delay(&mut self, progressed: bool) -> Option<Duration> {
        self.failures += 1;
        self.without_progress = if progressed {
            0
        } else {
            self.without_progress + 1
        };
        if self.without_progress > self.limit || self.failures > self.limit.saturating_mul(8) {
            return None;
        }
        Some(Duration::from_millis(200 << self.failures.min(5)))
    }
}

struct Transfer {
    client: Client,
    url: String,
    partial: PathBuf,
    state_path: PathBuf,
    file: Arc<File>,
    downloaded: AtomicU64,
    session: AtomicU64,
    last_sync_mark: AtomicU64,
    etag: Option<String>,
    last_modified: Option<String>,
    total: Option<u64>,
    segments: Vec<Arc<LiveSegment>>,
    cancel: CancellationToken,
    options: DownloadOptions,
    persist_gate: Mutex<Instant>,
    name: String,
    started: Instant,
    resumed_bytes: AtomicU64,
    connections: usize,
}

pub(crate) async fn download(
    client: &Client,
    url: &str,
    destination: &Path,
    options: &DownloadOptions,
) -> Result<DownloadReport, Error> {
    let partial = append_suffix(destination, ".part");
    let state_path = append_suffix(destination, ".state.json");
    let _claim = Claim::new(destination)?;

    if destination.is_dir() {
        return Err(Error::Invalid("destination is a directory"));
    }

    if file_is_present(destination) {
        let bytes = file_size(destination).unwrap_or(0);
        let partial = partial.clone();
        let state_path = state_path.clone();
        blocking(move || clear_partial(&partial, &state_path)).await??;
        #[cfg(feature = "tracing")]
        tracing::debug!(
            path = %destination.display(),
            "file already exists, skipping download"
        );
        return Ok(DownloadReport {
            bytes,
            resumed_bytes: bytes,
            connections: 0,
        });
    }

    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    blocking(move || std::fs::create_dir_all(&parent)).await??;

    for round in 0..2 {
        match run_round(client, url, destination, &partial, &state_path, options).await {
            Err(Error::RemoteChanged) if round == 0 => {
                let partial = partial.clone();
                let state_path = state_path.clone();
                blocking(move || clear_partial(&partial, &state_path)).await??;
            }
            other => return other,
        }
    }
    Err(Error::RemoteChanged)
}

async fn run_round(
    client: &Client,
    url: &str,
    destination: &Path,
    partial: &Path,
    state_path: &Path,
    options: &DownloadOptions,
) -> Result<DownloadReport, Error> {
    let partial_buf = partial.to_path_buf();
    let state_buf = state_path.to_path_buf();
    let url_owned = url.to_owned();
    let resume = blocking(move || -> Result<Resume, Error> {
        let saved = read_state(&state_buf)?;
        Ok(decide_resume(&url_owned, &partial_buf, &state_buf, saved))
    })
    .await??;

    match resume {
        Resume::Finalize => finish_existing(partial, state_path, destination).await,
        Resume::Fresh => fresh(client, url, destination, partial, state_path, options).await,
        Resume::Continue {
            etag,
            last_modified,
            total_size,
            segments,
        } => {
            let transfer = open_transfer(
                client.clone(),
                url,
                partial,
                state_path,
                options,
                etag,
                last_modified,
                total_size,
                segments,
                false,
            )
            .await?;
            match drive(transfer, destination, run_segments).await {
                Err(Error::RangesIgnored) => {
                    single_connection(client, url, destination, partial, state_path, options).await
                }
                other => other,
            }
        }
    }
}

async fn single_connection(
    client: &Client,
    url: &str,
    destination: &Path,
    partial: &Path,
    state_path: &Path,
    options: &DownloadOptions,
) -> Result<DownloadReport, Error> {
    let partial_buf = partial.to_path_buf();
    let state_buf = state_path.to_path_buf();
    blocking(move || clear_partial(&partial_buf, &state_buf)).await??;
    let single = options.clone().with_concurrency(1);
    Box::pin(fresh(
        client,
        url,
        destination,
        partial,
        state_path,
        &single,
    ))
    .await
}

async fn finish_existing(
    partial: &Path,
    state_path: &Path,
    destination: &Path,
) -> Result<DownloadReport, Error> {
    let partial = partial.to_path_buf();
    let state_path = state_path.to_path_buf();
    let destination = destination.to_path_buf();
    let bytes = blocking(move || -> Result<u64, Error> {
        if !partial.exists() {
            File::create(&partial)?;
        }
        finalize_download(&partial, &state_path, &destination)?;
        Ok(file_size(&destination).unwrap_or(0))
    })
    .await??;
    Ok(DownloadReport {
        bytes,
        resumed_bytes: bytes,
        connections: 0,
    })
}

async fn fresh(
    client: &Client,
    url: &str,
    destination: &Path,
    partial: &Path,
    state_path: &Path,
    options: &DownloadOptions,
) -> Result<DownloadReport, Error> {
    let response = request_object(client, url, options).await?;
    let headers = response.headers().clone();
    let total = response.content_length();
    let etag = strong_etag(&headers);
    let modified = last_modified(&headers);
    let ranges = accepts_byte_ranges(&headers);
    let concurrency = choose_concurrency(total, options.concurrency);
    let parallel = ranges
        && resume_validator(etag.as_deref(), modified.as_deref()).is_some()
        && concurrency > 1
        && total.is_some_and(|bytes| bytes >= options.parallel_threshold && bytes > 0);

    if total == Some(0) {
        drop(response);
        return empty_file(url, destination, partial, state_path, etag, modified).await;
    }

    if parallel {
        let total = total.ok_or(Error::Invalid("parallel download without a length"))?;
        drop(response);
        let segments = plan_segments(total, concurrency);
        let transfer = open_transfer(
            client.clone(),
            url,
            partial,
            state_path,
            options,
            etag,
            modified,
            Some(total),
            segments,
            true,
        )
        .await?;
        return match drive(transfer, destination, run_segments).await {
            Err(Error::RangesIgnored) => {
                single_connection(client, url, destination, partial, state_path, options).await
            }
            other => other,
        };
    }

    let segments = vec![SegmentPlan {
        start: 0,
        end: total.and_then(|bytes| bytes.checked_sub(1)),
        cursor: 0,
    }];
    let transfer = open_transfer(
        client.clone(),
        url,
        partial,
        state_path,
        options,
        etag,
        modified,
        total,
        segments,
        true,
    )
    .await?;
    let transfer = Arc::new(transfer);
    let segment = Arc::clone(&transfer.segments[0]);
    let body = download_segment(Arc::clone(&transfer), segment, Some(response));
    drive_with(transfer, destination, body).await
}

async fn request_object(
    client: &Client,
    url: &str,
    options: &DownloadOptions,
) -> Result<Response, Error> {
    let mut retries = RetryBudget::new(options.retries);
    loop {
        let request = client.get(url).header(ACCEPT_ENCODING, "identity");
        let error = match send(request, options.stall_timeout).await {
            Ok(response) if response.status() == StatusCode::OK => return Ok(response),
            Ok(response) => Error::Status(response.status()),
            Err(error) => error,
        };
        if !error.is_retryable() {
            return Err(error);
        }
        let Some(backoff) = retries.next_delay(false) else {
            return Err(error);
        };
        tokio::time::sleep(backoff).await;
    }
}

async fn send(request: RequestBuilder, stall_timeout: Duration) -> Result<Response, Error> {
    match tokio::time::timeout(stall_timeout, request.send()).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(Error::Stalled(stall_timeout)),
    }
}

async fn empty_file(
    url: &str,
    destination: &Path,
    partial: &Path,
    state_path: &Path,
    etag: Option<String>,
    modified: Option<String>,
) -> Result<DownloadReport, Error> {
    let url = url.to_owned();
    let partial = partial.to_path_buf();
    let state_path = state_path.to_path_buf();
    let destination = destination.to_path_buf();
    blocking(move || -> Result<(), Error> {
        let file = File::create(&partial)?;
        file.sync_all()?;
        drop(file);
        let state = snapshot_state(
            &url,
            etag.as_deref(),
            modified.as_deref(),
            Some(0),
            true,
            &[],
        );
        write_state(&state_path, &state)?;
        finalize_download(&partial, &state_path, &destination)?;
        Ok(())
    })
    .await??;
    Ok(DownloadReport {
        bytes: 0,
        resumed_bytes: 0,
        connections: 1,
    })
}

#[allow(clippy::too_many_arguments)]
async fn open_transfer(
    client: Client,
    url: &str,
    partial: &Path,
    state_path: &Path,
    options: &DownloadOptions,
    etag: Option<String>,
    modified: Option<String>,
    total: Option<u64>,
    segments: Vec<SegmentPlan>,
    truncate: bool,
) -> Result<Transfer, Error> {
    let partial_buf = partial.to_path_buf();
    let file = blocking(move || open_partial(&partial_buf, total, truncate)).await??;
    let resumed_bytes = segments
        .iter()
        .map(|segment| segment.cursor.saturating_sub(segment.start))
        .sum();
    let live: Vec<Arc<LiveSegment>> = segments
        .into_iter()
        .map(|plan| Arc::new(LiveSegment::new(plan)))
        .collect();
    let connections = live
        .iter()
        .filter(|segment| !segment.is_complete())
        .count()
        .max(1);
    let transfer = Transfer {
        client,
        url: url.to_owned(),
        partial: partial.to_path_buf(),
        state_path: state_path.to_path_buf(),
        file,
        downloaded: AtomicU64::new(resumed_bytes),
        session: AtomicU64::new(0),
        last_sync_mark: AtomicU64::new(resumed_bytes),
        etag,
        last_modified: modified,
        total,
        segments: live,
        cancel: CancellationToken::new(),
        options: options.clone(),
        persist_gate: Mutex::new(Instant::now()),
        name: file_label(partial),
        started: Instant::now(),
        resumed_bytes: AtomicU64::new(resumed_bytes),
        connections,
    };
    persist(&transfer, false).await?;
    Ok(transfer)
}

fn open_partial(path: &Path, total: Option<u64>, truncate: bool) -> Result<Arc<File>, Error> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    if truncate {
        file.set_len(0)?;
    }
    if let Some(total) = total {
        if file.metadata()?.len() < total {
            file.set_len(total)?;
        }
    }
    Ok(Arc::new(file))
}

async fn drive<F, Fut>(
    transfer: Transfer,
    destination: &Path,
    start: F,
) -> Result<DownloadReport, Error>
where
    F: FnOnce(Arc<Transfer>) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    let transfer = Arc::new(transfer);
    let work = start(Arc::clone(&transfer));
    drive_with(transfer, destination, work).await
}

async fn drive_with(
    transfer: Arc<Transfer>,
    destination: &Path,
    work: impl Future<Output = Result<(), Error>>,
) -> Result<DownloadReport, Error> {
    let ticker = spawn_ticker(&transfer);
    let result = work.await;
    if let Some(ticker) = ticker {
        ticker.abort();
        let _ = ticker.await;
    }

    let report = match result {
        Ok(()) => complete(Arc::clone(&transfer), destination).await,
        Err(error) => Err(remember(&transfer, error).await),
    };
    let phase = match &report {
        Ok(_) => Phase::Completed,
        Err(error) if error.is_retryable() => Phase::Interrupted,
        Err(_) => Phase::Failed,
    };
    emit_phase(&transfer, phase).await;
    report
}

fn spawn_ticker(transfer: &Arc<Transfer>) -> Option<AbortOnDropHandle<()>> {
    if matches!(transfer.options.progress, Progress::Off) {
        return None;
    }
    let transfer = Arc::clone(transfer);
    Some(AbortOnDropHandle::new(tokio::spawn(async move {
        emit_phase(&transfer, Phase::Downloading).await;
        let interval = transfer
            .options
            .progress_interval
            .max(Duration::from_millis(50));
        loop {
            tokio::time::sleep(interval).await;
            emit_phase(&transfer, Phase::Downloading).await;
        }
    })))
}

async fn complete(transfer: Arc<Transfer>, destination: &Path) -> Result<DownloadReport, Error> {
    if let Some(total) = transfer.total {
        let got = transfer.downloaded.load(Ordering::Relaxed);
        if got != total {
            return Err(remember(
                &transfer,
                Error::Incomplete {
                    expected: total,
                    got,
                },
            )
            .await);
        }
    } else if transfer.downloaded.load(Ordering::Relaxed) == 0 {
        return Err(remember(&transfer, Error::Empty).await);
    }

    let file = Arc::clone(&transfer.file);
    blocking(move || file.sync_all()).await??;
    persist(&transfer, true).await?;

    let partial = transfer.partial.clone();
    let state_path = transfer.state_path.clone();
    let destination = destination.to_path_buf();
    let bytes = transfer.downloaded.load(Ordering::Relaxed);
    let resumed_bytes = transfer.resumed_bytes.load(Ordering::Relaxed);
    let connections = transfer.connections;
    drop(transfer);
    blocking(move || finalize_download(&partial, &state_path, &destination)).await??;
    Ok(DownloadReport {
        bytes,
        resumed_bytes,
        connections,
    })
}

async fn remember(transfer: &Transfer, error: Error) -> Error {
    if matches!(
        error,
        Error::RemoteChanged | Error::RangesIgnored | Error::Cancelled
    ) {
        return error;
    }
    if let Err(_sync_error) = sync_segments(transfer).await {
        #[cfg(feature = "tracing")]
        tracing::debug!(error = %_sync_error, "could not sync the partial file");
    }
    if let Err(_persist_error) = persist(transfer, false).await {
        #[cfg(feature = "tracing")]
        tracing::debug!(error = %_persist_error, "could not persist resume state");
    }
    error
}

async fn run_segments(transfer: Arc<Transfer>) -> Result<(), Error> {
    let mut tasks = JoinSet::new();
    for segment in &transfer.segments {
        if segment.is_complete() {
            continue;
        }
        let transfer = Arc::clone(&transfer);
        let segment = Arc::clone(segment);
        tasks.spawn(download_segment(transfer, segment, None));
    }
    if tasks.is_empty() {
        return Ok(());
    }

    let mut first_error = None;
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(Error::Cancelled)) => {}
            Ok(Err(error)) => {
                transfer.cancel.cancel();
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            Err(error) => {
                transfer.cancel.cancel();
                if first_error.is_none() {
                    first_error = Some(worker_error(error));
                }
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn download_segment(
    transfer: Arc<Transfer>,
    segment: Arc<LiveSegment>,
    mut opened: Option<Response>,
) -> Result<(), Error> {
    let mut retries = RetryBudget::new(transfer.options.retries);
    let mut furthest = segment.cursor.load(Ordering::Relaxed);
    loop {
        if transfer.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if segment.is_complete() {
            return Ok(());
        }

        let attempt = match opened.take() {
            Some(response) => stream_response(
                Arc::clone(&transfer),
                Arc::clone(&segment),
                response,
                transfer.total,
            )
            .await
            .map(|()| Attempt::Finished),
            None => download_segment_once(&transfer, &segment).await,
        };
        let error = match attempt {
            Ok(Attempt::Finished) => return Ok(()),
            Ok(Attempt::Partial) => continue,
            Err(error) => error,
        };
        if !error.is_retryable() {
            return Err(error);
        }

        let cursor = segment.cursor.load(Ordering::Relaxed);
        let Some(backoff) = retries.next_delay(cursor > furthest) else {
            return Err(error);
        };
        furthest = furthest.max(cursor);
        tokio::select! {
            biased;
            _ = transfer.cancel.cancelled() => return Err(Error::Cancelled),
            () = tokio::time::sleep(backoff) => {}
        }
    }
}

async fn download_segment_once(
    transfer: &Arc<Transfer>,
    segment: &Arc<LiveSegment>,
) -> Result<Attempt, Error> {
    let validator = resume_validator(transfer.etag.as_deref(), transfer.last_modified.as_deref());
    if validator.is_none() && segment.cursor.load(Ordering::Relaxed) > segment.start {
        restart(transfer, segment).await?;
    }

    let cursor = segment.cursor.load(Ordering::Relaxed);
    let covers_all = cursor == 0
        && segment.start == 0
        && match segment.end {
            None => transfer.total.is_none(),
            Some(end) => transfer
                .total
                .is_some_and(|total| total > 0 && end.saturating_add(1) == total),
        };

    let mut request = transfer
        .client
        .get(&transfer.url)
        .header(ACCEPT_ENCODING, "identity");
    if !covers_all {
        request = request.header(RANGE, range_header(cursor, segment.end));
        if let Some(validator) = validator {
            request = request.header(IF_RANGE, validator);
        }
    }

    let response = tokio::select! {
        biased;
        _ = transfer.cancel.cancelled() => return Err(Error::Cancelled),
        result = send(request, transfer.options.stall_timeout) => result?,
    };
    let status = response.status();
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        return handle_unsatisfied(transfer, segment, &response).map(|()| Attempt::Finished);
    }
    if status == StatusCode::OK {
        if transfer
            .total
            .zip(response.content_length())
            .is_some_and(|(total, length)| total != length)
        {
            return Err(Error::RemoteChanged);
        }
        if !covers_all {
            let headers = response.headers();
            if strong_etag(headers) != transfer.etag
                || last_modified(headers) != transfer.last_modified
            {
                return Err(Error::RemoteChanged);
            }
            if transfer.segments.len() > 1 {
                return Err(Error::RangesIgnored);
            }
            restart(transfer, segment).await?;
        }
        let expected = response.content_length().or(transfer.total);
        stream_response(
            Arc::clone(transfer),
            Arc::clone(segment),
            response,
            expected,
        )
        .await?;
        return Ok(Attempt::Finished);
    }
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(Error::Status(status));
    }

    let headers = response.headers().clone();
    if !validators_match(
        &headers,
        transfer.etag.as_deref(),
        transfer.last_modified.as_deref(),
    ) {
        return Err(Error::RemoteChanged);
    }
    let (start, end, total) =
        parse_content_range(&headers).ok_or(Error::Invalid("missing or invalid content-range"))?;
    if start != cursor {
        return Err(Error::RemoteChanged);
    }
    if let Some(segment_end) = segment.end {
        if end > segment_end {
            return Err(Error::Invalid(
                "content-range exceeds the requested segment",
            ));
        }
    }
    if let (Some(previous), Some(total)) = (transfer.total, total) {
        if previous != total {
            return Err(Error::RemoteChanged);
        }
    }
    let expected = end
        .checked_sub(start)
        .and_then(|len| len.checked_add(1))
        .ok_or(Error::Invalid("range length overflow"))?;
    stream_response(
        Arc::clone(transfer),
        Arc::clone(segment),
        response,
        Some(expected),
    )
    .await?;
    if segment.end.is_none() && total == Some(end.saturating_add(1)) {
        return Ok(Attempt::Finished);
    }
    Ok(Attempt::Partial)
}

async fn restart(transfer: &Transfer, segment: &LiveSegment) -> Result<(), Error> {
    segment.cursor.store(segment.start, Ordering::Relaxed);
    segment.synced.store(segment.start, Ordering::Relaxed);
    transfer.downloaded.store(0, Ordering::Relaxed);
    transfer.resumed_bytes.store(0, Ordering::Relaxed);
    transfer.last_sync_mark.store(0, Ordering::Relaxed);
    persist(transfer, false).await?;
    let file = Arc::clone(&transfer.file);
    let total = transfer.total;
    blocking(move || -> io::Result<()> {
        file.set_len(0)?;
        file.set_len(total.unwrap_or(0))
    })
    .await??;
    Ok(())
}

fn handle_unsatisfied(
    transfer: &Transfer,
    segment: &LiveSegment,
    response: &Response,
) -> Result<(), Error> {
    let headers = response.headers();
    if !validators_match(
        headers,
        transfer.etag.as_deref(),
        transfer.last_modified.as_deref(),
    ) {
        return Err(Error::RemoteChanged);
    }
    let cursor = segment.cursor.load(Ordering::Relaxed);
    if segment
        .end
        .is_some_and(|end| cursor == end.saturating_add(1))
    {
        return Ok(());
    }
    // Unknown-length body: 416 means the cursor is already at EOF.
    if segment.end.is_none() && parse_unsatisfied_total(headers).is_none_or(|total| total == cursor)
    {
        return Ok(());
    }
    Err(Error::RemoteChanged)
}

async fn stream_response(
    transfer: Arc<Transfer>,
    segment: Arc<LiveSegment>,
    mut response: Response,
    expected: Option<u64>,
) -> Result<(), Error> {
    let mut writer = SegmentWriter::open(&transfer, &segment).await?;

    loop {
        if expected.is_some_and(|expected| writer.received() >= expected) {
            break;
        }
        let next = tokio::select! {
            biased;
            _ = transfer.cancel.cancelled() => {
                writer.flush(&transfer, &segment).await?;
                return Err(Error::Cancelled);
            }
            result = tokio::time::timeout(transfer.options.stall_timeout, response.chunk()) => result,
        };
        let mut chunk = match next {
            Err(_) => {
                writer.flush(&transfer, &segment).await?;
                return Err(Error::Stalled(transfer.options.stall_timeout));
            }
            Ok(Err(error)) => {
                writer.flush(&transfer, &segment).await?;
                return Err(error.into());
            }
            Ok(Ok(None)) => break,
            Ok(Ok(Some(chunk))) => chunk,
        };

        if let Some(expected) = expected {
            let room = expected.saturating_sub(writer.received());
            if (chunk.len() as u64) > room {
                chunk.truncate(room as usize);
            }
        }

        writer.push(chunk);
        if writer.buffered >= WRITE_BUFFER {
            writer.flush(&transfer, &segment).await?;
        }
    }

    writer.flush(&transfer, &segment).await?;

    if let Some(expected) = expected {
        if writer.written != expected {
            return Err(Error::Incomplete {
                expected,
                got: writer.written,
            });
        }
    }
    Ok(())
}

struct SegmentWriter {
    file: Arc<File>,
    chunks: Vec<Bytes>,
    buffered: usize,
    offset: u64,
    written: u64,
}

impl SegmentWriter {
    async fn open(transfer: &Transfer, segment: &LiveSegment) -> Result<Self, Error> {
        let path = transfer.partial.clone();
        let file = blocking(move || OpenOptions::new().write(true).open(path)).await??;
        Ok(Self {
            file: Arc::new(file),
            chunks: Vec::new(),
            buffered: 0,
            offset: segment.cursor.load(Ordering::Relaxed),
            written: 0,
        })
    }

    fn received(&self) -> u64 {
        self.written + self.buffered as u64
    }

    fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.buffered += chunk.len();
            self.chunks.push(chunk);
        }
    }

    async fn flush(&mut self, transfer: &Transfer, segment: &LiveSegment) -> Result<(), Error> {
        if self.chunks.is_empty() {
            return Ok(());
        }
        let file = Arc::clone(&self.file);
        let chunks = std::mem::take(&mut self.chunks);
        let offset = self.offset;
        blocking(move || write_chunks(&file, &chunks, offset)).await??;
        let length = std::mem::take(&mut self.buffered) as u64;
        self.offset += length;
        self.written += length;
        note_progress(transfer, segment, self.offset, length).await
    }
}

async fn note_progress(
    transfer: &Transfer,
    segment: &LiveSegment,
    cursor: u64,
    written: u64,
) -> Result<(), Error> {
    segment.cursor.store(cursor, Ordering::Release);
    transfer.downloaded.fetch_add(written, Ordering::Relaxed);
    transfer.session.fetch_add(written, Ordering::Relaxed);
    maybe_sync(transfer).await?;
    persist_throttled(transfer).await;
    Ok(())
}

async fn maybe_sync(transfer: &Transfer) -> Result<(), Error> {
    let Some(interval) = sync_interval(transfer) else {
        return Ok(());
    };
    let now = transfer.downloaded.load(Ordering::Relaxed);
    let previous = transfer.last_sync_mark.load(Ordering::Relaxed);
    if now.saturating_sub(previous) < interval {
        return Ok(());
    }
    if transfer
        .last_sync_mark
        .compare_exchange(previous, now, Ordering::AcqRel, Ordering::Relaxed)
        .is_err()
    {
        return Ok(());
    }
    sync_segments(transfer).await
}

fn sync_interval(transfer: &Transfer) -> Option<u64> {
    transfer
        .options
        .sync_interval
        .filter(|interval| *interval > 0)
}

async fn sync_segments(transfer: &Transfer) -> Result<(), Error> {
    if sync_interval(transfer).is_none() {
        return Ok(());
    }
    let cursors: Vec<u64> = transfer
        .segments
        .iter()
        .map(|segment| segment.cursor.load(Ordering::Acquire))
        .collect();
    let file = Arc::clone(&transfer.file);
    blocking(move || file.sync_data()).await??;
    for (segment, cursor) in transfer.segments.iter().zip(cursors) {
        segment.synced.fetch_max(cursor, Ordering::Relaxed);
    }
    Ok(())
}

async fn persist_throttled(transfer: &Transfer) {
    let Ok(mut last) = transfer.persist_gate.try_lock() else {
        return;
    };
    if last.elapsed() < Duration::from_secs(1) {
        return;
    }
    *last = Instant::now();
    let _ = save_state(transfer, false).await;
}

async fn persist(transfer: &Transfer, completed: bool) -> Result<(), Error> {
    let mut last = transfer.persist_gate.lock().await;
    *last = Instant::now();
    save_state(transfer, completed).await
}

async fn save_state(transfer: &Transfer, completed: bool) -> Result<(), Error> {
    let only_synced = !completed && sync_interval(transfer).is_some();
    let segments: Vec<SegmentPlan> = transfer
        .segments
        .iter()
        .map(|segment| {
            if only_synced {
                segment.synced_plan()
            } else {
                segment.plan()
            }
        })
        .collect();
    let state = snapshot_state(
        &transfer.url,
        transfer.etag.as_deref(),
        transfer.last_modified.as_deref(),
        transfer.total,
        completed,
        &segments,
    );
    let path = transfer.state_path.clone();
    blocking(move || write_state(&path, &state)).await??;
    Ok(())
}

async fn emit_phase(transfer: &Transfer, phase: Phase) {
    let update = progress::sample(
        &transfer.name,
        transfer.downloaded.load(Ordering::Relaxed),
        transfer.total,
        transfer.session.load(Ordering::Relaxed),
        transfer.started.elapsed(),
        phase,
    );
    progress::emit(&transfer.options.progress, update).await;
}

#[cfg(windows)]
fn write_chunks(mut file: &File, chunks: &[Bytes], offset: u64) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&chunks.concat())
}

#[cfg(not(windows))]
fn write_chunks(mut file: &File, chunks: &[Bytes], offset: u64) -> io::Result<()> {
    use std::io::IoSlice;

    file.seek(SeekFrom::Start(offset))?;
    let mut slices: Vec<IoSlice<'_>> = chunks.iter().map(|chunk| IoSlice::new(chunk)).collect();
    let mut remaining = slices.as_mut_slice();
    while !remaining.is_empty() {
        match file.write_vectored(remaining) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "vectored write returned 0",
                ))
            }
            Ok(written) => IoSlice::advance_slices(&mut remaining, written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn file_label(path: &Path) -> String {
    let mut name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "download".to_owned());
    if let Some(stripped) = name.strip_suffix(".part") {
        let length = stripped.len();
        name.truncate(length);
    }
    name
}

fn worker_error(error: JoinError) -> Error {
    Error::Worker(error.to_string())
}

async fn blocking<T, F>(work: F) -> Result<T, Error>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    match tokio::task::spawn_blocking(work).await {
        Ok(value) => Ok(value),
        Err(error) => Err(worker_error(error)),
    }
}
