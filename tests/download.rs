//! Local HTTP server. No external network.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use resumo::{progress_channel, DownloadOptions, Downloader, Error, Phase};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Origin {
    body: Vec<u8>,
    etag: String,
    ranges: bool,
    /// Truncate the next response body to this many bytes, then clear.
    fault_bytes: AtomicU64,
    hits: AtomicUsize,
    sent: AtomicU64,
}

async fn serve(origin: Arc<Origin>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let origin = Arc::clone(&origin);
            tokio::spawn(async move {
                let _ = respond(socket, origin).await;
            });
        }
    });
    format!("http://{address}/file.bin")
}

async fn respond(mut socket: TcpStream, origin: Arc<Origin>) -> std::io::Result<()> {
    let mut collected = Vec::new();
    let mut buffer = [0_u8; 2048];
    loop {
        let read = socket.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        collected.extend_from_slice(&buffer[..read]);
        if collected.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        if collected.len() > 64 * 1024 {
            return Ok(());
        }
    }
    origin.hits.fetch_add(1, Ordering::Relaxed);
    let head = String::from_utf8_lossy(&collected);
    let mut range: Option<(u64, Option<u64>)> = None;
    let mut if_range = None;
    for line in head.lines() {
        if let Some(value) = line
            .strip_prefix("Range:")
            .or_else(|| line.strip_prefix("range:"))
        {
            range = parse_range(value.trim());
        } else if let Some(value) = line
            .strip_prefix("If-Range:")
            .or_else(|| line.strip_prefix("if-range:"))
        {
            if_range = Some(value.trim().to_owned());
        }
    }

    let total = origin.body.len() as u64;
    let matched = if_range.as_deref().is_none_or(|value| value == origin.etag);
    let ranged = origin.ranges && matched && range.is_some();
    if let Some((start, end)) = range.filter(|_| ranged) {
        if start >= total {
            let response = format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nETag: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                origin.etag
            );
            socket.write_all(response.as_bytes()).await?;
            return Ok(());
        }
        let end = end.unwrap_or(total - 1).min(total - 1);
        let full = (end - start + 1) as usize;
        let fault = origin.fault_bytes.swap(0, Ordering::AcqRel) as usize;
        let send = if fault > 0 { fault.min(full) } else { full };
        let header = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Type: application/octet-stream\r\nContent-Length: {full}\r\nContent-Range: bytes {start}-{end}/{total}\r\nAccept-Ranges: bytes\r\nETag: {}\r\nConnection: close\r\n\r\n",
            origin.etag
        );
        socket.write_all(header.as_bytes()).await?;
        let slice = &origin.body[start as usize..start as usize + send];
        let _ = tokio::time::timeout(Duration::from_secs(2), socket.write_all(slice)).await;
        origin.sent.fetch_add(send as u64, Ordering::Relaxed);
        return Ok(());
    }

    let fault = origin.fault_bytes.swap(0, Ordering::AcqRel) as usize;
    let send = if fault > 0 {
        fault.min(origin.body.len())
    } else {
        origin.body.len()
    };
    let ranges = if origin.ranges { "bytes" } else { "none" };
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nAccept-Ranges: {ranges}\r\nETag: {}\r\nConnection: close\r\n\r\n",
        origin.body.len(),
        origin.etag
    );
    socket.write_all(header.as_bytes()).await?;
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        socket.write_all(&origin.body[..send]),
    )
    .await;
    origin.sent.fetch_add(send as u64, Ordering::Relaxed);
    Ok(())
}

fn parse_range(value: &str) -> Option<(u64, Option<u64>)> {
    let value = value.strip_prefix("bytes=")?;
    let (start, end) = value.split_once('-')?;
    let start = start.parse().ok()?;
    let end = if end.is_empty() {
        None
    } else {
        Some(end.parse().ok()?)
    };
    Some((start, end))
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

fn options(concurrency: usize, threshold: u64) -> DownloadOptions {
    DownloadOptions {
        concurrency,
        parallel_threshold: threshold,
        retries: 0,
        stall_timeout: Duration::from_secs(5),
        ..DownloadOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_connection_matches_the_body() {
    let body = pattern(80_000);
    let origin = Arc::new(Origin {
        body: body.clone(),
        etag: "\"v1\"".to_owned(),
        ranges: false,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(Arc::clone(&origin)).await;
    let dir = tempfile();
    let dest = dir.join("file.bin");
    let downloader = Downloader::new().unwrap();
    let report = downloader
        .download_with(&url, &dest, options(4, 1))
        .await
        .unwrap();
    assert_eq!(report.bytes, body.len() as u64);
    assert_eq!(report.connections, 1);
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert!(!dest.with_extension("bin.part").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_ranges_reassemble_in_order() {
    let body = pattern(200_000);
    let origin = Arc::new(Origin {
        body: body.clone(),
        etag: "\"v1\"".to_owned(),
        ranges: true,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(Arc::clone(&origin)).await;
    let dest = tempfile().join("file.bin");
    let report = Downloader::new()
        .unwrap()
        .download_with(&url, &dest, options(4, 1))
        .await
        .unwrap();
    assert_eq!(report.connections, 4);
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert!(origin.hits.load(Ordering::Relaxed) >= 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_after_a_short_body() {
    let body = pattern(50_000);
    let origin = Arc::new(Origin {
        body: body.clone(),
        etag: "\"v1\"".to_owned(),
        ranges: true,
        fault_bytes: AtomicU64::new(12_000),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(Arc::clone(&origin)).await;
    let dest = tempfile().join("file.bin");
    let downloader = Downloader::new().unwrap();
    let error = downloader
        .download_with(&url, &dest, options(1, 1))
        .await
        .unwrap_err();
    assert!(error.is_retryable(), "{error}");
    let sent_after_fault = origin.sent.load(Ordering::Relaxed);
    assert!(sent_after_fault < body.len() as u64);

    let report = downloader
        .download_with(&url, &dest, options(1, 1))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert!(report.resumed_bytes > 0);
    assert!(report.resumed_bytes < body.len() as u64);
    let resent = origin.sent.load(Ordering::Relaxed) - sent_after_fault;
    assert!(resent < body.len() as u64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn channel_receives_the_terminal_update() {
    let body = pattern(30_000);
    let origin = Arc::new(Origin {
        body,
        etag: "\"v1\"".to_owned(),
        ranges: true,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(origin).await;
    let (sender, mut receiver) = progress_channel(8);
    let dest = tempfile().join("payload.bin");
    Downloader::new()
        .unwrap()
        .download_with(
            &url,
            &dest,
            DownloadOptions::channel(sender).with_concurrency(1),
        )
        .await
        .unwrap();

    let mut saw_done = false;
    while let Ok(update) = receiver.try_recv() {
        assert_eq!(update.name, "payload.bin");
        if update.phase == Phase::Completed {
            saw_done = true;
            assert_eq!(update.downloaded, 30_000);
        }
    }
    assert!(saw_done);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_file_skips_the_network() {
    let origin = Arc::new(Origin {
        body: pattern(100),
        etag: "\"v1\"".to_owned(),
        ranges: true,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(Arc::clone(&origin)).await;
    let dest = tempfile().join("file.bin");
    std::fs::write(&dest, b"keep-me").unwrap();
    let report = Downloader::new()
        .unwrap()
        .download_with(&url, &dest, options(1, 1))
        .await
        .unwrap();
    assert_eq!(report.connections, 0);
    assert_eq!(std::fs::read(&dest).unwrap(), b"keep-me");
    assert_eq!(origin.hits.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_object_is_a_successful_empty_file() {
    let origin = Arc::new(Origin {
        body: Vec::new(),
        etag: "\"empty\"".to_owned(),
        ranges: true,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(origin).await;
    let dest = tempfile().join("empty.bin");
    let report = Downloader::new()
        .unwrap()
        .download(&url, &dest)
        .await
        .unwrap();
    assert_eq!(report.bytes, 0);
    assert_eq!(std::fs::read(&dest).unwrap(), b"");
}

#[cfg(feature = "tracing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracing_progress_is_optional() {
    let body = pattern(8_000);
    let origin = Arc::new(Origin {
        body,
        etag: "\"v1\"".to_owned(),
        ranges: false,
        fault_bytes: AtomicU64::new(0),
        hits: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
    });
    let url = serve(origin).await;
    let dest = tempfile().join("file.bin");
    let report = Downloader::new()
        .unwrap()
        .download_with(&url, &dest, DownloadOptions::tracing().with_concurrency(1))
        .await
        .unwrap();
    assert!(report.bytes > 0);
}

#[test]
fn retryable_classification() {
    let error = Error::Incomplete {
        expected: 10,
        got: 4,
    };
    assert!(error.is_retryable());
    assert!(!Error::Empty.is_retryable());
}

fn tempfile() -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "fast-downloader-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}
