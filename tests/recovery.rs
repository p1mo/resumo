//! Interrupted, stalled, and damaged transfers against a scripted local server.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use resumo::{progress_channel, DownloadOptions, Downloader, Error, Phase};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const ETAG: &str = "ETag: \"v1\"\r\n";
const WEAK_ETAG: &str = "ETag: W/\"v1\"\r\n";
const UNAVAILABLE: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

type Range = Option<(usize, usize)>;

enum Step {
    Send(Vec<u8>),
    Pause(Duration),
    Hang,
}

struct Server {
    url: String,
    requests: Arc<AtomicUsize>,
}

impl Server {
    async fn start(script: impl Fn(usize, Range) -> Vec<Step> + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file.bin", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&requests);
        let script = Arc::new(script);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let script = Arc::clone(&script);
                let counter = Arc::clone(&counter);
                tokio::spawn(async move {
                    let Some(range) = read_range(&mut socket).await else {
                        return;
                    };
                    let index = counter.fetch_add(1, Ordering::Relaxed);
                    for step in script(index, range) {
                        match step {
                            Step::Send(bytes) => {
                                let _ = socket.write_all(&bytes).await;
                            }
                            Step::Pause(duration) => tokio::time::sleep(duration).await,
                            Step::Hang => std::future::pending().await,
                        }
                    }
                });
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
}

async fn read_range(socket: &mut TcpStream) -> Option<Range> {
    let mut head = Vec::new();
    let mut buffer = [0_u8; 2048];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = socket.read(&mut buffer).await.ok()?;
        if read == 0 {
            return None;
        }
        head.extend_from_slice(&buffer[..read]);
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    let range = head
        .lines()
        .find_map(|line| line.strip_prefix("range: bytes="))
        .and_then(|value| value.split_once('-'))
        .map(|(start, end)| (start.parse().unwrap(), end.parse().unwrap_or(usize::MAX)));
    Some(range)
}

fn body() -> Vec<u8> {
    (0..100_000).map(|index| (index % 251) as u8).collect()
}

fn respond(range: Range, validator: &str) -> Vec<u8> {
    respond_partly(range, validator, usize::MAX)
}

fn respond_partly(range: Range, validator: &str, send: usize) -> Vec<u8> {
    let body = body();
    let (status, content) = match range {
        Some((start, end)) => {
            let end = end.min(body.len() - 1);
            (
                format!(
                    "206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}",
                    body.len()
                ),
                &body[start..=end],
            )
        }
        None => ("200 OK".to_owned(), &body[..]),
    };
    let mut response = format!(
        "HTTP/1.1 {status}\r\nAccept-Ranges: bytes\r\n{validator}Content-Length: {}\r\nConnection: close\r\n\r\n",
        content.len()
    )
    .into_bytes();
    response.extend_from_slice(&content[..send.min(content.len())]);
    response
}

fn chunked(content: &[u8], finished: bool) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 200 OK\r\n{ETAG}Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n",
        content.len()
    )
    .into_bytes();
    response.extend_from_slice(content);
    response.extend_from_slice(if finished { b"\r\n0\r\n\r\n" } else { b"\r\n" });
    response
}

fn options(concurrency: usize, retries: u32) -> DownloadOptions {
    DownloadOptions {
        concurrency,
        parallel_threshold: 1,
        retries,
        stall_timeout: Duration::from_secs(5),
        ..DownloadOptions::default()
    }
}

fn destination(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!("resumo-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    directory.join("file.bin")
}

fn assert_body(path: &Path) {
    assert!(std::fs::read(path).unwrap() == body());
}

#[tokio::test]
async fn missing_strong_validator_uses_one_connection() {
    for (name, validator) in [("no-validator", ""), ("weak-etag", WEAK_ETAG)] {
        let server =
            Server::start(move |_, range| vec![Step::Send(respond(range, validator))]).await;
        let path = destination(name);
        let report = Downloader::new()
            .unwrap()
            .download_with(&server.url, &path, options(4, 0))
            .await
            .unwrap();
        assert_eq!(report.connections, 1);
        assert_body(&path);
    }
}

#[tokio::test]
async fn single_connection_continues_after_a_disconnect() {
    let server = Server::start(|index, range| {
        let send = if index == 0 { 40_000 } else { usize::MAX };
        vec![Step::Send(respond_partly(range, ETAG, send))]
    })
    .await;
    let path = destination("disconnect");
    Downloader::new()
        .unwrap()
        .download_with(&server.url, &path, options(1, 1))
        .await
        .unwrap();
    assert_eq!(server.requests(), 2);
    assert_body(&path);
}

#[tokio::test]
async fn retry_restarts_when_the_partial_body_cannot_be_continued() {
    for (name, validator) in [("restart-no-validator", ""), ("restart-no-ranges", ETAG)] {
        let server = Server::start(move |index, _| {
            let send = if index == 0 { 40_000 } else { usize::MAX };
            vec![Step::Send(respond_partly(None, validator, send))]
        })
        .await;
        let path = destination(name);
        let report = Downloader::new()
            .unwrap()
            .download_with(&server.url, &path, options(1, 1))
            .await
            .unwrap();
        assert_eq!(server.requests(), 2);
        assert_eq!(report.bytes, 100_000);
        assert_body(&path);
    }
}

#[tokio::test]
async fn restart_of_an_unknown_length_leaves_no_stale_tail() {
    let server = Server::start(|index, _| {
        vec![Step::Send(if index == 0 {
            chunked(&body()[..40_000], false)
        } else {
            chunked(b"short", true)
        })]
    })
    .await;
    let path = destination("stale-tail");
    Downloader::new()
        .unwrap()
        .download_with(&server.url, &path, options(1, 1))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"short");
}

#[tokio::test]
async fn initial_server_error_is_retried() {
    let server = Server::start(|index, range| {
        vec![Step::Send(if index == 0 {
            UNAVAILABLE.to_vec()
        } else {
            respond(range, ETAG)
        })]
    })
    .await;
    let path = destination("unavailable");
    Downloader::new()
        .unwrap()
        .download_with(&server.url, &path, options(1, 1))
        .await
        .unwrap();
    assert_body(&path);
}

#[tokio::test]
async fn retries_are_extra_attempts() {
    for retries in 0..3 {
        let server = Server::start(|_, _| vec![Step::Send(UNAVAILABLE.to_vec())]).await;
        let path = destination(&format!("attempts-{retries}"));
        let error = Downloader::new()
            .unwrap()
            .download_with(&server.url, &path, options(1, retries))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Status(_)));
        assert_eq!(server.requests(), retries as usize + 1);
    }
}

#[tokio::test]
async fn silent_server_stalls_before_headers() {
    let server = Server::start(|_, _| vec![Step::Hang]).await;
    let path = destination("silent");
    let mut options = options(1, 0);
    options.stall_timeout = Duration::from_millis(300);
    let downloader = Downloader::new().unwrap();
    let error = timeout(
        Duration::from_secs(10),
        downloader.download_with(&server.url, &path, options),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error, Error::Stalled(_)));
}

#[tokio::test]
async fn dropped_download_closes_the_progress_channel() {
    let server =
        Server::start(|_, range| vec![Step::Send(respond_partly(range, ETAG, 10)), Step::Hang])
            .await;
    let path = destination("dropped");
    let (sender, mut receiver) = progress_channel(64);
    let downloader = Downloader::new().unwrap();
    let download = downloader.download_with(
        &server.url,
        &path,
        DownloadOptions::channel(sender).with_concurrency(1),
    );
    assert!(timeout(Duration::from_millis(500), download).await.is_err());
    let drain = async { while receiver.recv().await.is_some() {} };
    timeout(Duration::from_secs(5), drain).await.unwrap();
}

#[tokio::test]
async fn shortened_partial_file_is_downloaded_again() {
    let server = Server::start(|index, range| {
        let send = if index == 0 { 60_000 } else { usize::MAX };
        vec![Step::Send(respond_partly(range, ETAG, send))]
    })
    .await;
    let path = destination("shortened");
    let downloader = Downloader::new().unwrap();
    downloader
        .download_with(&server.url, &path, options(1, 0))
        .await
        .unwrap_err();
    std::fs::OpenOptions::new()
        .write(true)
        .open(path.with_extension("bin.part"))
        .unwrap()
        .set_len(1_000)
        .unwrap();
    let report = downloader
        .download_with(&server.url, &path, options(1, 0))
        .await
        .unwrap();
    assert_eq!(report.resumed_bytes, 0);
    assert_body(&path);
}

#[tokio::test]
async fn unknown_length_continues_until_the_object_ends() {
    let server = Server::start(|index, range| {
        vec![Step::Send(match range {
            Some((start, _)) if index > 0 => respond(Some((start, start + 19_999)), ETAG),
            _ => chunked(&body()[..40_000], false),
        })]
    })
    .await;
    let path = destination("unknown-length");
    Downloader::new()
        .unwrap()
        .download_with(&server.url, &path, options(1, 1))
        .await
        .unwrap();
    assert_eq!(server.requests(), 4);
    assert_body(&path);
}

#[tokio::test]
async fn sync_interval_records_only_synced_bytes() {
    let half = 600 * 1024;
    let server = Server::start(move |_, _| {
        let head = format!(
            "HTTP/1.1 200 OK\r\n{ETAG}Content-Length: {}\r\n\r\n",
            half * 4
        );
        vec![
            Step::Send(head.into_bytes()),
            Step::Send(vec![1; half]),
            Step::Pause(Duration::from_millis(1_200)),
            Step::Send(vec![1; half * 2]),
            Step::Hang,
        ]
    })
    .await;
    let downloader = Downloader::new().unwrap();
    for (name, sync_interval, starts_at_zero) in [
        ("sync-never-reached", Some(u64::MAX), true),
        ("sync-every-write", Some(1), false),
        ("sync-off", None, false),
    ] {
        let path = destination(name);
        let mut options = options(1, 0);
        options.stall_timeout = Duration::from_secs(60);
        options.sync_interval = sync_interval;
        let download = downloader.download_with(&server.url, &path, options);
        assert!(timeout(Duration::from_secs(3), download).await.is_err());
        let state = std::fs::read_to_string(path.with_extension("bin.state.json")).unwrap();
        assert_eq!(state.contains("\"cursor\":0"), starts_at_zero, "{state}");
    }
}

#[tokio::test]
async fn status_callback_receives_updates_until_completion() {
    let server = Server::start(|_, range| vec![Step::Send(respond(range, ETAG))]).await;
    let phases = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&phases);
    let path = destination("status");
    Downloader::new()
        .unwrap()
        .download_with(
            &server.url,
            &path,
            DownloadOptions::status(move |status| seen.lock().unwrap().push(status.phase)),
        )
        .await
        .unwrap();
    assert_eq!(phases.lock().unwrap().last(), Some(&Phase::Completed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_downloader_serves_many_tasks() {
    let server = Server::start(|_, range| vec![Step::Send(respond(range, ETAG))]).await;
    let downloader = Downloader::new().unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..16 {
        let downloader = downloader.clone();
        let url = server.url.clone();
        let path = destination(&format!("task-{index}"));
        tasks.spawn(async move {
            downloader
                .download_with(&url, &path, options(4, 0))
                .await
                .unwrap();
            assert_body(&path);
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ignored_ranges_fall_back_to_one_connection() {
    for round in 0..5 {
        let server = Server::start(|_, _| vec![Step::Send(respond(None, ETAG))]).await;
        let path = destination(&format!("ignored-{round}"));
        let report = Downloader::new()
            .unwrap()
            .download_with(&server.url, &path, options(4, 0))
            .await
            .unwrap();
        assert_eq!(report.connections, 1);
        assert_body(&path);
    }
}

#[tokio::test]
async fn busy_destination_is_rejected_and_released() {
    let server = Server::start(|_, _| vec![Step::Hang]).await;
    let path = destination("busy");
    let downloader = Downloader::new().unwrap();
    let first = tokio::spawn({
        let downloader = downloader.clone();
        let url = server.url.clone();
        let path = path.clone();
        async move { downloader.download_with(&url, &path, options(1, 0)).await }
    });
    while server.requests() == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut short = options(1, 0);
    short.stall_timeout = Duration::from_millis(200);
    let error = downloader
        .download_with(&server.url, &path, short.clone())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::DestinationBusy));

    first.abort();
    let _ = first.await;
    let error = downloader
        .download_with(&server.url, &path, short)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Stalled(_)));
}

#[tokio::test]
async fn directory_destination_fails_before_any_request() {
    let server = Server::start(|_, range| vec![Step::Send(respond(range, ETAG))]).await;
    let path = destination("directory");
    std::fs::create_dir_all(&path).unwrap();
    let error = Downloader::new()
        .unwrap()
        .download(&server.url, &path)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Invalid(_)));
    assert_eq!(server.requests(), 0);
}
