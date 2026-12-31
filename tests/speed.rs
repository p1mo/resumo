use std::time::Instant;

use resumo::{DownloadOptions, Downloader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TOTAL: usize = 256 * 1024 * 1024;
const BLOCK: usize = 64 * 1024;

async fn serve() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.bin", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(respond(socket));
        }
    });
    url
}

async fn respond(mut socket: TcpStream) -> std::io::Result<()> {
    let mut head = Vec::new();
    let mut buffer = [0_u8; 2048];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = socket.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        head.extend_from_slice(&buffer[..read]);
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    let range = head
        .lines()
        .find_map(|line| line.strip_prefix("range: bytes="))
        .and_then(|value| value.split_once('-'))
        .map(|(start, end)| {
            (
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
            )
        });
    let (status, mut left) = match range {
        Some((start, end)) => (
            format!("206 Partial Content\r\nContent-Range: bytes {start}-{end}/{TOTAL}"),
            end - start + 1,
        ),
        None => ("200 OK".to_owned(), TOTAL),
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nAccept-Ranges: bytes\r\nETag: \"speed\"\r\nContent-Length: {left}\r\nConnection: close\r\n\r\n"
    );
    socket.write_all(header.as_bytes()).await?;
    let block = vec![7_u8; BLOCK];
    while left > 0 {
        let length = left.min(BLOCK);
        socket.write_all(&block[..length]).await?;
        left -= length;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark, run with --release -- --ignored"]
async fn download_speed() {
    let url = serve().await;
    let directory = std::env::temp_dir().join(format!("resumo-speed-{}", std::process::id()));
    let downloader = Downloader::new().unwrap();
    let mebibytes = TOTAL / (1024 * 1024);
    for connections in [1, 4, 8] {
        let destination = directory.join(format!("{connections}.bin"));
        let options = DownloadOptions::default().with_concurrency(connections);
        let started = Instant::now();
        let report = downloader
            .download_with(&url, &destination, options)
            .await
            .unwrap();
        let seconds = started.elapsed().as_secs_f64();
        assert_eq!(report.bytes, TOTAL as u64);
        println!(
            "SPEED|{connections}|{mebibytes} MiB|{seconds:.2} s|{:.0} MiB/s",
            mebibytes as f64 / seconds
        );
        std::fs::remove_file(destination).unwrap();
    }
    let _ = std::fs::remove_dir_all(directory);
}
