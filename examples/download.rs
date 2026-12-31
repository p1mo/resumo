//! `cargo run --example download -- <url> <destination>`
//!
//! Draws a one-line progress bar on stderr. Pass
//! [`DownloadOptions::channel`] when another task owns the UI.

use std::env;
use std::process::ExitCode;

use resumo::{download, print_status, DownloadOptions};

#[tokio::main]
async fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let (Some(url), Some(destination)) = (args.next(), args.next()) else {
        eprintln!("usage: download <url> <destination>");
        return ExitCode::from(2);
    };

    let options = DownloadOptions::status(|status| print_status(&status));
    match download(&url, &destination, options).await {
        Ok(report) => {
            eprintln!(
                "\nsaved {destination} ({} bytes, {} connections, resumed {})",
                report.bytes, report.connections, report.resumed_bytes
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("\ndownload failed: {error}");
            if error.is_retryable() {
                eprintln!("partial file kept; run the same command to resume");
            }
            ExitCode::from(1)
        }
    }
}
