//! The settings that the rows of this crate start from.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use semaffore_otel::{Settings, Variables};

/// Settings with nothing set: a test overrides what it is about.
#[must_use]
pub fn settings() -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    }
}

/// Takes one HTTP request, answers `status_line` with a body, and sends the head of the request.
///
/// # Panics
/// When it cannot listen.
#[must_use]
pub fn collector(
    status_line: &'static str,
) -> (String, mpsc::Receiver<String>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&head).into_owned();
        let len = text
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0_u8; len];
        let _ = stream.read_exact(&mut body);
        let reply = format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: 12\r\nConnection: close\r\n\r\nsecret-body!"
        );
        let _ = stream.write_all(reply.as_bytes());
        let _ = stream.flush();
        let _ = tx.try_send(text);
    });
    (address, rx, handle)
}
