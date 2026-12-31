//! The settings and helpers that the rows of this crate share.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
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

/// Takes one HTTP request, answers `status_line` with `body`, and sends the head of the request.
///
/// # Panics
/// When it cannot listen.
#[must_use]
pub fn collector(
    status_line: &'static str,
    body: &'static str,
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
        let mut sent = vec![0_u8; len];
        let _ = stream.read_exact(&mut sent);
        let reply = format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(reply.as_bytes());
        let _ = stream.flush();
        let _ = tx.try_send(text);
    });
    (address, rx, handle)
}

/// Set in the process that runs one test alone.
const OWN_PROCESS: &str = "SEMAFFORE_OTEL_OWN_PROCESS";

/// True in a process that runs the calling test alone.
///
/// For a row that installs the process-wide log subscriber. In the harness this starts that process, asserts that the
/// test passed there, and returns false.
///
/// # Panics
/// When the process cannot be run or the test fails in it.
#[must_use]
pub fn own_process() -> bool {
    if std::env::var_os(OWN_PROCESS).is_some() {
        return true;
    }
    // the harness names the thread of a test after it
    let name = std::thread::current().name().unwrap().to_owned();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name])
        .env(OWN_PROCESS, "1")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && text.contains("1 passed"),
        "{text}"
    );
    false
}

/// The variables of a process that has `pairs` set and nothing else.
#[must_use]
pub fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

/// The text behind a base64 constant.
///
/// # Panics
/// When it is not base64 of a text.
#[must_use]
pub fn decoded(encoded: &str) -> String {
    let bytes =
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap();
    String::from_utf8(bytes).unwrap()
}
