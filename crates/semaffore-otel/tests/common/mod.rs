//! The settings that the rows of this crate start from.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::mpsc;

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

/// The first line a connection sends, with its line break; less when the peer ends or stays silent.
///
/// Nothing is read after the line: a stray client that waits for a reply to its own protocol is left at once.
#[must_use]
pub fn request_line(stream: &mut TcpStream) -> String {
    let _ = stream.set_read_timeout(Some(semaffore_testhelpers::test_timeout()));
    read_until(stream, Vec::new(), b"\n")
}

/// `head` and what `stream` sends after it, up to `end`.
fn read_until(stream: &mut TcpStream, mut head: Vec<u8>, end: &[u8]) -> String {
    let mut byte = [0_u8; 1];
    while !head.ends_with(end) {
        match stream.read(&mut byte) {
            Ok(1) => head.push(byte[0]),
            _ => break,
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

/// The connection of the next export on `listener`, with the head of its request; its body is read off.
///
/// The port of a test is open to every process of the machine, so whatever is not an export request is dropped.
/// None when the test itself sends `END`: there is nothing more to wait for.
#[must_use]
pub fn next_export(listener: &TcpListener) -> Option<(TcpStream, String)> {
    loop {
        let (mut stream, _) = listener.accept().ok()?;
        let line = request_line(&mut stream);
        if line.starts_with("END") {
            return None;
        }
        if !line.starts_with("POST /v1/") {
            continue;
        }
        let head = read_until(&mut stream, line.into_bytes(), b"\r\n\r\n");
        let len = head
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut sent = vec![0_u8; len];
        let _ = stream.read_exact(&mut sent);
        return Some((stream, head));
    }
}

/// Takes one export request, answers `status_line` with `body`, and sends the head of the request.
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
        let Some((mut stream, text)) = next_export(&listener) else {
            return;
        };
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
