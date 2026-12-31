//! The OTLP client follows no redirect: a header of the operator never reaches another address.
#![cfg(test)]

pub mod common;

use semaffore_testhelpers::LogBuffer;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_core::{Component, Tracer};
use semaffore_otel::{OtelTracer, Settings, Variables};

/// The value of a custom credential header of the exporter, base64.
const ENCODED_COLLECTOR: &str = "Y29sbGVjdG9yLXRva2Vu";

/// Answer one request with a redirect to `location`; gives back the head of the request.
fn redirecting_collector(
    status_line: &'static str,
    location: String,
) -> (String, std::thread::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(semaffore_testhelpers::test_timeout()))
            .unwrap();
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        let mut body = vec![0_u8; length];
        stream.read_exact(&mut body).unwrap();
        let reply = format!(
            "HTTP/1.1 {status_line}\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(reply.as_bytes()).unwrap();
        head
    });
    (address, handle)
}

// one process for each row: the export runs on a thread of the SDK, so the subscriber is the process-wide one
#[rstest]
#[case::status_301("301 Moved Permanently")]
#[case::status_302("302 Found")]
#[case::status_303("303 See Other")]
#[case::status_307("307 Temporary Redirect")]
#[case::status_308("308 Permanent Redirect")]
fn a_redirect_is_refused_and_told(#[case] status_line: &'static str) {
    if !common::own_process() {
        return;
    }
    let token = String::from_utf8(STANDARD.decode(ENCODED_COLLECTOR).unwrap()).unwrap();
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let second = TcpListener::bind("127.0.0.1:0").unwrap();
    let location = format!(
        "http://localhost:{}/elsewhere",
        second.local_addr().unwrap().port()
    );
    let (endpoint, first) = redirecting_collector(status_line, location.clone());
    let settings = Settings {
        endpoint: Some(endpoint.clone()),
        variables: Variables::read(|variable| {
            (variable == "OTEL_EXPORTER_OTLP_HEADERS").then(|| format!("x-token={token}"))
        }),
        ..common::settings()
    };
    let tracer = OtelTracer::otlp(&settings).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    let _ = tracer.shutdown(Duration::from_secs(30));
    // the export is over: a relay that sent none leaves the collector in `accept`, which this empty connection
    // ends, so the test fails on the head instead of waiting for ever
    drop(TcpStream::connect(endpoint.trim_start_matches("http://")));
    let head = first.join().unwrap();
    assert!(head.contains(&format!("x-token: {token}")));

    // the export is over: a followed redirect would be waiting in the backlog
    second.set_nonblocking(true).unwrap();
    let reached = second.accept().map(|_| ()).map_err(|error| error.kind());
    assert_eq!(reached, Err(ErrorKind::WouldBlock));

    let text = log.text();
    assert!(text.contains("error=\"redirect\""), "{text}");
    assert!(text.contains("which is refused"), "{text}");
    assert!(!text.contains(&location), "{text}");
    assert!(!text.contains(&token), "{text}");
}
