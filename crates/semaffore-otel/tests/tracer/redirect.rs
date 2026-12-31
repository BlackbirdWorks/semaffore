//! The OTLP client follows no redirect: a header of the operator never reaches another address.

use semaffore_testhelpers::LogBuffer;
use std::io::{ErrorKind, Write};
use std::net::{TcpListener, TcpStream};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_core::{Component, Tracer};
use semaffore_otel::{OtelTracer, Settings, Variables};

/// The value of a custom credential header of the exporter, base64.
const ENCODED_COLLECTOR: &str = "Y29sbGVjdG9yLXRva2Vu";

/// Answer one export request with a redirect to `location`; gives back the head of the request, empty when none came.
fn redirecting_collector(
    status_line: &'static str,
    location: String,
) -> (String, std::thread::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let Some((mut stream, head)) = crate::common::next_export(listener, crate::common::TRACES)
        else {
            return String::new();
        };
        let reply = format!(
            "HTTP/1.1 {status_line}\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(reply.as_bytes()).unwrap();
        head.to_ascii_lowercase()
    });
    (address, handle)
}

/// Connects to `address` and sends what another process of the machine might: the connection is kept open.
fn stray(address: &str, bytes: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.write_all(bytes.as_bytes()).unwrap();
    stream
}

/// The request lines of the connections waiting on `listener` that ask for the path of the redirect.
fn followed(listener: &TcpListener) -> Vec<String> {
    listener.set_nonblocking(true).unwrap();
    let mut lines = Vec::new();
    loop {
        match listener.accept() {
            Ok((mut stream, _)) => {
                // what a followed redirect sent is here already, so nothing is waited for: a silent stray holds nothing
                stream.set_nonblocking(true).unwrap();
                lines.push(crate::common::request_line(&mut stream));
            }
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::WouldBlock);
                break;
            }
        }
    }
    lines.retain(|line| line.split(' ').nth(1) == Some("/elsewhere"));
    lines
}

// one process for each row: the export runs on a thread of the SDK, so the subscriber is the process-wide one
#[rstest]
#[case::status_301("301 Moved Permanently", &[])]
#[case::status_302("302 Found", &[])]
#[case::status_303("303 See Other", &[])]
#[case::status_307("307 Temporary Redirect", &[])]
#[case::status_308("308 Permanent Redirect", &[])]
#[case::status_308_after_silent_connections("308 Permanent Redirect", &[""])]
#[case::status_308_after_stray_connections(
    "308 Permanent Redirect",
    &["*2\r\n$5\r\nhello\r\n$1\r\n3\r\n", "POST /ofrep/v1/evaluate/flags/beta HTTP/1.1\r\n\r\n"]
)]
fn a_redirect_is_refused_and_told(#[case] status_line: &'static str, #[case] strays: &[&str]) {
    if !crate::common::own_process() {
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
        ..crate::common::settings()
    };
    let elsewhere = second.local_addr().unwrap().to_string();
    // connected before the export, so both listeners take them first
    let _strays: Vec<TcpStream> = strays
        .iter()
        .flat_map(|bytes| {
            [endpoint.trim_start_matches("http://"), &elsewhere].map(|to| stray(to, bytes))
        })
        .collect();
    let tracer = OtelTracer::otlp(&settings).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    let _ = tracer.shutdown(semaffore_testhelpers::test_timeout());
    // the export is over: a relay that sent none leaves the collector in `accept`, which this marker ends, so the
    // test fails on the head instead of waiting for ever; a collector that answered no longer listens to it
    if let Ok(mut end) = TcpStream::connect(endpoint.trim_start_matches("http://")) {
        let _ = end.write_all(b"END\r\n");
    }
    let head = first.join().unwrap();
    assert!(head.contains(&format!("x-token: {token}")));

    // the export is over: a followed redirect would be waiting in the backlog
    assert_eq!(followed(&second), Vec::<String>::new());

    let text = log.text();
    assert!(text.contains("error=\"redirect\""), "{text}");
    assert!(text.contains("which is refused"), "{text}");
    assert!(!text.contains(&location), "{text}");
    assert!(!text.contains(&token), "{text}");
}
