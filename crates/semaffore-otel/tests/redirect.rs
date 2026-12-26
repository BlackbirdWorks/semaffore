//! The OTLP client follows no redirect: a header of the operator never reaches another address.
#![cfg(test)]

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_core::{Component, Tracer};
use semaffore_otel::{OtelTracer, Settings, Variables};
use tracing_subscriber::fmt::MakeWriter;

/// The value of a custom credential header of the exporter, base64.
const COLLECTOR_TOKEN: &str = "Y29sbGVjdG9yLXRva2Vu";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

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
            .set_read_timeout(Some(Duration::from_secs(5)))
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

#[test]
fn a_redirect_is_refused_and_told() {
    let cases = [
        ("301", "301 Moved Permanently"),
        ("302", "302 Found"),
        ("303", "303 See Other"),
        ("307", "307 Temporary Redirect"),
        ("308", "308 Permanent Redirect"),
    ];
    let token = String::from_utf8(STANDARD.decode(COLLECTOR_TOKEN).unwrap()).unwrap();
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    // the export runs on a thread of the SDK
    tracing::subscriber::set_global_default(subscriber).unwrap();

    for (name, status_line) in cases {
        log.0.lock().unwrap().clear();
        let second = TcpListener::bind("127.0.0.1:0").unwrap();
        let location = format!(
            "http://localhost:{}/elsewhere",
            second.local_addr().unwrap().port()
        );
        let (endpoint, first) = redirecting_collector(status_line, location.clone());
        let settings = Settings {
            endpoint: Some(endpoint.clone()),
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            trusted_caller: false,
            version: "test".to_owned(),
            ca_pem: None,
            variables: Variables::read(|variable| {
                (variable == "OTEL_EXPORTER_OTLP_HEADERS").then(|| format!("x-token={token}"))
            }),
        };
        let tracer = OtelTracer::otlp(&settings).unwrap();
        drop(tracer.background(Component::FlagSource, "poll"));
        let _ = tracer.shutdown(Duration::from_secs(30));
        // the export is over: a relay that sent none leaves the collector in `accept`, which this empty connection
        // ends, so the row fails on the head instead of waiting for ever
        drop(TcpStream::connect(endpoint.trim_start_matches("http://")));
        let head = first.join().unwrap();
        assert!(head.contains(&format!("x-token: {token}")), "{name}");

        // the export is over: a followed redirect would be waiting in the backlog
        second.set_nonblocking(true).unwrap();
        let reached = second.accept().map(|_| ()).map_err(|error| error.kind());
        assert_eq!(reached, Err(ErrorKind::WouldBlock), "{name}");

        let text = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
        assert!(text.contains("error=\"redirect\""), "{name}: {text}");
        assert!(text.contains("which is refused"), "{name}: {text}");
        assert!(!text.contains(&location), "{name}: {text}");
        assert!(!text.contains(&token), "{name}: {text}");
    }
}
