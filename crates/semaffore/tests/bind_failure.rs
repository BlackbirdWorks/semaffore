//! A listener that cannot bind stops the start with its error, after the exporters were stopped on the bounded
//! shutdown: the final export reached the collector before `run` returned.
#![cfg(test)]

#[path = "common/run_relay.rs"]
pub mod run_relay;

use rstest::rstest;
use run_relay::run_relay;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;

use semaffore::app::RunError;

/// A collector double: answers every export with 200 and says on `seen` what it was asked.
fn collector(seen: mpsc::Sender<String>) -> String {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in socket.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut buf = vec![0_u8; 64 * 1024];
            let n = stream.read(&mut buf).unwrap_or(0);
            let line = String::from_utf8_lossy(&buf[..n])
                .lines()
                .next()
                .unwrap_or_default()
                .to_owned();
            // recorded before the answer: once the exporter has its answer, `run` may return at once
            let _ = seen.send(line);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    address
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bind_failure_ends_through_the_bounded_telemetry_shutdown() {
    let (tx, rx) = mpsc::channel();
    let endpoint = collector(tx);
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = taken.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nobservability:\n  tracing: {{otlpEndpoint: \"http://{endpoint}\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"{busy}\"}}\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let Err(error) = Box::pin(run_relay(&config, std::sync::Arc::new(|_: &str| None))).await else {
        panic!("the relay started on a taken address");
    };
    assert!(
        matches!(error, RunError::Listen { role: "main", .. }),
        "{error}"
    );
    // the shutdown was awaited by `run`: what it exported is already at the collector
    let request = rx.try_recv().unwrap_or_default();
    assert!(
        request.starts_with("POST /v1/"),
        "no final export: {request:?}"
    );
    drop(taken);
}
