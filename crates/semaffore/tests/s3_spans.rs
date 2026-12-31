//! The whole wiring of the S3 client spans: a relay with an S3 flag source exports them to its collector.
#![cfg(test)]

#[path = "common/run_relay.rs"]
pub mod run_relay;

use run_relay::run_relay;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Instant;

use semaffore_testhelpers::test_timeout;

const SIGNING_FIELD: &str = "secretAccessKey";

/// Reads one request with its body, and answers 200 with `body`.
fn answer(mut stream: TcpStream, body: &str) -> Vec<u8> {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    while let Ok(read @ 1..) = stream.read(&mut chunk) {
        request.extend_from_slice(&chunk[..read]);
        if let Some(head) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            let length = String::from_utf8_lossy(&request[..head])
                .to_ascii_lowercase()
                .lines()
                .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0_usize);
            if request.len().saturating_sub(head.saturating_add(4)) >= length {
                break;
            }
        }
    }
    let _ = stream.write_all(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
    request
}

/// A server that answers every request with `body` and hands the request on.
fn server(body: &'static str, seen: mpsc::Sender<Vec<u8>>) -> String {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", socket.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in socket.incoming() {
            let Ok(stream) = stream else { break };
            let _ = seen.send(answer(stream, body));
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_pass_exports_a_listing_span_and_the_pass_attributes() {
    let (exports, exported) = mpsc::channel();
    let collector = server("", exports);
    let (listings, _listed) = mpsc::channel();
    let store = server("<ListBucketResult></ListBucketResult>", listings);
    let dir = tempfile::tempdir().unwrap();
    // any value: the scripted server checks no signature
    let secret = dir.path().join("credential");
    std::fs::write(&secret, "test").unwrap();
    let secret = secret.display();
    let port = semaffore_testhelpers::free_port();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: flags\n    region: us-east-1\n    endpoint: {store}\n    pathStyle: true\n    credentials:\n      type: static\n      accessKeyId: {{fromFile: {secret}}}\n      {SIGNING_FIELD}: {{fromFile: {secret}}}\nflagSets:\n  sources:\n    - {{connection: store, prefix: flagsets/}}\nobservability:\n  tracing: {{otlpEndpoint: \"{collector}\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
        ),
    )
    .unwrap();
    let relay = tokio::spawn(async move {
        run_relay(&config, std::sync::Arc::new(|_: &str| None))
            .await
            .map_err(|e| e.to_string())
    });
    // the exporter sends a batch on its own schedule: wait for the exports that name the listing span, and the
    // attributes of the pass span with the configured place
    let missing = tokio::task::spawn_blocking(move || {
        let mut names = vec![
            "S3.ListObjectsV2",
            "semaphore.flagsource.connections",
            "semaphore.flagsource.prefixes",
            "semaphore.flagsource.result",
            "semaphore.flagsource.incomplete",
        ];
        // one bound for the whole wait: exports that name nothing must not restart it
        let started = Instant::now();
        while let Ok(request) =
            exported.recv_timeout(test_timeout().saturating_sub(started.elapsed()))
        {
            names.retain(|name| !request.windows(name.len()).any(|w| w == name.as_bytes()));
            if names.is_empty() {
                break;
            }
        }
        names
    })
    .await
    .unwrap();
    relay.abort();
    assert_eq!(missing, Vec::<&str>::new(), "no export named these");
}
