//! What the S3 source keeps: nothing of an object it read, and of a listing the request limit cut only while the place
//! is named.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use semaffore_config::{Bootstrap, Connection};
use semaffore_core::ratelimit::{Elapsed, Limit};
use semaffore_core::source::{Source, SourceError};
use semaffore_s3::S3Source;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A source keeps no body, so no later read can name the version of an earlier one (Go's store gets the known `ETag`
/// from its caller): a read of a key read before, or of one that replaced it, asks for the whole object.
#[tokio::test]
async fn a_read_keeps_nothing_of_the_object() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut conditional = Vec::new();
        for body in ["v1", "v1", "v2"] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the request ended early");
                request.extend_from_slice(&chunk[..read]);
            }
            let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
            conditional.push(text.contains("if-none-match"));
            let answer = format!(
                "HTTP/1.1 200 X\r\nETag: \"{body}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(answer.as_bytes()).await.unwrap();
        }
        conditional
    });
    // any value: the scripted server checks no signature
    let secret = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-held-credential");
    std::fs::write(secret, "test").unwrap();
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
         endpoint: http://{address}\n    pathStyle: true\n    credentials:\n      type: static\n      \
         accessKeyId: {{fromFile: {secret}}}\n      secretAccessKey: {{fromFile: {secret}}}\n\
         flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
    );
    let bootstrap =
        Bootstrap::from_yaml_with(&yaml, &semaffore_config::Overrides::default()).unwrap();
    let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
        panic!("no S3 connection");
    };
    let source = S3Source::connect("store", s3, &|_| None).await.unwrap();
    let mut bodies = Vec::new();
    for _ in 0..3 {
        bodies.push(source.read("f.json").await.unwrap().body);
    }
    assert_eq!(
        (server.await.unwrap(), bodies),
        (
            vec![false; 3],
            vec![b"v1".to_vec(), b"v1".to_vec(), b"v2".to_vec()]
        )
    );
}

/// Seconds that a test counts.
#[derive(Clone, Default)]
struct Seconds(Arc<AtomicU64>);

impl Elapsed for Seconds {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

#[tokio::test]
async fn a_listing_that_was_cut_is_forgotten_with_its_place() {
    const FIRST: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    const LAST: &str = "<ListBucketResult></ListBucketResult>";
    struct Case {
        name: &'static str,
        forget: bool,
        // whether the second listing goes on from the second page
        want: bool,
    }
    let cases = [
        Case {
            name: "the place is still named",
            forget: false,
            want: true,
        },
        Case {
            name: "the place is named no more",
            forget: true,
            want: false,
        },
    ];
    // any value: the scripted server checks no signature
    let secret = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-partial-credential");
    std::fs::write(secret, "test").unwrap();
    for case in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut resumed = Vec::new();
            for body in [FIRST, LAST] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert!(read > 0, "the request ended early");
                    request.extend_from_slice(&chunk[..read]);
                }
                resumed.push(String::from_utf8_lossy(&request).contains("continuation-token"));
                let answer = format!(
                    "HTTP/1.1 200 X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
            resumed
        });
        let yaml = format!(
            "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
             endpoint: http://{address}\n    pathStyle: true\n    credentials:\n      type: static\n      \
             accessKeyId: {{fromFile: {secret}}}\n      secretAccessKey: {{fromFile: {secret}}}\n\
             flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, prefix: p/}}\n"
        );
        let bootstrap =
            Bootstrap::from_yaml_with(&yaml, &semaffore_config::Overrides::default()).unwrap();
        let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
            panic!("no S3 connection");
        };
        let seconds = Seconds::default();
        let limit = Arc::new(Limit::new(1, Arc::new(seconds.clone())));
        let source = S3Source::connect("store", s3, &|_| None)
            .await
            .unwrap()
            .with_limit(limit);
        let cut = source.list("p/").await.err();
        assert_eq!(cut, Some(SourceError::Throttled), "{}", case.name);
        if case.forget {
            source.forget_listing("p/");
        }
        seconds.0.fetch_add(1, Ordering::SeqCst);
        source.list("p/").await.unwrap();
        assert_eq!(
            server.await.unwrap(),
            vec![false, case.want],
            "{}",
            case.name
        );
    }
}
