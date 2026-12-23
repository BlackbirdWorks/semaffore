//! The connection key `responseChecksumValidation`, seen in what the S3 client asks of the store.
#![cfg(test)]

use semaffore_config::{Bootstrap, Connection};
use semaffore_core::source::Source;
use semaffore_s3::S3Source;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Whether the read of one object asks the store to send the checksum of the object.
async fn asks_for_the_checksum(setting: &str) -> bool {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        while !request.windows(4).any(|w| w == b"\r\n\r\n") {
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "the request ended early");
            request.extend_from_slice(&chunk[..read]);
        }
        stream
            .write_all(b"HTTP/1.1 200 X\r\nETag: \"e\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        String::from_utf8_lossy(&request).to_ascii_lowercase()
    });
    let secret = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-checksum-credential");
    std::fs::write(secret, "test").unwrap();
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
         endpoint: http://{address}\n    pathStyle: true\n{setting}    credentials:\n      type: static\n      \
         accessKeyId: {{fromFile: {secret}}}\n      secretAccessKey: {{fromFile: {secret}}}\n\
         flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
    );
    let bootstrap =
        Bootstrap::from_yaml_with(&yaml, &semaffore_config::Overrides::default()).unwrap();
    let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
        panic!("no S3 connection");
    };
    let source = S3Source::connect("store", s3, &|_| None).await.unwrap();
    source.read("f.json").await.unwrap();
    server
        .await
        .unwrap()
        .contains("x-amz-checksum-mode: enabled")
}

#[tokio::test]
async fn the_response_checksum_setting_reaches_the_client() {
    struct Case {
        name: &'static str,
        setting: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "not set",
            setting: "",
            want: true,
        },
        Case {
            name: "when supported",
            setting: "    responseChecksumValidation: whenSupported\n",
            want: true,
        },
        Case {
            name: "when required",
            setting: "    responseChecksumValidation: whenRequired\n",
            want: false,
        },
    ];
    for case in cases {
        assert_eq!(
            asks_for_the_checksum(case.setting).await,
            case.want,
            "{}",
            case.name
        );
    }
}
