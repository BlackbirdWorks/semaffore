//! A scripted server that stands in for S3 and for the token service, and records what it was asked.

use std::sync::mpsc::{Receiver, channel};

use semaffore_config::{Bootstrap, Connection, S3Connection};
use semaffore_s3::S3Source;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SIGNING_FIELD: &str = "secretAccessKey";
const SESSION_FIELD: &str = "sessionToken";

/// Answers one request per step with the raw bytes of the step, then closes the connection.
///
/// # Panics
/// When the server cannot listen.
pub async fn server(steps: Vec<Vec<u8>>) -> (String, Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, requests) = channel();
    tokio::spawn(async move {
        for answer in steps {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = request_of(&mut stream).await;
            // a row that looks at no request has let go of the receiver
            drop(sender.send(request));
            // a client that refuses an object hangs up before the whole answer is out
            drop(stream.write_all(&answer).await);
            drop(stream.shutdown().await);
        }
    });
    (format!("http://{address}"), requests)
}

/// The head of one request and the whole of its body.
async fn request_of(stream: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    loop {
        let text = String::from_utf8_lossy(&request);
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            if body.len() >= length {
                return text.into_owned();
            }
        }
        let read = stream.read(&mut chunk).await.unwrap();
        assert!(read > 0, "the request ended early");
        request.extend_from_slice(&chunk[..read]);
    }
}

/// An answer that says how long its body is.
#[must_use]
pub fn answer(status: u16, headers: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// The `s3` connection `store` of a bootstrap whose connection has `settings` besides its bucket and endpoint.
///
/// # Panics
/// When the settings are not those of an `s3` connection.
#[must_use]
pub fn connection(endpoint: &str, settings: &str) -> S3Connection {
    let settings = settings
        .replace("%a", SIGNING_FIELD)
        .replace("%t", SESSION_FIELD);
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
         endpoint: {endpoint}\n    pathStyle: true\n{settings}\
         flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
    );
    let bootstrap =
        Bootstrap::from_yaml_with(&yaml, &semaffore_config::Overrides::default()).unwrap();
    let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
        panic!("no S3 connection");
    };
    s3.clone()
}

/// Static credentials whose variables hold any value: the scripted server checks no signature.
pub const STATIC: &str = "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ANY}\n      \
    %a: {fromEnv: ANY}\n";

/// The source of the connection `store` with [`STATIC`] credentials and `settings`.
///
/// # Panics
/// When the source cannot be built.
pub async fn source_of(connection: &S3Connection) -> S3Source {
    S3Source::connect("store", connection, &|_| Some("any".to_owned()))
        .await
        .unwrap()
}

/// [`source_of`] the connection that names `endpoint` and `settings`.
pub async fn source(endpoint: &str, settings: &str) -> S3Source {
    source_of(&connection(endpoint, &format!("{settings}{STATIC}"))).await
}

/// Static credentials read from a file that holds any value: the scripted server checks no signature.
///
/// # Panics
/// When the file cannot be written.
#[must_use]
pub fn file_credentials() -> String {
    let file = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-credential");
    // replaced whole: the tests run at once and all name it. The harness names a thread after its test.
    let own = format!(
        "{file}.{}",
        std::thread::current().name().unwrap().replace(':', "-")
    );
    std::fs::write(&own, "test").unwrap();
    std::fs::rename(own, file).unwrap();
    format!(
        "    credentials:\n      type: static\n      accessKeyId: {{fromFile: {file}}}\n      \
         {SIGNING_FIELD}: {{fromFile: {file}}}\n"
    )
}
