//! No credential reaches a log line at any level: the relay's log filter keeps the client libraries (AWS SDK, Valkey
//! client at `warn` and below, AWS SDK and OTLP exporter at `error`), whatever the file asks for. The rows run the real clients against
//! local listeners at `trace` level with run-time credentials and scan every captured line.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use semaffore_config::Connection;
use semaffore_core::source::Source;
use semaffore_s3::S3Source;
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};
use semaffore_valkey::{GlideOptions, ValkeyStore};
use tracing_subscriber::Layer;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

// base64 of probe words: decoded at run time, so no credential-shaped text sits in the source
const KEY_ID: &str = "enFrZXlwcm9iZTA=";
const SECRET: &str = "enFzZWNwcm9iZTE=";
const PASSWORD: &str = "enFwYXNzcHJvYmUy";
const USER: &str = "enF1c3Jwcm9iZTQ=";
// the text a collector puts in `partial_success.error_message`
const COLLECTOR_TEXT: &str = "Y29sbGVjdG9ycHJvYmU1";
const HEADER_VALUE: &str = "enFoZHJwcm9iZTM=";
// an assumed-role setting, and what an STS refusal quotes of it
const ROLE_ARN: &str = "YXJuOmF3czppYW06OjEyMzQ1Njc4OTAxMjpyb2xlL3pxcm9sZXByb2JlNg==";
const EXTERNAL_ID: &str = "enFleHRpZHByb2JlNw==";

fn decode(text: &str) -> String {
    String::from_utf8(
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, text).unwrap(),
    )
    .unwrap()
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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

impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// What the relay's own filter at `trace` lets through, and (`everything`) what an unfiltered subscriber would have
/// written, on one global subscriber (the clients log from threads of their own).
struct Captured {
    log: Log,
    everything: Log,
}

fn captured_both() -> &'static Captured {
    static LOG: OnceLock<Captured> = OnceLock::new();
    LOG.get_or_init(|| {
        let captured = Captured {
            log: Log::default(),
            everything: Log::default(),
        };
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(captured.log.clone())
                    .with_ansi(false)
                    .with_filter(semaffore::app::log_filter(tracing::Level::TRACE)),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(captured.everything.clone())
                    .with_ansi(false)
                    .with_filter(tracing_subscriber::filter::LevelFilter::TRACE),
            )
            .init();
        captured
    })
}

/// The relay's own filter at `trace`.
fn captured() -> &'static Log {
    &captured_both().log
}

fn assert_clean(text: &str, words: &[&str]) {
    for word in words {
        assert!(!text.contains(word), "a credential is in the log:\n{text}");
    }
}

/// What the client sent: one read, and for an HTTP request as many as it takes to reach the end of the headers.
fn request_of(stream: &mut impl Read) -> Vec<u8> {
    let mut request = Vec::new();
    let mut buf = vec![0_u8; 16 * 1024];
    loop {
        let n = stream.read(&mut buf).unwrap_or(0);
        request.extend_from_slice(&buf[..n]);
        let http = request.starts_with(b"GET ") || request.starts_with(b"POST ");
        if n == 0 || !http || request.windows(4).any(|end| end == b"\r\n\r\n") {
            return request;
        }
    }
}

/// A listener that answers every connection with `reply` after reading what the client sent; says so on `seen`.
fn listener(reply: impl AsRef<[u8]> + Send + 'static, seen: mpsc::Sender<Vec<u8>>) -> String {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in socket.incoming() {
            let Ok(mut stream) = stream else { break };
            let request = request_of(&mut stream);
            let _ = stream.write_all(reply.as_ref());
            let _ = seen.send(request);
        }
    });
    address
}

/// An OTLP/HTTP answer of a collector: 200, protobuf (the exporter of this build has `http-proto` only, and it is the
/// default protocol), one rejected span with `text` as the message. Encoded by hand: `ExportTraceServiceResponse`
/// field 1 is the partial success, whose field 1 is the rejected span count and field 2 the message.
fn partial_success_reply(text: &str) -> Vec<u8> {
    let mut partial = vec![0x08, 0x01, 0x12, u8::try_from(text.len()).unwrap()];
    partial.extend_from_slice(text.as_bytes());
    let mut body = vec![0x0a, u8::try_from(partial.len()).unwrap()];
    body.extend_from_slice(&partial);
    let mut reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    reply.extend_from_slice(&body);
    reply
}

/// Copy what a pipe of the child says into `sink` until it closes.
fn drain<R: Read + Send + 'static>(mut pipe: R, mut sink: Log) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut buf = [0_u8; 4096];
        while let Ok(n) = pipe.read(&mut buf) {
            if n == 0 {
                break;
            }
            let _ = sink.write_all(&buf[..n]);
        }
    })
}

/// The first request with bytes: a client, or the relay's own dial, may connect and send nothing.
fn first_request(rx: &mpsc::Receiver<Vec<u8>>) -> Vec<u8> {
    let bound = semaffore_testhelpers::scaled(Duration::from_secs(30));
    std::iter::from_fn(|| rx.recv_timeout(bound).ok())
        .find(|seen| !seen.is_empty())
        .expect("no request with bytes arrived")
}

/// `seconds` as the client timeouts of a bootstrap file take it, longer in a sanitized build: there a client that has
/// the plain bound can give up before it has sent anything.
fn client_timeout(seconds: u64) -> String {
    format!(
        "{}s",
        semaffore_testhelpers::scaled(Duration::from_secs(seconds)).as_secs()
    )
}

fn secret_file(word: &str) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), decode(word)).unwrap();
    file
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_s3_pass_logs_no_credential() {
    let log = captured();
    let (tx, rx) = mpsc::channel();
    let address = listener(
        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        tx,
    );
    let key = secret_file(KEY_ID);
    let secret = secret_file(SECRET);
    let yaml = format!(
        "version: 2\nconnections:\n  s3: {{type: s3, region: us-east-1, endpoint: \"http://{address}\", pathStyle: true, bucket: b, retry: {{maxAttempts: 1}}, timeouts: {{connect: {connect}, request: {request}}}, credentials: {{type: static, accessKeyId: {{fromFile: {}}}, secretAccessKey: {{fromFile: {}}}}}}}\nflagSets:\n  sources: [{{connection: s3, prefix: flagsets/}}]\n",
        key.path().display(),
        secret.path().display(),
        connect = client_timeout(10),
        request = client_timeout(30),
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::S3(conn)) = bootstrap.connections.get("s3") else {
        unreachable!()
    };
    let source = S3Source::connect("s3", conn, &|_| None).await.unwrap();
    let _ = source.list("flagsets/").await;
    let request = first_request(&rx);
    // the request carries the credential: the row proves the client did sign with it
    assert!(
        String::from_utf8_lossy(&request).contains(&decode(KEY_ID)),
        "a request of {} bytes without the key id: {:?}",
        request.len(),
        String::from_utf8_lossy(&request)
    );
    assert_clean(&log.text(), &[&decode(KEY_ID), &decode(SECRET)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_valkey_connect_logs_no_password() {
    let log = captured();
    let (tx, rx) = mpsc::channel();
    let address = listener(b"-ERR refused\r\n", tx);
    let password = secret_file(PASSWORD);
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{address}\"], username: {}, password: {{fromFile: {}}}, timeouts: {{connect: {bound}, io: {bound}}}}}\n{FLAG_CONNECTION}{FLAG_SECTION}",
        decode(USER),
        password.path().display(),
        bound = client_timeout(2),
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        unreachable!()
    };
    let bound = semaffore_testhelpers::scaled(Duration::from_secs(60));
    let made = tokio::time::timeout(
        bound,
        ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None),
    )
    .await;
    // the start check dials and probes too, when the client could be made
    if let Ok(Ok(store)) = made {
        let _ = tokio::time::timeout(bound, store.probe()).await;
    }
    let request = first_request(&rx);
    assert!(String::from_utf8_lossy(&request).contains(&decode(PASSWORD)));
    assert_clean(&log.text(), &[&decode(PASSWORD), &decode(USER)]);
}

/// The relay binary with an OTLP header from the environment: the export reaches the listener with the header, and
/// no line of the output holds its value.
#[test]
fn an_otlp_export_logs_no_header_value() {
    let (tx, rx) = mpsc::channel();
    let address = listener(
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        tx,
    );
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    std::fs::write(
        dir.path().join("flagsets/a.yaml"),
        "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n",
    )
    .unwrap();
    let config = dir.path().join("bootstrap.yaml");
    let api_port = semaffore_testhelpers::free_port();
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nobservability:\n  logging: {{level: debug}}\n  tracing: {{otlpEndpoint: \"http://{address}\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", &config)
        .env(
            "OTEL_EXPORTER_OTLP_HEADERS",
            format!("x-probe={}", decode(HEADER_VALUE)),
        )
        .env("OTEL_BSP_SCHEDULE_DELAY", "50")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let out = Log::default();
    let mut readers = Vec::new();
    if let Some(pipe) = child.stdout.take() {
        readers.push(drain(pipe, out.clone()));
    }
    if let Some(pipe) = child.stderr.take() {
        readers.push(drain(pipe, out.clone()));
    }
    let request = rx.recv_timeout(semaffore_testhelpers::scaled(Duration::from_secs(60)));
    let _ = child.kill();
    let _ = child.wait();
    for reader in readers {
        let _ = reader.join();
    }
    let request = request.unwrap_or_else(|_| panic!("no export arrived; output:\n{}", out.text()));
    assert!(String::from_utf8_lossy(&request).contains(&decode(HEADER_VALUE)));
    assert_clean(&out.text(), &[&decode(HEADER_VALUE)]);
}

/// An STS refusal quotes the role and may quote the external id, and the AWS SDK puts that text in a `warn` line: at
/// the most verbose level of the file neither reaches the output, and the relay's own line names the connection.
#[test]
fn a_refused_assume_role_logs_no_role_and_no_external_id() {
    let (tx, rx) = mpsc::channel();
    let address = listener(sts_refusal(), tx);
    let dir = tempfile::tempdir().unwrap();
    let external_id = secret_file(EXTERNAL_ID);
    let config = dir.path().join("bootstrap.yaml");
    let api_port = semaffore_testhelpers::free_port();
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  flagstore: {{type: s3, region: us-east-1, endpoint: \"http://{address}\", pathStyle: true, bucket: b, retry: {{maxAttempts: 1}}, credentials: {{type: assumeRole, roleArn: \"{}\", externalId: {{fromFile: {}}}, stsEndpoint: \"http://{address}\"}}}}\nflagSets:\n  jitter: 0\n  sources: [{{connection: flagstore, prefix: flagsets/}}]\nobservability:\n  logging: {{level: debug}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
            decode(ROLE_ARN),
            external_id.path().display(),
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", &config)
        .env("AWS_ACCESS_KEY_ID", decode(KEY_ID))
        .env("AWS_SECRET_ACCESS_KEY", decode(SECRET))
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let out = Log::default();
    let mut readers = Vec::new();
    if let Some(pipe) = child.stdout.take() {
        readers.push(drain(pipe, out.clone()));
    }
    if let Some(pipe) = child.stderr.take() {
        readers.push(drain(pipe, out.clone()));
    }
    let request = rx.recv_timeout(semaffore_testhelpers::scaled(Duration::from_secs(60)));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    // the relay's line comes after the SDK gave up, so whatever the SDK logs is already there
    let named = || {
        out.text().lines().any(|line| {
            line.contains("could not be listed") && line.contains("\"connection\":\"flagstore\"")
        })
    };
    let told = runtime.block_on(semaffore_testhelpers::wait_until(
        Duration::from_millis(20),
        Duration::from_secs(60),
        async || named(),
    ));
    let _ = child.kill();
    let _ = child.wait();
    for reader in readers {
        let _ = reader.join();
    }
    let text = out.text();
    assert!(request.is_ok(), "no request to STS; output:\n{text}");
    assert!(told, "no line of the relay names the connection:\n{text}");
    assert_clean(&text, &[&decode(ROLE_ARN), &decode(EXTERNAL_ID)]);
}

/// The answer of STS to a caller that may not assume the role, quoting the role and the external id.
fn sts_refusal() -> Vec<u8> {
    let body = format!(
        "<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>not authorized to assume {} with external id {}</Message></Error><RequestId>r</RequestId></ErrorResponse>",
        decode(ROLE_ARN),
        decode(EXTERNAL_ID),
    );
    let reply = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    reply.into_bytes()
}

/// A collector that answers an export with a partial success: the exporter library logs the text of
/// `partial_success.error_message` at `warn` under a target of its own, and a collector can put anything in it. The
/// filter keeps that target below `warn`, so no line holds the collector text. The tracer is shut down, which flushes
/// the export and waits for the answer: nothing is waited for by time.
#[test]
fn an_otlp_partial_success_text_of_the_collector_is_not_logged() {
    let captured = captured_both();
    let log = &captured.log;
    let (tx, rx) = mpsc::channel();
    let address = listener(partial_success_reply(&decode(COLLECTOR_TEXT)), tx);
    let settings = semaffore_otel::Settings {
        endpoint: Some(format!("http://{address}")),
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: semaffore_otel::Variables::default(),
    };
    let tracer = semaffore_otel::OtelTracer::otlp(&settings).unwrap();
    drop(semaffore_core::trace::Tracer::background(
        &tracer,
        semaffore_core::trace::Component::FlagSource,
        "poll",
    ));
    tracer
        .shutdown(semaffore_testhelpers::scaled(Duration::from_secs(10)))
        .unwrap();
    let request = rx
        .recv_timeout(semaffore_testhelpers::scaled(Duration::from_secs(10)))
        .unwrap();
    assert!(!request.is_empty(), "the collector got the export");
    // the fixture does reach the library's warning: without the filter the collector text is in the log
    assert!(
        captured.everything.text().contains(&decode(COLLECTOR_TEXT)),
        "the partial success did not reach the exporter's warning"
    );
    assert_clean(&log.text(), &[&decode(COLLECTOR_TEXT)]);
}
