//! The access log and the log line format, read from the standard error of the relay.

#![cfg(test)]

use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::routing::get;
use base64::Engine;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore::logline::LogLine;
use semaffore_config::LogFormat;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, MainService, Settings};
use semaffore_http::traced::Traced;
use semaffore_testhelpers::{FixedClock, free_port, wait_until};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use tracing_subscriber::fmt::MakeWriter;

/// The key of the flag set.
const KEY_B64: &str = "YWNjZXNzLWxvZy1rZXk=";
/// What a caller sends where it may send anything: no log line may hold it.
const MARKER_B64: &str = "bWFya2VyLTdmM2E5";

fn decode(text: &str) -> String {
    String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .unwrap(),
    )
    .unwrap()
}

struct Relay {
    child: Child,
    dir: tempfile::TempDir,
    base: String,
}

impl Drop for Relay {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

impl Relay {
    async fn start(logging: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().display().to_string();
        let port = free_port();
        std::fs::create_dir(dir.path().join("flagsets")).unwrap();
        std::fs::write(
            dir.path().join("flagsets/s.yaml"),
            format!("apiKeys: [{}]\nflags:\n  - key: f.yaml\n", decode(KEY_B64)),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("f.yaml"),
            "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("bootstrap.yaml"),
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\ncacheDir: {root}/cache\nobservability:\n  logging: {logging}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
            ),
        )
        .unwrap();
        let log = std::fs::File::create(dir.path().join("stderr.log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env_remove("SEMAPHORE_CACHE_DIR")
            .env("SEMAPHORE_CONFIG", dir.path().join("bootstrap.yaml"))
            .stdout(Stdio::null())
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        let relay = Self {
            child,
            dir,
            base: format!("http://127.0.0.1:{port}"),
        };
        let ready = format!("{}/readyz", relay.base);
        let became = wait_until(
            Duration::from_millis(20),
            Duration::from_secs(60),
            async || {
                reqwest::get(&ready)
                    .await
                    .is_ok_and(|answer| answer.status() == 200)
            },
        )
        .await;
        assert!(became, "the relay did not get ready: {}", relay.log());
        relay
    }

    async fn post(&self, path: &str, key: &str, body: &str) -> u16 {
        reqwest::Client::new()
            .post(format!("{}{path}", self.base))
            .header("X-API-Key", key)
            .header("X-Marker", decode(MARKER_B64))
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("stderr.log")).unwrap()
    }
}

/// One request of each kind, with the marker as key, flag key, context value, query and header.
async fn traffic(relay: &Relay) -> [u16; 4] {
    let (key, marker) = (decode(KEY_B64), decode(MARKER_B64));
    let body = json!({"context": {"targetingKey": marker, "attr": marker}}).to_string();
    let one = "/ofrep/v1/evaluate/flags";
    [
        relay
            .post(&format!("{one}/f?q={marker}"), &key, &body)
            .await,
        relay.post(&format!("{one}/f"), &key, &marker).await,
        relay.post(&format!("{one}/{marker}"), &key, &body).await,
        relay.post(&format!("{one}/f"), &marker, &body).await,
    ]
}

/// The access log lines of a JSON log: the level, message, route, status and error of each, in order, and whether it
/// has the keys of the line and no other.
fn access_lines(log: &str) -> Vec<Value> {
    log.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .filter(|line| line.get("route").is_some_and(|route| route != "/readyz"))
        .map(|line| {
            let mut keys: Vec<&str> = line
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            keys.retain(|key| *key != "error");
            keys.sort_unstable();
            assert_eq!(
                keys,
                [
                    "caller", "latency", "level", "method", "msg", "route", "size", "status", "ts"
                ],
                "{line}"
            );
            json!([
                line["level"],
                line["msg"],
                line["method"],
                line["route"],
                line["status"],
                line["error"]
            ])
        })
        .collect()
}

#[tokio::test]
async fn access_log_lines() {
    struct Case {
        name: &'static str,
        logging: &'static str,
        want: Vec<Value>,
    }
    let one = "/ofrep/v1/evaluate/flags/{flagKey}";
    let ok = json!(["debug", "Success", "POST", one, 200, null]);
    let bad = json!(["warn", "Client error", "POST", one, 400, "Bad Request"]);
    let unknown = json!(["warn", "Client error", "POST", one, 404, "Not Found"]);
    let refused = json!(["debug", "Client error", "POST", one, 401, "Unauthorized"]);
    let lost = json!(["debug", "Client error", "GET", "/", 404, "Not Found"]);
    let cases = [
        Case {
            name: "debug writes every request",
            logging: "{level: debug}",
            want: vec![ok, bad.clone(), unknown.clone(), refused, lost],
        },
        Case {
            name: "info leaves out success, a refused key and an unmatched path",
            logging: "{level: info, format: json}",
            want: vec![bad, unknown],
        },
    ];
    for case in cases {
        let relay = Relay::start(case.logging).await;
        assert_eq!(traffic(&relay).await, [200, 400, 404, 401], "{}", case.name);
        let lost = format!("{}/{}", relay.base, decode(MARKER_B64));
        assert_eq!(
            reqwest::get(lost).await.unwrap().status(),
            404,
            "{}",
            case.name
        );
        let log = relay.log();
        assert_eq!(access_lines(&log), case.want, "{}: {log}", case.name);
        assert!(
            log.contains("\"msg\":\"The ops listener is not configured: ")
                && log.contains("\"notServed\":\"/info\""),
            "{}: {log}",
            case.name
        );
        for secret in [decode(MARKER_B64), decode(KEY_B64)] {
            assert!(!log.contains(&secret), "{}: {log}", case.name);
        }
        assert_eq!(
            log.contains("\"route\":\"/readyz\""),
            case.logging.contains("debug"),
            "{}: a probe is logged at debug only",
            case.name
        );
    }
}

#[tokio::test]
async fn text_format_is_logfmt() {
    let relay = Relay::start("{level: info, format: text}").await;
    traffic(&relay).await;
    let log = relay.log();
    let line = log
        .lines()
        .find(|line| line.contains("status=404"))
        .unwrap();
    let keys: Vec<&str> = [
        "ts=",
        " level=warn ",
        " caller=",
        " msg=\"Client error\" ",
        " method=POST ",
        " route=/ofrep/v1/evaluate/flags/{flagKey} ",
        " status=404 ",
        " latency=",
        " size=",
        " error=\"Not Found\"",
    ]
    .into_iter()
    .filter(|part| !line.contains(part))
    .collect();
    assert_eq!(keys, Vec::<&str>::new(), "{line}");
    assert!(line.starts_with("ts="), "{line}");
}

#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Sink {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

async fn broken() -> &'static str {
    std::panic::resume_unwind(Box::new("no text of this is logged"))
}

#[tokio::test]
async fn a_server_error_in_a_traced_request() {
    let sink = Sink::default();
    let subscriber = tracing_subscriber::fmt()
        .event_format(LogLine::new(LogFormat::Json, Arc::new(FixedClock::epoch())))
        .with_writer(sink.clone())
        .finish();
    let _default = tracing::subscriber::set_default(subscriber);
    let state = AppState {
        registry: Arc::new(Registry::new()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    };
    let tracer = semaffore_otel::OtelTracer::with_simple_exporter(
        &semaffore_otel::Settings {
            endpoint: None,
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            trusted_caller: false,
            version: "test".to_owned(),
            ca_pem: None,
            variables: semaffore_otel::Variables::default(),
        },
        InMemorySpanExporter::default(),
    );
    let routes = Router::new().route("/broken", get(broken));
    let service = Traced::new(MainService::new(routes, &state), Arc::new(tracer));
    let request = Request::get("/broken").body(Body::empty()).unwrap();
    assert_eq!(service.oneshot(request).await.unwrap().status(), 500);
    let log = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let got: Vec<Value> = lines
        .iter()
        .map(|line| {
            let id = |key: &str| line[key].as_str().map(str::len);
            json!([
                line["level"],
                line["ts"],
                line["status"],
                line["error"],
                id("trace_id"),
                id("span_id")
            ])
        })
        .collect();
    // the panic and the access log line, both inside the span of the request
    assert_eq!(
        got,
        [
            json!(["error", 0.0, null, null, 32, 16]),
            json!(["error", 0.0, 500, "panic recovered", 32, 16]),
        ],
        "{log}"
    );
}
