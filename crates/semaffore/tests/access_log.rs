//! The access log and the log line format, read from the standard error of the relay.

#![cfg(test)]

use semaffore_testhelpers::LogBuffer;
use std::collections::HashSet;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::http::request::Builder;
use axum::routing::get;
use base64::Engine;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::rstest;
use semaffore::logs;
use semaffore::streaming::prepare;
use semaffore_config::LogFormat;
use semaffore_core::{Elapsed, Registry, Snapshot, Status};
use semaffore_http::Traced;
use semaffore_http::{
    AccessClock, ApiDocs, AppState, MainService, Settings, ops_router, ops_service, router,
};
use semaffore_http::{Line, Port};
use semaffore_testhelpers::{FixedClock, free_port, wait_until};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tower::ServiceExt as _;
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt as _;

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
        Self::start_with(logging, &[]).await
    }

    async fn start_with(logging: &str, env: &[(&str, &str)]) -> Self {
        Self::start_to(logging, env, None).await
    }

    /// As [`Relay::start_with`]; with `ops`, the relay also listens there and its standard error is a pipe that nothing
    /// reads.
    async fn start_to(logging: &str, env: &[(&str, &str)], ops: Option<u16>) -> Self {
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
        let ops_listener = ops.map_or_else(String::new, |port| {
            format!("    - {{name: ops, role: ops, address: \"127.0.0.1:{port}\"}}\n")
        });
        std::fs::write(
            dir.path().join("bootstrap.yaml"),
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\ncacheDir: {root}/cache\nobservability:\n  logging: {logging}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n{ops_listener}"
            ),
        )
        .unwrap();
        let log = std::fs::File::create(dir.path().join("stderr.log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env_remove("SEMAPHORE_CACHE_DIR")
            .env_remove("SEMAPHORE_LOG_LEVEL")
            .env_remove("SEMAPHORE_LOG_FORMAT")
            .envs(env.iter().copied())
            .env("SEMAPHORE_CONFIG", dir.path().join("bootstrap.yaml"))
            .stdout(Stdio::null())
            .stderr(if ops.is_some() {
                Stdio::piped()
            } else {
                Stdio::from(log)
            })
            .spawn()
            .unwrap();
        let relay = Self {
            child,
            dir,
            base: format!("http://127.0.0.1:{port}"),
        };
        let ready = format!("{}/readyz", relay.base);
        let became = wait_until(Duration::from_millis(20), async || {
            reqwest::get(&ready)
                .await
                .is_ok_and(|answer| answer.status() == 200)
        })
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

    /// Stop the relay and give its whole log: the lines are written by a thread of their own, and the stop writes
    /// what is queued.
    fn stopped_log(&mut self) -> String {
        let stopped = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(stopped.success());
        assert!(self.child.wait().unwrap().success());
        self.log()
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
                    "latency",
                    "level",
                    "message",
                    "method",
                    "route",
                    "size",
                    "status",
                    "target",
                    "timestamp"
                ],
                "{line}"
            );
            json!([
                line["level"],
                line["message"],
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
    let ok = json!(["DEBUG", "Success", "POST", one, 200, null]);
    let bad = json!(["WARN", "Client error", "POST", one, 400, "Bad Request"]);
    let unknown = json!(["WARN", "Client error", "POST", one, 404, "Not Found"]);
    let refused = json!(["DEBUG", "Client error", "POST", one, 401, null]);
    let lost = json!(["DEBUG", "Client error", "GET", "/", 404, "Not Found"]);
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
        let mut relay = Relay::start(case.logging).await;
        assert_eq!(traffic(&relay).await, [200, 400, 404, 401], "{}", case.name);
        let lost = format!("{}/{}", relay.base, decode(MARKER_B64));
        assert_eq!(
            reqwest::get(lost).await.unwrap().status(),
            404,
            "{}",
            case.name
        );
        let log = relay.stopped_log();
        assert_eq!(access_lines(&log), case.want, "{}: {log}", case.name);
        assert!(
            log.contains("\"message\":\"The ops listener is not configured: ")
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

/// `text` is the text formatter of the library: the time, the level, the target, the message, then the fields.
#[tokio::test]
async fn text_format_is_the_library_one() {
    let mut relay = Relay::start("{level: info, format: text}").await;
    traffic(&relay).await;
    let log = relay.stopped_log();
    let line = log
        .lines()
        .find(|line| line.contains("status=404"))
        .unwrap();
    let missing: Vec<&str> = [
        "  WARN semaffore_http::access: Client error ",
        " method=\"POST\" ",
        " route=\"/ofrep/v1/evaluate/flags/{flagKey}\" ",
        " status=404 ",
        " latency=",
        " size=",
        " error=\"Not Found\"",
    ]
    .into_iter()
    .filter(|part| !line.contains(part))
    .collect();
    assert_eq!(missing, Vec::<&str>::new(), "{line}");
    assert!(line.split_once('Z').is_some(), "{line}");
}

async fn broken() -> &'static str {
    std::panic::resume_unwind(Box::new("no text of this is logged"))
}

#[tokio::test]
async fn a_server_error_in_a_traced_request() {
    let sink = LogBuffer::default();
    let subscriber = lines_of(&sink, tracing::Level::INFO);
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
    let service = Traced::new(MainService::keyed(routes, &state), Arc::new(tracer));
    let request = Request::get("/broken").body(Body::empty()).unwrap();
    assert_eq!(service.oneshot(request).await.unwrap().status(), 500);
    let log = sink.text();
    let lines: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let got: Vec<Value> = lines
        .iter()
        .map(|line| {
            let id = |key: &str| line["span"][key].as_str().map(str::len);
            json!([
                line["level"],
                line["timestamp"].as_str().map(|at| at.ends_with('Z')),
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
            json!(["ERROR", true, null, null, 32, 16]),
            json!(["ERROR", true, 500, "panic recovered", 32, 16]),
        ],
        "{log}"
    );
}

/// Lines of `level` and up, as the relay writes them, into `sink`.
fn lines_of(
    sink: &LogBuffer,
    level: tracing::Level,
) -> impl tracing::Subscriber + Send + Sync + use<> {
    tracing_subscriber::registry()
        .with(LevelFilter::from_level(level))
        .with(logs::layer(LogFormat::Json, sink.clone()))
}

fn parsed(sink: &LogBuffer) -> Vec<Value> {
    let log = sink.text();
    log.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn state() -> AppState {
    AppState {
        registry: Arc::new(Registry::new()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    }
}

fn traced(routes: Router) -> Traced<MainService<Router>> {
    traced_service(MainService::keyed(routes, &state()))
}

fn traced_service(service: MainService<Router>) -> Traced<MainService<Router>> {
    let tracer = semaffore_otel::OtelTracer::with_simple_exporter(
        &semaffore_otel::Settings {
            endpoint: None,
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            // the trace ID of a request is the one of its `traceparent`
            trusted_caller: true,
            version: "test".to_owned(),
            ca_pem: None,
            variables: semaffore_otel::Variables::default(),
        },
        InMemorySpanExporter::default(),
    );
    Traced::new(service, Arc::new(tracer))
}

/// The requests of the interleave row.
const REQUESTS: usize = 16;

#[derive(Clone)]
struct Gates {
    entered: mpsc::Sender<()>,
    open: Arc<[Notify; REQUESTS]>,
}

async fn gated(State(gates): State<Gates>, Path(request): Path<usize>) -> StatusCode {
    tracing::warn!(request, "entered");
    gates.entered.send(()).await.unwrap();
    gates.open[request].notified().await;
    tracing::warn!(request, "resumed");
    StatusCode::BAD_REQUEST
}

/// Every request is inside its handler at once, and they are released in the opposite order, on a runtime with
/// several threads: each line has the trace ID of its own request and one span ID of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_line_of_interleaved_requests_has_the_ids_of_its_request() {
    let sink = LogBuffer::default();
    let subscriber = tracing::Dispatch::new(lines_of(&sink, tracing::Level::WARN));
    let (entered, mut inside) = mpsc::channel(REQUESTS);
    let gates = Gates {
        entered,
        open: Arc::new(std::array::from_fn(|_| Notify::new())),
    };
    let routes = Router::new()
        .route("/gate/{index}", get(gated))
        .with_state(gates.clone());
    let service = traced(routes);
    let trace_of = |request: usize| format!("{:032x}", request + 1);
    let mut answers = Vec::new();
    for request in 0..REQUESTS {
        let parent = format!("00-{}-{:016x}-01", trace_of(request), 1);
        let asked = Request::get(format!("/gate/{request}"))
            .header("traceparent", parent)
            .body(Body::empty())
            .unwrap();
        let answer = service.clone().oneshot(asked);
        answers.push(tokio::spawn(answer.with_subscriber(subscriber.clone())));
        inside.recv().await.unwrap();
    }
    for (request, answer) in answers.into_iter().enumerate().rev() {
        gates.open[request].notify_one();
        assert_eq!(answer.await.unwrap().unwrap().status(), 400);
    }
    let lines = parsed(&sink);
    let got: Vec<(&str, &str)> = lines
        .iter()
        .map(|line| {
            (
                line["message"].as_str().unwrap(),
                line["span"]["trace_id"].as_str().unwrap_or("none"),
            )
        })
        .collect();
    let traces: Vec<String> = (0..REQUESTS).map(trace_of).collect();
    let want: Vec<(&str, &str)> = traces
        .iter()
        .map(|trace| ("entered", trace.as_str()))
        .chain(traces.iter().rev().flat_map(|trace| {
            [
                ("resumed", trace.as_str()),
                ("Client error", trace.as_str()),
            ]
        }))
        .collect();
    assert_eq!(got, want);
    let spans: HashSet<(&str, &str)> = lines
        .iter()
        .map(|line| {
            let id = |key: &str| line["span"][key].as_str().unwrap();
            (id("trace_id"), id("span_id"))
        })
        .collect();
    assert_eq!(spans.len(), REQUESTS, "{spans:?}");
}

/// The line of a request whose client went away is written when the request is dropped, inside its span (Go logs it
/// with the context of the request).
#[tokio::test]
async fn the_line_of_an_abandoned_request_has_its_ids() {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
    let routes = Router::new().route("/never", get(std::future::pending::<()>));
    let asked = Request::get("/never").body(Body::empty()).unwrap();
    let mut answer = Box::pin(traced(routes).oneshot(asked));
    tokio::select! {
        biased;
        _ = &mut answer => panic!("there is no answer"),
        () = std::future::ready(()) => {}
    }
    drop(answer);
    let got: Vec<Value> = parsed(&sink)
        .iter()
        .filter(|line| line.get("status").is_some())
        .map(|line| {
            json!([
                line["status"],
                line["span"]["trace_id"].as_str().map(str::len),
                line["span"]["span_id"].as_str().map(str::len)
            ])
        })
        .collect();
    assert_eq!(got, [json!([499, 32, 16])]);
}

/// `/info` is a path of monitoring: its line is written at debug only.
#[tokio::test]
async fn info_is_logged_at_debug_only() {
    struct Case {
        name: &'static str,
        level: tracing::Level,
        want: Vec<Value>,
    }
    let cases = [
        Case {
            name: "info",
            level: tracing::Level::INFO,
            want: Vec::new(),
        },
        Case {
            name: "debug",
            level: tracing::Level::DEBUG,
            want: vec![json!(["DEBUG", "/info", 200])],
        },
    ];
    for case in cases {
        let sink = LogBuffer::default();
        let _default = tracing::subscriber::set_default(lines_of(&sink, case.level));
        let asked = Request::get("/info").body(Body::empty()).unwrap();
        let answer = ops_router(state()).oneshot(asked).await.unwrap();
        assert_eq!(answer.status(), 200, "{}", case.name);
        let got: Vec<Value> = parsed(&sink)
            .iter()
            .filter(|line| line.get("route").is_some())
            .map(|line| json!([line["level"], line["route"], line["status"]]))
            .collect();
        assert_eq!(got, case.want, "{}", case.name);
    }
}

/// The routes of the `OpenAPI` document and its page have names of their own, one for every file of the page.
#[rstest]
#[case::document(true, "GET", "/swagger/openapi.json", "/swagger/openapi.json", 200)]
#[case::without_slash(true, "GET", "/swagger", "/swagger", 307)]
#[case::with_slash(true, "GET", "/swagger/", "/swagger/", 302)]
#[case::page(true, "GET", "/swagger/index.html", "/swagger/{name}", 200)]
#[case::asset(true, "HEAD", "/swagger/swagger-ui.css", "/swagger/{name}", 200)]
#[case::no_such_asset(true, "GET", "/swagger/nothing.js", "/swagger/{name}", 404)]
#[case::no_route(true, "GET", "/swagger/a/b", "/", 404)]
#[case::other_method(true, "POST", "/swagger/openapi.json", "/", 404)]
#[case::documents_off(false, "GET", "/swagger/openapi.json", "/", 404)]
#[tokio::test]
async fn the_line_of_a_documentation_request_names_its_route(
    #[case] enabled: bool,
    #[case] method: &str,
    #[case] path: &str,
    #[case] route: &str,
    #[case] status: u16,
) {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
    let app = ops_router(AppState {
        settings: Arc::new(Settings {
            api_docs: enabled.then(ApiDocs::default),
            ..Settings::default()
        }),
        ..state()
    });
    let asked = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .unwrap();

    let answer = app.oneshot(asked).await.unwrap();

    assert_eq!(answer.status(), status);
    let got: Vec<Value> = parsed(&sink)
        .iter()
        .filter(|line| line.get("route").is_some())
        .map(|line| json!([line["level"], line["route"], line["status"]]))
        .collect();
    // a file that is not there is at debug, as a path with no route: a caller without a key picks it
    assert_eq!(got, [json!(["DEBUG", route, status])]);
}

/// A clock of the access log that counts its reads.
#[derive(Default)]
struct Reads(AtomicUsize);

impl Elapsed for Reads {
    fn elapsed(&self) -> Duration {
        self.0.fetch_add(1, Ordering::Relaxed);
        Duration::ZERO
    }
}

/// With the debug level off, a refused key does no work of the access log beyond the check of the level: the line is
/// not begun, so its clock is not read and nothing of the request is kept. Go writes one debug line for it.
#[tokio::test]
async fn a_refused_key_builds_no_line_below_debug() {
    struct Case {
        name: &'static str,
        level: tracing::Level,
        reads: usize,
        want: Vec<Value>,
    }
    let cases = [
        Case {
            name: "info",
            level: tracing::Level::INFO,
            reads: 0,
            want: Vec::new(),
        },
        Case {
            name: "debug",
            level: tracing::Level::DEBUG,
            reads: 2,
            want: vec![json!(["DEBUG", "Client error", 401, null])],
        },
    ];
    for case in cases {
        let sink = LogBuffer::default();
        let _default = tracing::subscriber::set_default(lines_of(&sink, case.level));
        let flags = semaffore_testhelpers::flags(
            "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        )
        .unwrap()
        .0;
        let queries = semaffore_eval::Queries::for_flags(flags.values());
        let registry = Registry::new();
        registry.store(Snapshot::new(vec![semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            vec![semaffore_config::ApiKey::from(decode(KEY_B64))],
            (flags, queries),
            String::new(),
            Arc::default(),
        )]));
        let reads = Arc::new(Reads::default());
        let app = router(AppState {
            registry: Arc::new(registry),
            settings: Arc::new(Settings {
                access_clock: AccessClock(Arc::<Reads>::clone(&reads)),
                ..Settings::default()
            }),
            ..state()
        });
        let asked = Request::post("/ofrep/v1/evaluate/flags/f")
            .header("X-API-Key", decode(MARKER_B64))
            .body(Body::empty())
            .unwrap();
        let answer = app.oneshot(asked).await.unwrap();
        assert_eq!(answer.status(), 401, "{}", case.name);
        assert_eq!(reads.0.load(Ordering::Relaxed), case.reads, "{}", case.name);
        let got: Vec<Value> = parsed(&sink)
            .iter()
            .map(|line| {
                json!([
                    line["level"],
                    line["message"],
                    line["status"],
                    line["error"]
                ])
            })
            .collect();
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[tokio::test]
async fn the_environment_wins_over_the_file_for_level_and_format() {
    let env = [
        ("SEMAPHORE_LOG_LEVEL", "debug"),
        ("SEMAPHORE_LOG_FORMAT", "text"),
    ];
    let mut relay = Relay::start_with("{level: error, format: json}", &env).await;
    traffic(&relay).await;
    let log = relay.stopped_log();
    assert!(
        log.contains(" DEBUG semaffore_http::access: Success "),
        "{log}"
    );
}

#[test]
fn an_unknown_log_variable_refuses_the_start_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        "version: 2\nconnections:\n  c: {type: file, path: .}\nflagSets:\n  sources: [{connection: c}]\n",
    )
    .unwrap();
    for (variable, value) in [
        ("SEMAPHORE_LOG_LEVEL", "trace"),
        ("SEMAPHORE_LOG_FORMAT", "logfmt"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env_remove("SEMAPHORE_LOG_LEVEL")
            .env_remove("SEMAPHORE_LOG_FORMAT")
            .env("SEMAPHORE_CONFIG", &config)
            .env(variable, value)
            .output()
            .unwrap();
        let told = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success(), "{variable}: {told}");
        assert!(told.contains(variable), "{variable}: {told}");
    }
}

fn asked(method: &str, path: &str) -> Builder {
    Request::builder().method(method).uri(path)
}

/// The route and the level of a line are those of the listener that answered, on the path that it served.
#[tokio::test]
async fn a_line_is_of_the_routes_of_its_listener() {
    struct Case {
        name: &'static str,
        ops: bool,
        level: tracing::Level,
        request: Builder,
        want: Vec<Value>,
    }
    let case = |name, ops, level, request, want| Case {
        name,
        ops,
        level,
        request,
        want,
    };
    let (debug, info) = (tracing::Level::DEBUG, tracing::Level::INFO);
    let preflight = asked("OPTIONS", "/ofrep/v1/evaluate/flags")
        .header("Origin", "https://page.example")
        .header("Access-Control-Request-Method", "TRACE");
    let cases = [
        case(
            "in-process evaluation off: its path has no route",
            false,
            debug,
            asked("POST", "/v1/flag/configuration"),
            vec![json!(["DEBUG", "/", 404])],
        ),
        case(
            "a path of the main port has no route on the ops port",
            true,
            debug,
            asked("POST", "/ofrep/v1/evaluate/flags"),
            vec![json!(["DEBUG", "/", 404])],
        ),
        case(
            "a probe is known by its cleaned path",
            true,
            debug,
            asked("GET", "/x/../info"),
            vec![json!(["DEBUG", "/info", 200])],
        ),
        case(
            "a probe that is not ready stays quiet by its cleaned path",
            true,
            info,
            asked("GET", "//readyz"),
            Vec::new(),
        ),
        case(
            "a refused preflight warns",
            false,
            info,
            preflight,
            vec![json!(["WARN", "/", 403])],
        ),
    ];
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for case in cases {
        let sink = LogBuffer::default();
        let _default = tracing::subscriber::set_default(lines_of(&sink, case.level));
        let request = case.request.body(Body::empty()).unwrap();
        if case.ops {
            ops_router(state()).oneshot(request).await.unwrap();
        } else {
            router(state()).oneshot(request).await.unwrap();
        }
        let lines: Vec<Value> = parsed(&sink)
            .iter()
            .filter(|line| line.get("route").is_some())
            .map(|line| json!([line["level"], line["route"], line["status"]]))
            .collect();
        got.push((case.name, lines));
        want.push((case.name, case.want));
    }
    assert_eq!(got, want);
}

/// The ops port writes the line of a panic and of an abandoned request as the main port does.
#[tokio::test]
async fn the_ops_port_tells_a_panic_and_an_abandoned_request() {
    let mut got = Vec::new();
    for path in ["/never", "/broken"] {
        let sink = LogBuffer::default();
        let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
        let routes = Router::new()
            .route("/broken", get(broken))
            .route("/never", get(std::future::pending::<()>));
        let request = Request::get(path).body(Body::empty()).unwrap();
        let mut answer = Box::pin(ops_service(routes, state()).oneshot(request));
        tokio::select! {
            biased;
            _ = &mut answer => {}
            () = std::future::ready(()) => {}
        }
        drop(answer);
        got.extend(
            parsed(&sink)
                .iter()
                .filter(|line| line.get("status").is_some())
                .map(|line| json!([path, line["status"], line["error"]])),
        );
    }
    assert_eq!(
        got,
        [
            json!(["/never", 499, null]),
            json!(["/broken", 500, "panic recovered"])
        ]
    );
}

/// A monitoring path that its listener has no route for is a path with no route: its 404 is `debug`.
#[test]
fn a_404_of_a_monitoring_path_is_a_debug_line() {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
    let request = asked("GET", "/metrics").body(Body::empty()).unwrap();
    Line::of(&request, Duration::ZERO, Port::Ops { docs: false }).write(
        Duration::ZERO,
        404,
        0,
        None,
    );
    let lines = parsed(&sink);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["level"], "DEBUG", "{lines:?}");
}

/// A stream that is off is a path with no route: a caller without a key, who picks the path, cannot fill the log with
/// warnings by asking for it.
#[tokio::test]
async fn a_stream_that_is_off_is_logged_as_a_path_with_no_route() {
    const SSE: &str = "/stream/v1/sse/flag/change";
    const WS: &str = "/stream/v1/ws/flag/change";
    struct Case {
        name: &'static str,
        streams: &'static str,
        path: &'static str,
        want: Value,
    }
    let case = |name, streams, path, want| Case {
        name,
        streams,
        path,
        want,
    };
    let cases = [
        case(
            "SSE on",
            "{sse: {enabled: true}}",
            SSE,
            json!(["DEBUG", SSE, 401]),
        ),
        case(
            "SSE off",
            "{websocket: {enabled: true}}",
            SSE,
            json!(["DEBUG", "/", 404]),
        ),
        case(
            "WebSocket on",
            "{websocket: {enabled: true}}",
            WS,
            json!(["DEBUG", WS, 401]),
        ),
        case(
            "WebSocket off",
            "{sse: {enabled: true}}",
            WS,
            json!(["DEBUG", "/", 404]),
        ),
        case("both off", "{}", SSE, json!(["DEBUG", "/", 404])),
    ];
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for case in cases {
        let bootstrap = semaffore_testhelpers::bootstrap(&format!(
            "version: 2\nconnections:\n  f: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: f, prefix: a/}}]\nserver:\n  listeners: [{{name: api, address: \":1031\"}}]\n  streams: {}\n",
            case.streams
        ))
        .unwrap();
        let mut settings = Settings::default();
        let _clients = prepare(&bootstrap, &mut settings);
        let state = AppState {
            settings: Arc::new(settings),
            ..state()
        };
        let sink = LogBuffer::default();
        let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
        let request = asked("GET", case.path).body(Body::empty()).unwrap();
        router(state).oneshot(request).await.unwrap();
        let lines: Vec<Value> = parsed(&sink)
            .iter()
            .filter(|line| line.get("route").is_some())
            .map(|line| json!([line["level"], line["route"], line["status"]]))
            .collect();
        got.push((case.name, lines));
        want.push((case.name, vec![case.want]));
    }
    assert_eq!(got, want);
}

/// A reader of standard error that stops reading fills the pipe. Requests that write a line are still answered, and so
/// are the probes and `/info`.
#[tokio::test]
async fn a_stalled_reader_of_stderr_stops_no_request() {
    let ops = free_port();
    let relay = Relay::start_to("{level: info}", &[], Some(ops)).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap();
    let url = format!("{}/ofrep/v1/evaluate/flags/f", relay.base);
    // each is a warning of more than 200 bytes: far more than a pipe holds
    for at in 0..1000 {
        let status = client
            .post(&url)
            .header("X-API-Key", decode(KEY_B64))
            .body("no json")
            .send()
            .await
            .unwrap_or_else(|e| panic!("request {at}: {e}"))
            .status();
        assert_eq!(status, 400, "request {at}");
    }
    let info = client
        .get(format!("http://127.0.0.1:{ops}/info"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let info: Value = serde_json::from_slice(&info).unwrap();
    assert_eq!(info["config"]["droppedLogLines"], 0, "the queue holds them");
}

/// Counts the spans that are made for the IDs of log lines.
#[derive(Clone, Default)]
struct IdSpans(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for IdSpans {
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        _: &tracing::span::Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attributes.metadata().name() == "trace_ids" {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn a_refused_key_of_a_traced_request_builds_no_span_and_no_line() {
    let cases = [
        ("refused key", "no such key".to_owned(), 401, 0),
        ("accepted key", decode(KEY_B64), 400, 1),
    ];
    for (name, key, status, spans) in cases {
        let sink = LogBuffer::default();
        let made = IdSpans::default();
        let subscriber = lines_of(&sink, tracing::Level::INFO).with(made.clone());
        let flags = semaffore_testhelpers::flags(
            "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        )
        .unwrap()
        .0;
        let queries = semaffore_eval::Queries::for_flags(flags.values());
        let registry = Registry::new();
        registry.store(Snapshot::new(vec![semaffore_testhelpers::flag_set(
            "keyed".to_owned(),
            vec![semaffore_config::ApiKey::from(decode(KEY_B64))],
            (flags, queries),
            String::new(),
            Arc::default(),
        )]));
        let app = traced_service(router(AppState {
            registry: Arc::new(registry),
            ..state()
        }));
        let request = Request::post("/ofrep/v1/evaluate/flags/f")
            .header("X-API-Key", key)
            .body(Body::from("no json"))
            .unwrap();
        let answer = app
            .oneshot(request)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        assert_eq!(answer.status().as_u16(), status, "{name}");
        assert_eq!(made.0.load(Ordering::SeqCst), spans, "{name}");
        assert_eq!(parsed(&sink).len(), spans, "{name}");
    }
}

/// A writer that takes no byte until the test lets it: its thread stays in the first write.
struct Stalled(std::sync::mpsc::Receiver<()>);

impl std::io::Write for Stalled {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        // waits until the sender is dropped, then takes everything
        let _ = self.0.recv();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// With a full queue a line is dropped and counted; the request that writes it is answered.
#[tokio::test]
async fn a_writer_that_takes_nothing_stops_no_request_and_counts_the_dropped_lines() {
    let (release, held) = std::sync::mpsc::channel();
    let output = logs::Output::new(Stalled(held), 4);
    // declared after `output`, so dropped before it on every path: the drop of `output` waits for the writer
    let release = release;
    // every level: each request writes a line
    let subscriber =
        tracing_subscriber::registry().with(logs::layer(LogFormat::Json, output.writer()));
    let app = router(state());
    async {
        for _ in 0..20 {
            let request = Request::get("/nothing").body(Body::empty()).unwrap();
            let answer = app.clone().oneshot(request).await.unwrap();
            assert_eq!(answer.status(), 404);
        }
    }
    .with_subscriber(subscriber)
    .await;
    // 20 lines at least, one in the hands of the writer and four in the queue
    assert!(output.dropped() >= 15, "{}", output.dropped());
    drop(release);
}
