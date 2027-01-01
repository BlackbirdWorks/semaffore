//! The access log and the log line format, read from the standard error of the relay.

use semaffore_testhelpers::LogBuffer;
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::word_of;
use std::collections::HashSet;
use std::convert::Infallible;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::{fixture, rstest};
use semaffore::logs;
use semaffore::streaming::prepare;
use semaffore_config::LogFormat;
use semaffore_core::{Elapsed, Registry, Status};
use semaffore_http::Traced;
use semaffore_http::{
    AccessClock, ApiDocs, AppState, MainService, Settings, ops_router, ops_service, router,
};
use semaffore_http::{Line, Port};
use semaffore_testhelpers::{FixedClock, free_port, wait_until};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tower::{ServiceExt as _, service_fn};
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt as _;

/// The key of the flag set.
const KEY_WORDS: &str = "access log";
/// What a caller sends where it may send anything: no log line may hold it.
const MARKER_WORDS: &str = "marker 7f3a9";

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
            format!(
                "apiKeys: [{}]\nflags:\n  - key: f.yaml\n",
                word_of(KEY_WORDS)
            ),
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
            include_str!("../fixtures/access_log_01.txt")
                .replace("@root@", &root)
                .replace("@logging@", logging)
                .replace("@port@", &port.to_string())
                .replace("@ops_listener@", &ops_listener),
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
            .header("X-Marker", word_of(MARKER_WORDS))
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
    let (key, marker) = (word_of(KEY_WORDS), word_of(MARKER_WORDS));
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

#[rstest]
#[case::debug_writes_every_request(
    "{level: debug}",
    vec![
        line_of_one("DEBUG", "Success", 200, None),
        line_of_one("WARN", "Client error", 400, Some("Bad Request")),
        line_of_one("WARN", "Client error", 404, Some("Not Found")),
        line_of_one("DEBUG", "Client error", 401, None),
        json!(["DEBUG", "Client error", "GET", "/", 404, "Not Found"]),
    ],
    true
)]
#[case::info_leaves_out_success_a_refused_key_and_an_unmatched_path(
    "{level: info, format: json}",
    vec![
        line_of_one("WARN", "Client error", 400, Some("Bad Request")),
        line_of_one("WARN", "Client error", 404, Some("Not Found")),
    ],
    false
)]
#[tokio::test]
async fn access_log_lines(
    #[case] logging: &str,
    #[case] want: Vec<Value>,
    #[case] probes_logged: bool,
) {
    let mut relay = Relay::start(logging).await;
    assert_eq!(traffic(&relay).await, [200, 400, 404, 401]);
    let lost = format!("{}/{}", relay.base, word_of(MARKER_WORDS));
    assert_eq!(reqwest::get(lost).await.unwrap().status(), 404);
    let log = relay.stopped_log();
    assert_eq!(access_lines(&log), want, "{log}");
    assert!(
        log.contains("\"message\":\"The ops listener is not configured: ")
            && log.contains("\"notServed\":\"/info\""),
        "{log}"
    );
    for secret in [word_of(MARKER_WORDS), word_of(KEY_WORDS)] {
        assert!(!log.contains(&secret), "{log}");
    }
    assert_eq!(
        log.contains("\"route\":\"/readyz\""),
        probes_logged,
        "a probe is logged at debug only: {log}"
    );
}

fn line_of_one(level: &str, message: &str, status: u16, error: Option<&str>) -> Value {
    let route = "/ofrep/v1/evaluate/flags/{flagKey}";
    json!([level, message, "POST", route, status, error])
}

/// The text format is the formatter of the library: the time, the level, the target, the message, then the fields.
#[rstest]
#[case::text_format_is_the_library_one(
    "{level: info, format: text}",
    &[],
    "status=404",
    &[
        "  WARN semaffore_http::access: Client error ",
        " method=\"POST\" ",
        " route=\"/ofrep/v1/evaluate/flags/{flagKey}\" ",
        " status=404 ",
        " latency=",
        " size=",
        " error=\"Not Found\"",
    ]
)]
#[case::the_environment_wins_over_the_file_for_level_and_format(
    "{level: error, format: json}",
    &[("SEMAPHORE_LOG_LEVEL", "debug"), ("SEMAPHORE_LOG_FORMAT", "text")],
    " DEBUG semaffore_http::access: Success ",
    &[]
)]
#[tokio::test]
async fn a_text_log_line(
    #[case] logging: &str,
    #[case] env: &[(&str, &str)],
    #[case] chosen: &str,
    #[case] parts: &[&str],
) {
    let mut relay = Relay::start_with(logging, env).await;
    traffic(&relay).await;
    let log = relay.stopped_log();
    let line = log
        .lines()
        .find(|line| line.contains(chosen))
        .unwrap_or_else(|| panic!("{log}"));
    let missing: Vec<&str> = parts
        .iter()
        .copied()
        .filter(|part| !line.contains(part))
        .collect();
    assert_eq!(missing, Vec::<&str>::new(), "{line}");
    assert!(line.split_once('Z').is_some(), "{line}");
}

#[derive(Clone, Copy)]
enum PanicsIn {
    Future,
    Call,
}

async fn broken() -> &'static str {
    std::panic::resume_unwind(Box::new("no text of this is logged"))
}

/// A service that panics when it is called, before it gives a future.
fn panics_when_called(_request: Request) -> std::future::Ready<Result<Response, Infallible>> {
    std::panic::resume_unwind(Box::new("no text of this is logged"))
}

#[rstest]
#[case::in_the_future(PanicsIn::Future)]
#[case::while_the_inner_service_is_called(PanicsIn::Call)]
#[tokio::test]
async fn a_server_error_in_a_traced_request(#[case] at: PanicsIn) {
    let sink = LogBuffer::default();
    let subscriber = lines_of(&sink, tracing::Level::INFO);
    let _default = tracing::subscriber::set_default(subscriber);
    let tracer = tracer(false);
    let tracer = Arc::new(tracer);
    let request = Request::get("/broken").body(Body::empty()).unwrap();
    let response = match at {
        PanicsIn::Future => {
            let routes = Router::new().route("/broken", get(broken));
            let service = MainService::keyed(routes, &state());
            Traced::new(service, tracer).oneshot(request).await
        }
        PanicsIn::Call => {
            let service = MainService::keyed(service_fn(panics_when_called), &state());
            Traced::new(service, tracer).oneshot(request).await
        }
    };
    assert_eq!(response.unwrap().status(), 500);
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
        registry: Arc::new(Registry::default()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    }
}

fn traced(routes: Router) -> Traced<MainService<Router>> {
    traced_service(MainService::keyed(routes, &state()))
}

/// `trusted_caller` takes the trace ID of a request from its `traceparent`.
fn tracer(trusted_caller: bool) -> semaffore_otel::OtelTracer {
    semaffore_otel::OtelTracer::with_simple_exporter(
        &semaffore_otel::Settings {
            endpoint: None,
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            trusted_caller,
            version: "test".to_owned(),
            ca_pem: None,
            variables: semaffore_otel::Variables::default(),
        },
        InMemorySpanExporter::default(),
    )
}

fn traced_service(service: MainService<Router>) -> Traced<MainService<Router>> {
    Traced::new(service, Arc::new(tracer(true)))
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
#[rstest]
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
    let trace_of = |request: usize| format!("{:032x}", request.saturating_add(1));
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

/// Logs when it is dropped.
struct Told;

impl Drop for Told {
    fn drop(&mut self) {
        tracing::warn!("the handler is dropped");
    }
}

/// Never answers.
async fn never() -> &'static str {
    let _told = Told;
    std::future::pending().await
}

/// The line of a request whose client went away is written when the request is dropped, inside its span (Go logs it
/// with the context of the request).
#[rstest]
#[tokio::test]
async fn the_line_of_an_abandoned_request_has_its_ids() {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
    let routes = Router::new().route("/never", get(never));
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
        .map(|line| {
            json!([
                line["message"],
                line["status"],
                line["span"]["trace_id"].as_str().map(str::len),
                line["span"]["span_id"].as_str().map(str::len)
            ])
        })
        .collect();
    // what the handler logs as it is dropped, then the line of the request
    assert_eq!(
        got,
        [
            json!(["the handler is dropped", null, 32, 16]),
            json!(["Client error", 499, 32, 16]),
        ]
    );
}

/// The listener, and its settings, that a request of the route table goes to.
enum Listener {
    Main,
    Ops,
    /// The ops listener with the `OpenAPI` document on or off.
    Documents(bool),
    /// The main listener with these `server.streams`.
    Streams(&'static str),
}

impl Listener {
    async fn answer(&self, request: Request) -> Response {
        match *self {
            Self::Main => router(state()).oneshot(request).await.unwrap(),
            Self::Streams(streams) => router(with_streams(streams))
                .oneshot(request)
                .await
                .unwrap(),
            Self::Ops => ops_router(state()).oneshot(request).await.unwrap(),
            Self::Documents(enabled) => ops_router(with_documents(enabled))
                .oneshot(request)
                .await
                .unwrap(),
        }
    }
}

fn with_documents(enabled: bool) -> AppState {
    AppState {
        settings: Arc::new(Settings {
            api_docs: enabled.then(ApiDocs::default),
            ..Settings::default()
        }),
        ..state()
    }
}

fn with_streams(streams: &str) -> AppState {
    let bootstrap = semaffore_testhelpers::bootstrap(
        &include_str!("../fixtures/access_log_02.txt").replace("@streams@", streams),
    )
    .unwrap();
    let mut settings = Settings::default();
    let _clients = prepare(&bootstrap, &mut settings);
    AppState {
        settings: Arc::new(settings),
        ..state()
    }
}

const SSE: &str = "/stream/v1/sse/flag/change";
const WS: &str = "/stream/v1/ws/flag/change";
const DEBUG: tracing::Level = tracing::Level::DEBUG;
const INFO: tracing::Level = tracing::Level::INFO;
const PREFLIGHT: &[(&str, &str)] = &[
    ("Origin", "https://page.example"),
    ("Access-Control-Request-Method", "TRACE"),
];
/// A level, the method and path of a request, and its headers.
type Ask = (tracing::Level, &'static str, &'static str);
/// The level and route of the one line, or none; the status is that of the answer.
type Written = Option<(&'static str, &'static str)>;

/// The route and the level of a line are those of the listener that answered, on the path that it served. A file of the
/// document page that is not there, and a stream that is off, are at debug as any path with no route: a caller without a
/// key picks the path and cannot fill the log with warnings.
#[rstest]
#[case::in_process_off_has_no_route(Listener::Main, (DEBUG, "POST", "/v1/flag/configuration"), 404, Some(("DEBUG", "/")))]
#[case::main_port_path_on_the_ops_port(Listener::Ops, (DEBUG, "POST", "/ofrep/v1/evaluate/flags"), 404, Some(("DEBUG", "/")))]
#[case::probe_by_its_cleaned_path(Listener::Ops, (DEBUG, "GET", "/x/../info"), 200, Some(("DEBUG", "/info")))]
#[case::unready_probe_quiet_by_its_cleaned_path(Listener::Ops, (INFO, "GET", "//readyz"), 503, None)]
#[case::info_path_at_info(Listener::Ops, (INFO, "GET", "/info"), 200, None)]
#[case::info_path_at_debug(Listener::Ops, (DEBUG, "GET", "/info"), 200, Some(("DEBUG", "/info")))]
#[case::refused_preflight_at_info(Listener::Main, (INFO, "OPTIONS", "/ofrep/v1/evaluate/flags"), 403, None)]
#[case::refused_preflight_at_debug(Listener::Main, (DEBUG, "OPTIONS", "/ofrep/v1/evaluate/flags"), 403, Some(("DEBUG", "/")))]
#[case::document(Listener::Documents(true), (DEBUG, "GET", "/swagger/openapi.json"), 200, Some(("DEBUG", "/swagger/openapi.json")))]
#[case::document_without_slash(Listener::Documents(true), (DEBUG, "GET", "/swagger"), 307, Some(("DEBUG", "/swagger")))]
#[case::document_with_slash(Listener::Documents(true), (DEBUG, "GET", "/swagger/"), 302, Some(("DEBUG", "/swagger/")))]
#[case::document_page(Listener::Documents(true), (DEBUG, "GET", "/swagger/index.html"), 200, Some(("DEBUG", "/swagger/{name}")))]
#[case::document_asset(Listener::Documents(true), (DEBUG, "HEAD", "/swagger/swagger-ui.css"), 200, Some(("DEBUG", "/swagger/{name}")))]
#[case::document_no_such_asset(Listener::Documents(true), (DEBUG, "GET", "/swagger/nothing.js"), 404, Some(("DEBUG", "/swagger/{name}")))]
#[case::document_no_route(Listener::Documents(true), (DEBUG, "GET", "/swagger/a/b"), 404, Some(("DEBUG", "/")))]
#[case::document_other_method(Listener::Documents(true), (DEBUG, "POST", "/swagger/openapi.json"), 404, Some(("DEBUG", "/")))]
#[case::documents_off(Listener::Documents(false), (DEBUG, "GET", "/swagger/openapi.json"), 404, Some(("DEBUG", "/")))]
#[case::sse_on(Listener::Streams("{sse: {enabled: true}}"), (DEBUG, "GET", SSE), 401, Some(("DEBUG", SSE)))]
#[case::sse_off(Listener::Streams("{websocket: {enabled: true}}"), (DEBUG, "GET", SSE), 404, Some(("DEBUG", "/")))]
#[case::websocket_on(Listener::Streams("{websocket: {enabled: true}}"), (DEBUG, "GET", WS), 401, Some(("DEBUG", WS)))]
#[case::websocket_off(Listener::Streams("{sse: {enabled: true}}"), (DEBUG, "GET", WS), 404, Some(("DEBUG", "/")))]
#[case::both_streams_off(Listener::Streams("{}"), (DEBUG, "GET", SSE), 404, Some(("DEBUG", "/")))]
#[tokio::test]
async fn the_line_of_a_request(
    #[case] listener: Listener,
    #[case] (level, method, path): Ask,
    #[case] status: u16,
    #[case] written: Written,
) {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, level));
    let headers = if method == "OPTIONS" { PREFLIGHT } else { &[] };
    let asked = headers
        .iter()
        .fold(
            Request::builder().method(method).uri(path),
            |asked, (name, value)| asked.header(*name, *value),
        )
        .body(Body::empty())
        .unwrap();

    let answer = listener.answer(asked).await;

    assert_eq!(answer.status().as_u16(), status);
    let got: Vec<Value> = parsed(&sink)
        .iter()
        .filter(|line| line.get("route").is_some())
        .map(|line| json!([line["level"], line["route"], line["status"]]))
        .collect();
    let want: Vec<Value> = written
        .map(|(level, route)| json!([level, route, status]))
        .into_iter()
        .collect();
    assert_eq!(got, want);
}

/// Only a preflight that is refused is quiet: any other 403 is still a warning.
#[rstest]
#[case::cross_site_request(Listener::Documents(true), "/swagger/openapi.json", &[("Sec-Fetch-Site", "cross-site")])]
#[case::websocket_from_a_foreign_origin(
    Listener::Streams("{websocket: {enabled: true}, allowedOrigins: [https://app.example]}"),
    "/stream/v1/ws/flag/change",
    &[
        ("Host", "relay.example"),
        ("Origin", "https://page.example"),
        ("Connection", "Upgrade"),
        ("Upgrade", "websocket"),
        ("Sec-WebSocket-Version", "13"),
    ]
)]
#[tokio::test]
async fn another_refusal_with_403_still_warns(
    #[case] listener: Listener,
    #[case] path: &str,
    #[case] headers: &[(&str, &str)],
) {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, INFO));
    let asked = headers
        .iter()
        .fold(Request::get(path), |asked, (name, value)| {
            asked.header(*name, *value)
        })
        .header("Authorization", format!("Bearer {}", word_of(KEY_WORDS)))
        .body(Body::empty())
        .unwrap();

    // the origin of a stream is looked at once the key is accepted
    let answer = match listener {
        Listener::Streams(streams) => router(AppState {
            registry: registry(),
            ..with_streams(streams)
        })
        .oneshot(asked)
        .await
        .unwrap(),
        Listener::Main | Listener::Ops | Listener::Documents(_) => listener.answer(asked).await,
    };

    assert_eq!(answer.status().as_u16(), 403);
    let got: Vec<Value> = parsed(&sink)
        .iter()
        .filter(|line| line.get("route").is_some())
        .map(|line| json!([line["level"], line["status"]]))
        .collect();
    assert_eq!(got, [json!(["WARN", 403])]);
}

/// A registry with one flag set, of the key of the tests.
#[fixture]
fn registry() -> Arc<Registry> {
    let flags =
        semaffore_testhelpers::flags("f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")
            .unwrap()
            .0;
    let queries = semaffore_eval::Queries::for_flags(flags.values());
    let registry = Registry::default();
    registry.store(snapshot_of(vec![semaffore_testhelpers::flag_set(
        "keyed".to_owned(),
        vec![semaffore_config::ApiKey::from(word_of(KEY_WORDS))],
        (flags, queries),
        String::new(),
        Arc::default(),
    )]));
    Arc::new(registry)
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
#[rstest]
#[case::info(tracing::Level::INFO, 0, Vec::new())]
#[case::debug(tracing::Level::DEBUG, 2, vec![json!(["DEBUG", "Client error", 401, null])])]
#[tokio::test]
async fn a_refused_key_builds_no_line_below_debug(
    registry: Arc<Registry>,
    #[case] level: tracing::Level,
    #[case] reads_wanted: usize,
    #[case] want: Vec<Value>,
) {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, level));
    let reads = Arc::new(Reads::default());
    let app = router(AppState {
        registry,
        settings: Arc::new(Settings {
            access_clock: AccessClock(Arc::<Reads>::clone(&reads)),
            ..Settings::default()
        }),
        ..state()
    });
    let asked = Request::post("/ofrep/v1/evaluate/flags/f")
        .header("X-API-Key", word_of(MARKER_WORDS))
        .body(Body::empty())
        .unwrap();
    let answer = app.oneshot(asked).await.unwrap();
    assert_eq!(answer.status(), 401);
    assert_eq!(reads.0.load(Ordering::Relaxed), reads_wanted);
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
    assert_eq!(got, want);
}

#[rstest]
#[case::log_level("SEMAPHORE_LOG_LEVEL", "trace")]
#[case::log_format("SEMAPHORE_LOG_FORMAT", "logfmt")]
fn an_unknown_log_variable_refuses_the_start_by_name(#[case] variable: &str, #[case] value: &str) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        "version: 2\nconnections:\n  c: {type: file, path: .}\nflagSets:\n  sources: [{connection: c}]\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env_remove("SEMAPHORE_LOG_LEVEL")
        .env_remove("SEMAPHORE_LOG_FORMAT")
        .env("SEMAPHORE_CONFIG", &config)
        .env(variable, value)
        .output()
        .unwrap();
    let told = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(!output.status.success(), "{told}");
    assert!(told.contains(variable), "{told}");
}

/// The ops port writes the line of a panic and of an abandoned request as the main port does.
#[rstest]
#[case::abandoned_request("/never", json!([499, null]))]
#[case::panic("/broken", json!([500, "panic recovered"]))]
#[tokio::test]
async fn the_ops_port_tells_a_panic_and_an_abandoned_request(
    #[case] path: &str,
    #[case] want: Value,
) {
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
    let got: Vec<Value> = parsed(&sink)
        .iter()
        .filter(|line| line.get("status").is_some())
        .map(|line| json!([line["status"], line["error"]]))
        .collect();
    assert_eq!(got, [want]);
}

/// A monitoring path that its listener has no route for is a path with no route: its 404 is `debug`.
#[rstest]
fn a_404_of_a_monitoring_path_is_a_debug_line() {
    let sink = LogBuffer::default();
    let _default = tracing::subscriber::set_default(lines_of(&sink, tracing::Level::DEBUG));
    let request = Request::get("/metrics").body(Body::empty()).unwrap();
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

/// A reader of standard error that stops reading fills the pipe. Requests that write a line are still answered, and so
/// are the probes and `/info`.
#[rstest]
#[tokio::test]
async fn a_stalled_reader_of_stderr_stops_no_request() {
    let ops = free_port();
    let relay = Relay::start_to("{level: info}", &[], Some(ops)).await;
    let client = reqwest::Client::builder()
        .timeout(semaffore_testhelpers::test_timeout())
        .build()
        .unwrap();
    let url = format!("{}/ofrep/v1/evaluate/flags/f", relay.base);
    // each is a warning of more than 200 bytes: far more than a pipe holds
    for at in 0..1000 {
        let status = client
            .post(&url)
            .header("X-API-Key", word_of(KEY_WORDS))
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

#[rstest]
#[case::refused_key("no such key", 401, 0)]
#[case::accepted_key(KEY_WORDS, 400, 1)]
#[tokio::test]
async fn a_refused_key_of_a_traced_request_builds_no_span_and_no_line(
    registry: Arc<Registry>,
    #[case] key: &str,
    #[case] status: u16,
    #[case] spans: usize,
) {
    let key = if key == KEY_WORDS {
        word_of(key)
    } else {
        key.to_owned()
    };
    let sink = LogBuffer::default();
    let made = IdSpans::default();
    let subscriber = lines_of(&sink, tracing::Level::INFO).with(made.clone());
    let app = traced_service(router(AppState {
        registry,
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
    assert_eq!(answer.status().as_u16(), status);
    assert_eq!(made.0.load(Ordering::SeqCst), spans);
    assert_eq!(parsed(&sink).len(), spans);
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
#[rstest]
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
    let status = Status::new();
    status.set_line_drops(output.drops());
    let dropped = status.dropped_log_lines().expect("counted");
    assert!(dropped >= 15, "{dropped}");
    drop(release);
}
