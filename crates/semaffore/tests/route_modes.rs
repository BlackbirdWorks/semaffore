//! Which routes the main port serves: OFREP, the health and the probes always; the routes of the GO Feature Flag
//! providers that evaluate in process only with `server.inProcessEvaluation`; each change stream by its own switch.
//! A route that is off answers as a path that no relay has.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/schema.rs"]
pub mod schema;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use from_bootstrap::from_bootstrap;
use rstest::rstest;
use schema::assert_matches;
use semaffore_core::{Registry, Status};
use semaffore_http::{AppState, MainService, ops_router, router};
use semaffore_testhelpers::{FixedClock, capture_logs, install_logs};
use tower::ServiceExt as _;

/// A key of no flag set, in base64.
const KEY: &str = "cm91dGUtbW9kZXMta2V5";
const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n";
const NOT_APPLIED: &str = "server.collector is not applied";

type Route = (Method, &'static str);

const COLLECTOR: Route = (Method::POST, "/v1/data/collector");
const CHANGE: Route = (Method::GET, "/v1/flag/change");
const CONFIGURATION: Route = (Method::POST, "/v1/flag/configuration");
const SSE: Route = (Method::GET, "/stream/v1/sse/flag/change");
const WEBSOCKET: Route = (Method::GET, "/stream/v1/ws/flag/change");
const BULK: Route = (Method::POST, "/ofrep/v1/evaluate/flags");
const ONE_FLAG: Route = (Method::POST, "/ofrep/v1/evaluate/flags/f");
const HEALTH: Route = (Method::GET, "/health");
const LIVEZ: Route = (Method::GET, "/livez");
const READYZ: Route = (Method::GET, "/readyz");
const STARTUPZ: Route = (Method::GET, "/startupz");

struct Relay {
    main: MainService<Router>,
    ops: Router,
}

/// What the binary logs of the ignored keys of the file, beside its wiring.
fn warn_ignored(server: &str) {
    let bootstrap = semaffore_testhelpers::bootstrap(&format!("{HEAD}{server}")).unwrap();
    semaffore::unapplied::warn(&bootstrap.ignored, Path::new("bootstrap.yaml"));
}

async fn relay(server: &str) -> Relay {
    install_logs();
    let bootstrap = semaffore_testhelpers::bootstrap(&format!("{HEAD}{server}")).unwrap();
    let mut parts = from_bootstrap(&bootstrap, &|_| None).await.unwrap();
    semaffore::streaming::prepare(&bootstrap, &mut parts.settings);
    let state = AppState {
        registry: Arc::new(Registry::new()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(parts.settings),
    };
    Relay {
        main: router(state.clone()),
        ops: ops_router(state),
    }
}

/// An answer, and how often the body of the request was asked for.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: StatusCode,
    headers: Vec<(String, Vec<u8>)>,
    body: Bytes,
    body_polls: usize,
}

impl Relay {
    async fn ask(&self, (method, path): (Method, &str), key: bool) -> Answer {
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&polls);
        let body = futures_util::stream::poll_fn(move |_| {
            let first = counted.fetch_add(1, Ordering::SeqCst) == 0;
            std::task::Poll::Ready(first.then(|| Ok::<_, std::io::Error>(Bytes::from("{}"))))
        });
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        if key {
            request = request.header("x-api-key", STANDARD.decode(KEY).unwrap());
        }
        let response = self
            .main
            .clone()
            .oneshot(request.body(Body::from_stream(body)).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| (name.to_string(), value.as_bytes().to_vec()))
            .collect();
        // a stream that is admitted does not end; none is here, as no key leads to a flag set
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        Answer {
            status,
            headers,
            body,
            body_polls: polls.load(Ordering::SeqCst),
        }
    }

    async fn modes(&self) -> serde_json::Value {
        let request = Request::get("/info").body(Body::empty()).unwrap();
        let response = self.ops.clone().oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let info: serde_json::Value = serde_json::from_slice(&body).unwrap();
        info["modes"].clone()
    }
}

/// The modes that are on.
struct Modes {
    in_process: bool,
    sse: bool,
    websocket: bool,
}

const IN_PROCESS_ON: &str = "server: {inProcessEvaluation: true}\n";
const STREAMS_OFF: &str =
    "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}}}\n";
const SSE_ON: &str = "server: {streams: {sse: {enabled: true}}}\n";
const WEBSOCKET_ON: &str = "server: {streams: {websocket: {enabled: true}}}\n";
const EVERYTHING: &str = "server: {inProcessEvaluation: true, streams: {sse: {enabled: true}, websocket: {enabled: true}}}\n";

const fn modes(in_process: bool, sse: bool, websocket: bool) -> Modes {
    Modes {
        in_process,
        sse,
        websocket,
    }
}

#[rstest]
#[case::by_default_ofrep_the_health_and_the_probes_alone("", modes(false, false, false))]
#[case::in_process_evaluation(IN_PROCESS_ON, modes(true, false, false))]
#[case::both_streams_written_off(STREAMS_OFF, modes(false, false, false))]
#[case::the_sse_stream(SSE_ON, modes(false, true, false))]
#[case::the_websocket_stream(WEBSOCKET_ON, modes(false, false, true))]
#[case::everything(EVERYTHING, modes(true, true, true))]
#[tokio::test]
async fn each_switch_turns_on_exactly_its_routes(
    #[case] input: &str,
    #[case] want: Modes,
    #[values(
        COLLECTOR,
        CHANGE,
        CONFIGURATION,
        SSE,
        WEBSOCKET,
        BULK,
        ONE_FLAG,
        HEALTH,
        LIVEZ,
        READYZ,
        STARTUPZ
    )]
    route: Route,
    #[values(false, true)] key: bool,
) {
    let Modes {
        in_process,
        sse,
        websocket,
    } = want;
    let on = match route {
        COLLECTOR | CHANGE | CONFIGURATION => in_process,
        SSE => sse,
        WEBSOCKET => websocket,
        _ => true,
    };
    let relay = relay(input).await;

    let got = relay.ask(route.clone(), key).await;

    if on {
        assert_ne!(got.status, StatusCode::NOT_FOUND);
    } else {
        let unknown = relay.ask((route.0, "/nowhere"), key).await;
        assert_eq!(unknown.status, StatusCode::NOT_FOUND);
        assert_eq!(unknown.body_polls, 0);
        assert_eq!(got, unknown);
    }
    assert_eq!(
        relay.modes().await,
        serde_json::json!({
            "inProcessEvaluation": in_process,
            "streams": {"sse": {"enabled": sse}, "websocket": {"enabled": websocket}},
        })
    );
}

const STREAMS_LINE: &str = "server.streams is not applied";

/// Collector settings with in-process evaluation off, and stream settings with no stream on.
#[rstest]
#[case::a_collector_setting_with_in_process_evaluation_absent(
    "server: {collector: {maxEvents: 5}}\n",
    NOT_APPLIED,
    1
)]
#[case::a_collector_setting_with_in_process_evaluation_off(
    "server: {collector: {maxBodySize: 1MiB}, inProcessEvaluation: false}\n",
    NOT_APPLIED,
    1
)]
#[case::a_collector_setting_that_is_applied(
    "server: {collector: {maxEvents: 5}, inProcessEvaluation: true}\n",
    NOT_APPLIED,
    0
)]
#[case::an_empty_collector_block("server: {collector: {}}\n", NOT_APPLIED, 0)]
#[case::no_collector_block("", NOT_APPLIED, 0)]
#[case::a_stream_cap_alone("server: {streams: {maxConnections: 5}}\n", STREAMS_LINE, 1)]
#[case::origins_with_the_stream_off(
    "server: {streams: {sse: {enabled: false}, allowedOrigins: []}}\n",
    STREAMS_LINE,
    1
)]
#[case::websocket_on(
    "server: {streams: {reconnectMin: 2s, websocket: {enabled: true}}}\n",
    STREAMS_LINE,
    0
)]
#[case::sse_on(
    "server: {streams: {sse: {enabled: true}, maxConnectionsPerKey: 5}}\n",
    STREAMS_LINE,
    0
)]
#[case::the_stream_switches_alone(STREAMS_OFF, STREAMS_LINE, 0)]
#[case::no_streams_block("", STREAMS_LINE, 0)]
#[tokio::test]
async fn a_setting_that_is_not_applied_is_told_once(
    #[case] input: &str,
    #[case] line: &str,
    #[case] want: usize,
) {
    let log = capture_logs();
    relay(input).await;
    warn_ignored(input);
    let text = log.text();
    assert_eq!(text.matches(line).count(), want, "{text}");
    assert!(!text.contains("not supported by this relay"), "{text}");
}

const OPS: &str = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n    - {name: ops, address: \":1032\", role: ops}\n  ops: {swagger: ";

// the wiring gives the document what the file says of the main listener (semaphore `locateOperations`)
#[rstest]
#[case::no_public_url(
    "{enabled: true}}\n",
    "null",
    "Served by the main listener (port 1031), not by the ops listener."
)]
#[case::public_url(
    "{enabled: true, publicUrl: \"https://flags.example.com\"}}\n",
    r#"[{"url":"https://flags.example.com"}]"#,
    ""
)]
#[case::empty_public_url(
    "{enabled: true, publicUrl: \"\"}}\n",
    "null",
    "Served by the main listener (port 1031), not by the ops listener."
)]
#[tokio::test]
async fn the_document_of_a_wired_relay_names_the_main_listener(
    #[case] swagger: &str,
    #[case] servers: &str,
    #[case] description: &str,
) {
    let relay = relay(&format!("{OPS}{swagger}")).await;
    let request = Request::get("/swagger/openapi.json")
        .body(Body::empty())
        .unwrap();

    let response = relay.ops.oneshot(request).await.unwrap();

    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let operation = &document["paths"]["/ofrep/v1/evaluate/flags"]["post"];
    assert_eq!(operation["servers"].to_string(), servers);
    assert_eq!(
        operation["description"].as_str().unwrap_or_default(),
        description
    );
}

// nothing is loaded yet: the document describes that `/info` too
#[rstest]
#[tokio::test]
async fn info_of_an_empty_relay_matches_the_document() {
    let relay = relay("").await;
    let request = Request::get("/info").body(Body::empty()).unwrap();

    let response = relay.ops.oneshot(request).await.unwrap();

    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_matches("Info", &serde_json::from_slice(&bytes).unwrap());
}

/// Semaphore `unusedStreamSettings`: with a stream on, a setting that nothing uses is named.
#[rstest]
#[case::origins_without_the_websocket(
    "server: {streams: {sse: {enabled: true}, allowedOrigins: [\"https://a.example.com\"]}}\n",
    &["server.streams.allowedOrigins"]
)]
#[case::a_delay_that_is_not_advertised(
    "server: {streams: {sse: {enabled: true, inactivityDelaySec: 30}}}\n",
    &["server.streams.sse.inactivityDelaySec"]
)]
#[case::only_the_delay_beside_origins_that_the_websocket_uses(
    "server: {streams: {websocket: {enabled: true}, sse: {inactivityDelaySec: 30}, allowedOrigins: [\"https://a.example.com\"]}}\n",
    &["server.streams.sse.inactivityDelaySec"]
)]
#[case::all_used(
    "server: {streams: {websocket: {enabled: true}, sse: {enabled: true, publicUrl: \"https://flags.example.com\", inactivityDelaySec: 30}, allowedOrigins: [\"https://a.example.com\"]}}\n",
    &[]
)]
#[tokio::test]
async fn a_stream_setting_that_nothing_uses_is_named(#[case] input: &str, #[case] want: &[&str]) {
    const LINE: &str =
        "server.streams settings have no effect: their stream is off or not advertised";
    install_logs();
    let log = capture_logs();
    warn_ignored(input);
    let text = log.text();
    assert_eq!(
        text.matches(LINE).count(),
        usize::from(!want.is_empty()),
        "{text}"
    );
    if !want.is_empty() {
        let whole = format!("{LINE} not_applied={}\n", want.join(","));
        assert!(text.contains(&whole), "{whole}: {text}");
    }
    assert!(!text.contains("not supported by this relay"), "{text}");
}
