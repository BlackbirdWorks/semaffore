//! Which routes the main port serves: OFREP, the health and the probes always; the routes of the GO Feature Flag
//! providers that evaluate in process only with `server.inProcessEvaluation`; each change stream by its own switch.
//! A route that is off answers as a path that no relay has.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use from_bootstrap::from_bootstrap;
use semaffore_core::{Registry, Status};
use semaffore_http::{AppState, MainService, ops_router, router};
use semaffore_testhelpers::{FixedClock, capture_logs, install_logs};
use tower::ServiceExt as _;

/// A key of no flag set, in base64.
const KEY: &str = "cm91dGUtbW9kZXMta2V5";
const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.json}]}\nconnections:\n  fs: {type: file, path: flags}\n";
const NOT_APPLIED: &str = "server.collector is not applied";

const IN_PROCESS: [(Method, &str); 3] = [
    (Method::POST, "/v1/data/collector"),
    (Method::GET, "/v1/flag/change"),
    (Method::POST, "/v1/flag/configuration"),
];
const SSE: (Method, &str) = (Method::GET, "/stream/v1/sse/flag/change");
const WEBSOCKET: (Method, &str) = (Method::GET, "/stream/v1/ws/flag/change");
const ALWAYS: [(Method, &str); 6] = [
    (Method::POST, "/ofrep/v1/evaluate/flags"),
    (Method::POST, "/ofrep/v1/evaluate/flags/f"),
    (Method::GET, "/health"),
    (Method::GET, "/livez"),
    (Method::GET, "/readyz"),
    (Method::GET, "/startupz"),
];

struct Relay {
    main: MainService<Router>,
    ops: Router,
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

#[tokio::test]
async fn each_switch_turns_on_exactly_its_routes() {
    for (server, in_process, sse, websocket) in [
        // by default OFREP, the health and the probes alone
        ("", false, false, false),
        ("server: {inProcessEvaluation: true}\n", true, false, false),
        (
            "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}}}\n",
            false,
            false,
            false,
        ),
        (
            "server: {streams: {sse: {enabled: true}}}\n",
            false,
            true,
            false,
        ),
        (
            "server: {streams: {websocket: {enabled: true}}}\n",
            false,
            false,
            true,
        ),
        (
            "server: {inProcessEvaluation: true, streams: {sse: {enabled: true}, websocket: {enabled: true}}}\n",
            true,
            true,
            true,
        ),
    ] {
        let relay = relay(server).await;
        let routes = IN_PROCESS
            .into_iter()
            .map(|route| (route, in_process))
            .chain([(SSE, sse), (WEBSOCKET, websocket)])
            .chain(ALWAYS.into_iter().map(|route| (route, true)));
        for (route, on) in routes {
            for key in [false, true] {
                let got = relay.ask(route.clone(), key).await;
                let case = format!("{server:?} {route:?} key={key}");
                if on {
                    assert_ne!(got.status, StatusCode::NOT_FOUND, "{case}");
                } else {
                    let unknown = relay.ask((route.0.clone(), "/nowhere"), key).await;
                    assert_eq!(unknown.status, StatusCode::NOT_FOUND, "{case}");
                    assert_eq!(unknown.body_polls, 0, "{case}");
                    assert_eq!(got, unknown, "{case}");
                }
            }
        }
        assert_eq!(
            relay.modes().await,
            serde_json::json!({
                "inProcessEvaluation": in_process,
                "streams": {"sse": {"enabled": sse}, "websocket": {"enabled": websocket}},
            }),
            "{server:?}"
        );
    }
}

#[tokio::test]
async fn collector_settings_that_are_not_applied_are_told_once() {
    for (server, lines) in [
        ("server: {collector: {maxEvents: 5}}\n", 1),
        (
            "server: {collector: {maxBodySize: 1MiB}, inProcessEvaluation: false}\n",
            1,
        ),
        (
            "server: {collector: {maxEvents: 5}, inProcessEvaluation: true}\n",
            0,
        ),
        ("server: {collector: {}}\n", 0),
        ("", 0),
    ] {
        let log = capture_logs();
        relay(server).await;
        let text = log.text();
        assert_eq!(
            text.matches(NOT_APPLIED).count(),
            lines,
            "{server:?}: {text}"
        );
        assert!(
            !text.contains("not supported by this relay"),
            "{server:?}: {text}"
        );
    }
}

#[tokio::test]
async fn stream_settings_with_no_stream_on_are_told_once() {
    const LINE: &str = "server.streams is not applied";
    for (server, lines) in [
        ("server: {streams: {maxConnections: 5}}\n", 1),
        (
            "server: {streams: {sse: {enabled: false}, allowedOrigins: []}}\n",
            1,
        ),
        (
            "server: {streams: {reconnectMin: 2s, websocket: {enabled: true}}}\n",
            0,
        ),
        (
            "server: {streams: {sse: {enabled: true}, maxConnectionsPerKey: 5}}\n",
            0,
        ),
        (
            "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}}}\n",
            0,
        ),
        ("", 0),
    ] {
        let log = capture_logs();
        relay(server).await;
        let text = log.text();
        assert_eq!(text.matches(LINE).count(), lines, "{server:?}: {text}");
        assert!(
            !text.contains("not supported by this relay"),
            "{server:?}: {text}"
        );
    }
}
