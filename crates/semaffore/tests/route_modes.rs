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

#[tokio::test]
async fn each_switch_turns_on_exactly_its_routes() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Modes,
    }
    let cases = [
        Case {
            name: "by default OFREP, the health and the probes alone",
            input: "",
            want: Modes {
                in_process: false,
                sse: false,
                websocket: false,
            },
        },
        Case {
            name: "in-process evaluation",
            input: "server: {inProcessEvaluation: true}\n",
            want: Modes {
                in_process: true,
                sse: false,
                websocket: false,
            },
        },
        Case {
            name: "both streams written off",
            input: "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}}}\n",
            want: Modes {
                in_process: false,
                sse: false,
                websocket: false,
            },
        },
        Case {
            name: "the SSE stream",
            input: "server: {streams: {sse: {enabled: true}}}\n",
            want: Modes {
                in_process: false,
                sse: true,
                websocket: false,
            },
        },
        Case {
            name: "the WebSocket stream",
            input: "server: {streams: {websocket: {enabled: true}}}\n",
            want: Modes {
                in_process: false,
                sse: false,
                websocket: true,
            },
        },
        Case {
            name: "everything",
            input: "server: {inProcessEvaluation: true, streams: {sse: {enabled: true}, websocket: {enabled: true}}}\n",
            want: Modes {
                in_process: true,
                sse: true,
                websocket: true,
            },
        },
    ];
    for Case { name, input, want } in cases {
        let Modes {
            in_process,
            sse,
            websocket,
        } = want;
        let relay = relay(input).await;
        let routes = IN_PROCESS
            .into_iter()
            .map(|route| (route, in_process))
            .chain([(SSE, sse), (WEBSOCKET, websocket)])
            .chain(ALWAYS.into_iter().map(|route| (route, true)));
        for (route, on) in routes {
            for key in [false, true] {
                let got = relay.ask(route.clone(), key).await;
                let case = format!("{name} {route:?} key={key}");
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
            "{name}"
        );
    }
}

#[tokio::test]
async fn collector_settings_that_are_not_applied_are_told_once() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: usize,
    }
    let cases = [
        Case {
            name: "a setting with in-process evaluation absent",
            input: "server: {collector: {maxEvents: 5}}\n",
            want: 1,
        },
        Case {
            name: "a setting with in-process evaluation off",
            input: "server: {collector: {maxBodySize: 1MiB}, inProcessEvaluation: false}\n",
            want: 1,
        },
        Case {
            name: "a setting that is applied",
            input: "server: {collector: {maxEvents: 5}, inProcessEvaluation: true}\n",
            want: 0,
        },
        Case {
            name: "an empty block",
            input: "server: {collector: {}}\n",
            want: 0,
        },
        Case {
            name: "no block",
            input: "",
            want: 0,
        },
    ];
    for Case { name, input, want } in cases {
        let log = capture_logs();
        relay(input).await;
        warn_ignored(input);
        let text = log.text();
        assert_eq!(text.matches(NOT_APPLIED).count(), want, "{name}: {text}");
        assert!(
            !text.contains("not supported by this relay"),
            "{name}: {text}"
        );
    }
}

#[tokio::test]
async fn stream_settings_with_no_stream_on_are_told_once() {
    const LINE: &str = "server.streams is not applied";
    struct Case {
        name: &'static str,
        input: &'static str,
        want: usize,
    }
    let cases = [
        Case {
            name: "a cap alone",
            input: "server: {streams: {maxConnections: 5}}\n",
            want: 1,
        },
        Case {
            name: "origins with the stream off",
            input: "server: {streams: {sse: {enabled: false}, allowedOrigins: []}}\n",
            want: 1,
        },
        Case {
            name: "WebSocket on",
            input: "server: {streams: {reconnectMin: 2s, websocket: {enabled: true}}}\n",
            want: 0,
        },
        Case {
            name: "SSE on",
            input: "server: {streams: {sse: {enabled: true}, maxConnectionsPerKey: 5}}\n",
            want: 0,
        },
        Case {
            name: "the switches alone",
            input: "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}}}\n",
            want: 0,
        },
        Case {
            name: "no block",
            input: "",
            want: 0,
        },
    ];
    for Case { name, input, want } in cases {
        let log = capture_logs();
        relay(input).await;
        warn_ignored(input);
        let text = log.text();
        assert_eq!(text.matches(LINE).count(), want, "{name}: {text}");
        assert!(
            !text.contains("not supported by this relay"),
            "{name}: {text}"
        );
    }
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
