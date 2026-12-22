#![no_main]

//! Fuzz target for bulk-route request header parsing (`If-None-Match`, dates, credentials).

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};

use arbitrary::Arbitrary;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderName, HeaderValue, Request, StatusCode, header};
use http_body_util::BodyExt;
use libfuzzer_sys::fuzz_target;
use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
use semaffore_eval::{Clock, Queries};
use semaffore_http::server::{AppState, MainService, Settings, router};
use tower::ServiceExt;

const MAX_HEADERS: usize = 8;

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

#[derive(Arbitrary, Debug)]
struct Input {
    lines: Vec<(u8, Vec<u8>)>,
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("single-thread runtime")
    })
}

fn app() -> &'static MainService<Router> {
    static APP: OnceLock<MainService<Router>> = OnceLock::new();
    APP.get_or_init(|| {
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(vec![FlagSetState::new(
            "open".to_owned(),
            Vec::new(),
            BTreeMap::new(),
            Queries::default(),
            "v".to_owned(),
            Arc::new(AtomicU64::new(0)),
        )]));
        let state = AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock),
            settings: Arc::new(Settings::default()),
        };
        router(state)
    })
}

fn header_name(tag: u8) -> HeaderName {
    match tag % 8 {
        0 => header::IF_NONE_MATCH,
        1 => header::IF_MODIFIED_SINCE,
        2 => header::IF_UNMODIFIED_SINCE,
        3 => header::DATE,
        4 => header::AUTHORIZATION,
        5 => HeaderName::from_static("x-api-key"),
        6 => header::CONTENT_TYPE,
        _ => header::ORIGIN,
    }
}

fuzz_target!(|input: Input| {
    let mut request = Request::post("/ofrep/v1/evaluate/flags")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"context":{"targetingKey":"k"}}"#))
        .expect("static request");
    for (tag, raw_value) in input.lines.into_iter().take(MAX_HEADERS) {
        let Ok(value) = HeaderValue::from_bytes(&raw_value) else {
            continue;
        };
        request.headers_mut().append(header_name(tag), value);
    }
    let router = app().clone();
    let status = runtime().block_on(async move {
        let response = match router.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let _ = response.into_body().collect().await;
        status
    });
    assert!(
        [
            StatusCode::OK,
            StatusCode::NOT_MODIFIED,
            StatusCode::UNAUTHORIZED,
        ]
        .contains(&status),
        "unexpected status {status}"
    );
});
