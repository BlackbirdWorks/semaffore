//! `MainService`: what is refused ahead of the inner service.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::routing::any;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{Monotonic, Registry};
use semaffore_http::{MainService, Settings, StreamGate};
use semaffore_stream::limiter::{Caps, Limiter, Transport, random_jitter};
use semaffore_testhelpers::snapshot_of;
use tower::ServiceExt as _;

use crate::common::{app_state, sample_value};

const EVENTS: &str = "/test/events";

/// The status of a request with the key named `key` (empty: none) to the service that `gated` makes: the inner
/// service answers 200 to everything that reaches it.
async fn status(gated: bool, path: &str, key: &str) -> StatusCode {
    let flags = semaffore_testhelpers::flags(semaffore_testhelpers::fixtures::SINGLE_FLAG)
        .expect("flags")
        .0;
    let queries = semaffore_eval::Queries::for_flags(flags.values());
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(vec![semaffore_testhelpers::flag_set(
        "keyed".to_owned(),
        vec![ApiKey::from(sample_value("held"))],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )]));
    let state = app_state(registry, Settings::default());
    let routes = Router::new().fallback(any(|| async { "inner" }));
    let mut service = MainService::keyed(routes, &state);
    if gated {
        let clock = Arc::new(Monotonic::start());
        let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
        let gate = StreamGate::new(vec![(EVENTS, Transport::Sse)], limiter);
        service = service.with_streams(&state, gate);
    }
    // a stream is opened with GET
    let method = if gated { "GET" } else { "POST" };
    let mut request = Request::builder().method(method).uri(path);
    if !key.is_empty() {
        request = request.header("x-api-key", sample_value(key));
    }
    let request = request.body(Body::empty()).expect("request");
    service.oneshot(request).await.expect("answer").status()
}

#[rstest]
#[case::a_held_key("/ofrep/v1/evaluate/flags", "held", StatusCode::OK)]
#[case::a_key_that_no_set_has("/ofrep/v1/evaluate/flags", "gone", StatusCode::UNAUTHORIZED)]
#[case::no_key("/ofrep/v1/evaluate/flags", "", StatusCode::UNAUTHORIZED)]
#[case::a_path_that_takes_no_key("/mine", "", StatusCode::OK)]
#[tokio::test]
async fn main_service_keyed(#[case] path: &str, #[case] key: &str, #[case] want: StatusCode) {
    assert_eq!(status(false, path, key).await, want);
}

#[rstest]
#[case::a_held_key(EVENTS, "held", StatusCode::OK)]
#[case::a_key_that_no_set_has(EVENTS, "gone", StatusCode::UNAUTHORIZED)]
#[case::no_key(EVENTS, "", StatusCode::UNAUTHORIZED)]
#[case::a_path_that_is_no_stream("/mine", "", StatusCode::OK)]
#[tokio::test]
async fn main_service_with_streams(
    #[case] path: &str,
    #[case] key: &str,
    #[case] want: StatusCode,
) {
    assert_eq!(status(true, path, key).await, want);
}
