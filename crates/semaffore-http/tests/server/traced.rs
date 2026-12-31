//! `Traced`: which requests start a server span, and which route the span names.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use rstest::rstest;
use semaffore_core::{Component, Registry, ServerStart, Span, Tracer};
use semaffore_http::{MainService, Settings, Traced};
use semaffore_testhelpers::NoSpan;
use tower::ServiceExt as _;

use crate::common::app_state;

/// The route each server span was started with.
#[derive(Clone, Default)]
struct Told(Arc<Mutex<Vec<Option<&'static str>>>>);

impl Tracer for Told {
    fn trusted_caller(&self) -> bool {
        false
    }
    fn skips(&self, path: &str) -> bool {
        path == "/skipped"
    }
    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        self.0.lock().expect("no panic").push(start.route);
        Box::new(NoSpan)
    }
    fn background(&self, _: Component, _: &str) -> Box<dyn Span> {
        Box::new(NoSpan)
    }
}

/// The routes of the spans that one request starts in the layer that `shaped` makes.
async fn spans(
    method: &str,
    path: &str,
    shaped: impl FnOnce(Traced<MainService<Router>>) -> Traced<MainService<Router>>,
) -> Vec<Option<&'static str>> {
    let state = app_state(Arc::new(Registry::default()), Settings::default());
    let told = Told::default();
    let inner = MainService::keyed(Router::new(), &state);
    let app = shaped(Traced::new(inner, Arc::new(told.clone())));
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .expect("request");
    app.oneshot(request).await.expect("answer");
    told.0.lock().expect("no panic").clone()
}

#[rstest]
#[case::a_route("POST", "/ofrep/v1/evaluate/flags", &[Some("/ofrep/v1/evaluate/flags")])]
#[case::a_path_with_no_route("GET", "/nothing", &[None])]
#[case::a_probe_starts_none("GET", "/health", &[])]
#[case::a_skipped_path_starts_none("GET", "/skipped", &[])]
#[tokio::test]
async fn traced_new(
    #[case] method: &str,
    #[case] path: &str,
    #[case] want: &[Option<&'static str>],
) {
    assert_eq!(spans(method, path, |layer| layer).await, want);
}

#[rstest]
#[case::on(true, Some("/v1/flag/configuration"))]
#[case::off(false, None)]
#[tokio::test]
async fn traced_in_process(#[case] on: bool, #[case] want: Option<&'static str>) {
    let got = spans("POST", "/v1/flag/configuration", |layer| {
        layer.in_process(on)
    })
    .await;
    assert_eq!(got, [want]);
}

#[rstest]
#[case::sse_on(
    "/stream/v1/sse/flag/change",
    true,
    false,
    Some("/stream/v1/sse/flag/change")
)]
#[case::sse_off("/stream/v1/sse/flag/change", false, true, None)]
#[case::websocket_on(
    "/stream/v1/ws/flag/change",
    false,
    true,
    Some("/stream/v1/ws/flag/change")
)]
#[case::websocket_off("/stream/v1/ws/flag/change", true, false, None)]
#[tokio::test]
async fn traced_streams(
    #[case] path: &str,
    #[case] sse: bool,
    #[case] websocket: bool,
    #[case] want: Option<&'static str>,
) {
    let got = spans("GET", path, |layer| layer.streams(sse, websocket)).await;
    assert_eq!(got, [want]);
}
