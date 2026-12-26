//! The path both listeners route on: repeated slashes, dot segments and a trailing slash (semaphore `cleanpath`, ahead
//! of its router), with and without an accepted key.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt as _;
use semaffore_config::ApiKey;
use semaffore_core::{
    Attr, Component, Registry, ServerStart, Snapshot, Span, SpanEnd, Status, Trace, Tracer,
};
use semaffore_eval::Queries;
use semaffore_http::{AppState, Settings, Traced, ops_router, ops_service, router};
use semaffore_testhelpers::FixedClock;
use tower::ServiceExt as _;

const KEY: &str = "cGF0aC10ZXN0LWtleS1vbmU=";
const WRONG: &str = "cGF0aC10ZXN0LWtleS10d28=";

fn decoded(value: &str) -> String {
    String::from_utf8(STANDARD.decode(value).expect("base64")).expect("utf-8")
}

fn state() -> AppState {
    let flags: BTreeMap<_, _> = semaffore_testhelpers::flags(
        "a:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n",
    )
    .expect("flags")
    .0;
    let queries = Queries::for_flags(flags.values());
    let set = semaffore_testhelpers::flag_set(
        "keyed".to_owned(),
        vec![ApiKey::from(decoded(KEY))],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    );
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    let status = Arc::new(Status::new());
    status.bootstrapped();
    AppState {
        registry,
        status,
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    }
}

async fn status_of<S>(app: S, method: &str, path: &str, key: Option<&str>) -> StatusCode
where
    S: tower_service::Service<
            Request,
            Response = axum::response::Response,
            Error = std::convert::Infallible,
        >,
{
    let mut request = Request::builder().method(method).uri(path);
    if let Some(key) = key {
        request = request.header("x-api-key", decoded(key));
    }
    let request = request
        .header("content-type", "application/json")
        .body(Body::from(r#"{"context":{"targetingKey":"t"}}"#))
        .expect("request");
    let response = app.oneshot(request).await.expect("answer");
    let status = response.status();
    response.into_body().collect().await.expect("body");
    status
}

#[tokio::test]
async fn the_main_listener_routes_the_cleaned_path() {
    // path, with the accepted key, with a wrong key, with none
    for (method, path, accepted, wrong, none) in [
        ("POST", "//ofrep/v1/evaluate/flags", 200, 401, 401),
        ("POST", "/ofrep//v1/evaluate/flags/a", 200, 401, 401),
        ("POST", "/ofrep/./v1/evaluate/flags", 200, 401, 401),
        ("POST", "/x/../ofrep/v1/evaluate/flags", 200, 401, 401),
        ("POST", "/x/%2e%2E/ofrep/v1/evaluate/flags/a", 200, 401, 401),
        ("POST", "/../ofrep/v1/evaluate/flags?x=1", 200, 401, 401),
        // a trailing slash stays: another path
        ("POST", "/ofrep/v1/evaluate/flags/", 404, 404, 404),
        ("POST", "//ofrep/v1/evaluate/flags/", 404, 404, 404),
        ("POST", "/ofrep/v1/evaluate/flags/a/", 404, 404, 404),
        // an encoded slash is data of its segment
        ("POST", "/ofrep%2Fv1/evaluate/flags", 404, 404, 404),
        // a dot segment at the end leaves no slash
        ("POST", "/ofrep/v1/evaluate/flags/a/..", 200, 401, 401),
        // found by fuzzing: the cleaned path is the single route, whatever its key holds
        (
            "POST",
            "/ofrep/v1/evaluate/flags/\"currentDateTime\"/.",
            404,
            401,
            401,
        ),
        ("GET", "//health", 200, 200, 200),
        ("GET", "/a/../readyz", 503, 503, 503),
        ("GET", "//startupz", 200, 200, 200),
        ("GET", "/health/", 404, 404, 404),
        // the Go router compares the decoded segments of a route
        ("GET", "/%68ealth", 200, 200, 200),
        ("GET", "/st%61rtupz", 200, 200, 200),
        ("POST", "/ofrep/v1/%65valuate/fl%61gs", 200, 401, 401),
        ("POST", "/%6Ffrep/v1/evaluate/flags/%61", 200, 401, 401),
        // decoded once: what is left is no name of a route
        ("GET", "/%2568ealth", 404, 404, 404),
        ("GET", "/%%368ealth", 404, 404, 404),
    ] {
        let app: semaffore_http::MainService<Router> = router(state());
        for (key, want) in [(Some(KEY), accepted), (Some(WRONG), wrong), (None, none)] {
            let got = status_of(app.clone(), method, path, key).await;
            assert_eq!(got.as_u16(), want, "{method} {path} {key:?}");
        }
    }
}

#[tokio::test]
async fn the_ops_listener_routes_the_cleaned_path() {
    for (path, want) in [
        ("//info", 200),
        ("/x/../info", 200),
        ("/./health", 200),
        ("//startupz", 200),
        ("/info/", 404),
        ("//info//", 404),
    ] {
        for key in [Some(KEY), Some(WRONG), None] {
            let got = status_of(ops_router(state()), "GET", path, key).await;
            assert_eq!(got.as_u16(), want, "{path} {key:?}");
        }
    }
}

#[tokio::test]
async fn path_cleaning_keeps_the_query_and_leaves_a_connect_alone() {
    // a header, not the body: axum drops the body of a successful answer to a CONNECT
    let routes = Router::new()
        .fallback(|request: Request| async move { [("x-uri", request.uri().to_string())] });
    let service = ops_service(routes, state());
    for (name, method, want) in [
        ("the query survives", "GET", "/info?x=1"),
        ("a CONNECT keeps its path", "CONNECT", "//info/.?x=1"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri("//info/.?x=1")
            .body(Body::empty())
            .expect("request");
        let response = service.clone().oneshot(request).await.expect("answer");
        let got = response
            .headers()
            .get("x-uri")
            .and_then(|v| v.to_str().ok());
        assert_eq!(got, Some(want), "{name}");
    }
}

/// The route each server span was started with.
#[derive(Clone, Default)]
struct Routes(Arc<Mutex<Vec<Option<&'static str>>>>);

struct NoSpan;

impl Span for NoSpan {
    fn finish(&mut self, _: SpanEnd) {}
    fn ok(&mut self) {}
    fn fail(&mut self, _: &str) {}
    fn trace(&self) -> Trace {
        Trace::off()
    }
    fn set(&mut self, _: &'static str, _: Attr) {}
}

impl Tracer for Routes {
    fn trusted_caller(&self) -> bool {
        false
    }
    fn skips(&self, _: &str) -> bool {
        false
    }
    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        self.0.lock().expect("no panic").push(start.route);
        Box::new(NoSpan)
    }
    fn background(&self, _: Component, _: &str) -> Box<dyn Span> {
        Box::new(NoSpan)
    }
}

/// The tracing layer wraps the router, so it reads the path before the rewrite: it names the route the router takes.
#[tokio::test]
async fn the_span_of_an_escaped_path_names_the_route_that_serves_it() {
    let one = Some("/ofrep/v1/evaluate/flags/{flagKey}");
    for (name, path, route) in [
        ("plain", "/ofrep/v1/evaluate/flags/a", one),
        ("an escaped letter", "/ofrep/v1/%65valuate/flags/a", one),
        (
            "an escaped letter and a second slash",
            "//ofrep/v1/evaluate/fl%61gs",
            Some("/ofrep/v1/evaluate/flags"),
        ),
        (
            "an escaped slash is no route",
            "/ofrep%2Fv1/evaluate/flags",
            None,
        ),
    ] {
        let told = Routes::default();
        let app = Traced::new(router(state()), Arc::new(told.clone()));
        status_of(app, "POST", path, Some(KEY)).await;
        assert_eq!(*told.0.lock().expect("no panic"), [route], "{name}");
    }
}
