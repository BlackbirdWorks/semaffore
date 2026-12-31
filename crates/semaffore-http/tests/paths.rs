//! The path both listeners route on: repeated slashes, dot segments and a trailing slash (semaphore `cleanpath`, ahead
//! of its router), with and without an accepted key.

#![cfg(test)]

use semaffore_testhelpers::NoSpan;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{Component, Registry, ServerStart, Span, Status, Tracer};
use semaffore_eval::Queries;
use semaffore_http::{AppState, Settings, Traced, ops_router, ops_service, router};
use semaffore_testhelpers::FixedClock;
use tower::ServiceExt as _;

const KEY: &str = "cGF0aC10ZXN0LWtleS1vbmU=";
const WRONG: &str = "cGF0aC10ZXN0LWtleS10d28=";
const ONE_ROUTE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";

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
    registry.store(snapshot_of(vec![set]));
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

#[derive(Clone, Copy, Debug)]
enum Caller {
    Accepted,
    Wrong,
    None,
}

/// `accepted`, `wrong`, `none`: the status with the accepted key, with a wrong key and with none. A trailing slash stays
/// and an encoded slash is data of its segment; the Go router compares the decoded segments of a route, decoded once.
#[rstest]
#[case::a_double_slash_ahead("POST", "//ofrep/v1/evaluate/flags", [200, 401, 401])]
#[case::a_double_slash_inside("POST", "/ofrep//v1/evaluate/flags/a", [200, 401, 401])]
#[case::a_dot_segment("POST", "/ofrep/./v1/evaluate/flags", [200, 401, 401])]
#[case::a_two_dot_segment("POST", "/x/../ofrep/v1/evaluate/flags", [200, 401, 401])]
#[case::an_encoded_two_dot_segment("POST", "/x/%2e%2E/ofrep/v1/evaluate/flags/a", [200, 401, 401])]
#[case::two_dots_at_the_root_and_a_query("POST", "/../ofrep/v1/evaluate/flags?x=1", [200, 401, 401])]
#[case::a_trailing_slash("POST", "/ofrep/v1/evaluate/flags/", [404, 404, 404])]
#[case::a_double_slash_and_a_trailing_slash("POST", "//ofrep/v1/evaluate/flags/", [404, 404, 404])]
#[case::a_trailing_slash_after_a_flag("POST", "/ofrep/v1/evaluate/flags/a/", [404, 404, 404])]
#[case::an_encoded_slash("POST", "/ofrep%2Fv1/evaluate/flags", [404, 404, 404])]
// a dot segment at the end leaves no slash
#[case::two_dots_at_the_end("POST", "/ofrep/v1/evaluate/flags/a/..", [200, 401, 401])]
// found by fuzzing: the cleaned path is the single route, whatever its key holds
#[case::a_flag_key_of_quotes_and_a_dot(
    "POST",
    "/ofrep/v1/evaluate/flags/\"currentDateTime\"/.",
    [404, 401, 401]
)]
#[case::ops_health_with_a_double_slash("GET", "//health", [200, 200, 200])]
#[case::ops_readyz_after_two_dots("GET", "/a/../readyz", [503, 503, 503])]
#[case::ops_startupz_with_a_double_slash("GET", "//startupz", [200, 200, 200])]
#[case::ops_health_with_a_trailing_slash("GET", "/health/", [404, 404, 404])]
#[case::an_escaped_letter_of_health("GET", "/%68ealth", [200, 200, 200])]
#[case::an_escaped_letter_of_startupz("GET", "/st%61rtupz", [200, 200, 200])]
#[case::escaped_letters_of_the_bulk_route("POST", "/ofrep/v1/%65valuate/fl%61gs", [200, 401, 401])]
#[case::escaped_letters_of_the_route_and_the_key(
    "POST",
    "/%6Ffrep/v1/evaluate/flags/%61",
    [200, 401, 401]
)]
// decoded once: what is left is no name of a route
#[case::an_escaped_percent_sign("GET", "/%2568ealth", [404, 404, 404])]
#[case::two_percent_signs("GET", "/%%368ealth", [404, 404, 404])]
#[tokio::test]
async fn the_main_listener_routes_the_cleaned_path(
    #[case] method: &str,
    #[case] path: &str,
    #[case] expected: [u16; 3],
    #[values(Caller::Accepted, Caller::Wrong, Caller::None)] caller: Caller,
) {
    let [accepted, wrong, none] = expected;
    let app: semaffore_http::MainService<Router> = router(state());
    let (key, want) = match caller {
        Caller::Accepted => (Some(KEY), accepted),
        Caller::Wrong => (Some(WRONG), wrong),
        Caller::None => (None, none),
    };
    assert_eq!(status_of(app, method, path, key).await.as_u16(), want);
}

#[rstest]
#[case::a_double_slash("//info", 200)]
#[case::two_dots("/x/../info", 200)]
#[case::one_dot("/./health", 200)]
#[case::a_double_slash_ahead_of_startupz("//startupz", 200)]
#[case::a_trailing_slash("/info/", 404)]
#[case::two_double_slashes("//info//", 404)]
#[tokio::test]
async fn the_ops_listener_routes_the_cleaned_path(
    #[case] path: &str,
    #[case] want: u16,
    #[values(Some(KEY), Some(WRONG), None)] key: Option<&str>,
) {
    let got = status_of(ops_router(state()), "GET", path, key).await;
    assert_eq!(got.as_u16(), want, "{key:?}");
}

#[rstest]
#[case::the_query_survives("GET", "/info?x=1")]
#[case::a_connect_keeps_its_path("CONNECT", "//info/.?x=1")]
#[tokio::test]
async fn path_cleaning_keeps_the_query_and_leaves_a_connect_alone(
    #[case] method: &str,
    #[case] want: &str,
) {
    // a header, not the body: axum drops the body of a successful answer to a CONNECT
    let routes = Router::new()
        .fallback(|request: Request| async move { [("x-uri", request.uri().to_string())] });
    let request = Request::builder()
        .method(method)
        .uri("//info/.?x=1")
        .body(Body::empty())
        .expect("request");
    let response = ops_service(routes, state())
        .oneshot(request)
        .await
        .expect("answer");
    let got = response
        .headers()
        .get("x-uri")
        .and_then(|v| v.to_str().ok());
    assert_eq!(got, Some(want));
}

/// The route each server span was started with.
#[derive(Clone, Default)]
struct Routes(Arc<Mutex<Vec<Option<&'static str>>>>);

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
#[rstest]
#[case::plain("/ofrep/v1/evaluate/flags/a", Some(ONE_ROUTE))]
#[case::an_escaped_letter("/ofrep/v1/%65valuate/flags/a", Some(ONE_ROUTE))]
#[case::an_escaped_letter_and_a_second_slash(
    "//ofrep/v1/evaluate/fl%61gs",
    Some("/ofrep/v1/evaluate/flags")
)]
#[case::an_escaped_slash_is_no_route("/ofrep%2Fv1/evaluate/flags", None)]
#[tokio::test]
async fn the_span_of_an_escaped_path_names_the_route_that_serves_it(
    #[case] path: &str,
    #[case] route: Option<&str>,
) {
    let told = Routes::default();
    let app = Traced::new(router(state()), Arc::new(told.clone()));
    status_of(app, "POST", path, Some(KEY)).await;
    assert_eq!(*told.0.lock().expect("no panic"), [route]);
}
