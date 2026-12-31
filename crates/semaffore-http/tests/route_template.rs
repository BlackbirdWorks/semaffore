//! `route_template` and `MainRoute::path`: the names of the routes of the main port.

use axum::http::Method;
use rstest::rstest;
use semaffore_http::{MainRoute, SSE_PATH, WS_PATH};

#[rstest]
#[case::get(Method::GET, true)]
#[case::head(Method::HEAD, true)]
#[case::post_is_not_a_stream_method(Method::POST, false)]
fn route_template_streams(
    #[case] method: Method,
    #[case] routed: bool,
    #[values(SSE_PATH, WS_PATH)] path: &str,
) {
    let got = semaffore_http::route_template(&method, path);
    assert_eq!(got, routed.then_some(path));
}

#[rstest]
#[case::bulk(
    Method::POST,
    "/ofrep/v1/evaluate/flags",
    Some("/ofrep/v1/evaluate/flags")
)]
#[case::one_flag(
    Method::POST,
    "/ofrep/v1/evaluate/flags/gated",
    Some("/ofrep/v1/evaluate/flags/{flagKey}")
)]
#[case::flag_change(Method::GET, "/v1/flag/change", Some("/v1/flag/change"))]
#[case::flag_configuration(Method::POST, "/v1/flag/configuration", Some("/v1/flag/configuration"))]
#[case::a_probe_has_none(Method::GET, "/health", None)]
#[case::another_method(Method::GET, "/ofrep/v1/evaluate/flags", None)]
#[case::an_empty_flag_key(Method::POST, "/ofrep/v1/evaluate/flags/", None)]
#[case::no_route(Method::GET, "/nothing", None)]
#[case::longer_than_a_route(Method::POST, "/ofrep/v1/evaluate/flags/a/b", None)]
fn route_template(#[case] method: Method, #[case] path: &str, #[case] want: Option<&str>) {
    assert_eq!(semaffore_http::route_template(&method, path), want);
}

#[rstest]
#[case::health(MainRoute::Health, "/health")]
#[case::liveness(MainRoute::Livez, "/livez")]
#[case::readiness(MainRoute::Readyz, "/readyz")]
#[case::startup(MainRoute::Startupz, "/startupz")]
#[case::bulk(MainRoute::EvaluateBulk, "/ofrep/v1/evaluate/flags")]
#[case::one_flag(MainRoute::EvaluateOne, "/ofrep/v1/evaluate/flags/{flagKey}")]
fn main_route_path(#[case] route: MainRoute, #[case] want: &str) {
    assert_eq!(route.path(), want);
}
