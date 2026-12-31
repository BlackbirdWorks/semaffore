//! `router`, `ops_router` and `ops_service`: which port answers which path.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::routing::get;
use rstest::rstest;
use semaffore_core::Registry;
use semaffore_http::{AppState, Settings};
use tower::ServiceExt;

use crate::common::app_state;

fn state() -> AppState {
    app_state(Arc::new(Registry::default()), Settings::default())
}

fn request(path: &str) -> Request {
    Request::get(path).body(Body::empty()).expect("request")
}

#[rstest]
#[case::a_probe("/health", StatusCode::OK)]
#[case::the_info_is_on_the_ops_port("/info", StatusCode::NOT_FOUND)]
#[case::no_such_path("/nothing", StatusCode::NOT_FOUND)]
#[tokio::test]
async fn router(#[case] path: &str, #[case] want: StatusCode) {
    let got = semaffore_http::router(state()).oneshot(request(path)).await;
    assert_eq!(got.expect("infallible").status(), want);
}

#[rstest]
#[case::the_info("/info", StatusCode::OK)]
#[case::the_evaluation_is_on_the_main_port("/ofrep/v1/evaluate/flags", StatusCode::NOT_FOUND)]
#[case::no_such_path("/nothing", StatusCode::NOT_FOUND)]
#[tokio::test]
async fn ops_router(#[case] path: &str, #[case] want: StatusCode) {
    let got = semaffore_http::ops_router(state())
        .oneshot(request(path))
        .await;
    assert_eq!(got.expect("infallible").status(), want);
}

#[rstest]
#[case::a_route_of_the_caller("/mine", StatusCode::OK)]
#[case::a_cleaned_path("//mine", StatusCode::OK)]
#[case::no_such_path("/info", StatusCode::NOT_FOUND)]
#[tokio::test]
async fn ops_service(#[case] path: &str, #[case] want: StatusCode) {
    let routes = Router::new().route("/mine", get(|| async { "mine" }));
    let got = semaffore_http::ops_service(routes, state())
        .oneshot(request(path))
        .await;
    assert_eq!(got.expect("infallible").status(), want);
}
