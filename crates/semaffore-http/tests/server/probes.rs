//! The health and probe routes of the main port and of the ops port (`ops`), and `/info` of the ops port.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use http_body_util::BodyExt;
use rstest::rstest;
use semaffore_core::{Registry, Status};
use semaffore_http::{Settings, ops_router, router};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::common::app_state;

fn new_status(_: &Status) {}

fn waiting(status: &Status) {
    status.waiting_for_connections(true);
}

fn started(status: &Status) {
    status.bootstrapped();
}

fn stopping(status: &Status) {
    status.bootstrapped();
    status.shutting_down();
}

/// The answer of `GET path` of a relay whose status is `set_up`.
async fn get(path: &str, set_up: fn(&Status)) -> (StatusCode, Value) {
    let state = app_state(Arc::new(Registry::default()), Settings::default());
    set_up(&state.status);
    let request = Request::get(path).body(Body::empty()).expect("request");
    let response = match router(state).oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let status = response.status();
    let body = response.into_body().collect().await.expect("body");
    let answer = serde_json::from_slice(&body.to_bytes()).expect("json");
    (status, answer)
}

#[rstest]
#[case::new(new_status)]
#[case::waiting_for_connections(waiting)]
#[case::shutting_down(stopping)]
#[tokio::test]
async fn get_health(#[case] set_up: fn(&Status)) {
    let got = get("/health", set_up).await;
    assert_eq!(got, (StatusCode::OK, json!({"initialized": true})));
}

#[rstest]
#[case::new(new_status, 200, json!({"live": true}))]
#[case::waiting_for_connections(waiting, 503, json!({"live": false, "reason": "waiting-for-connections"}))]
#[case::shutting_down(stopping, 200, json!({"live": true}))]
#[tokio::test]
async fn get_livez(#[case] set_up: fn(&Status), #[case] code: u16, #[case] want: Value) {
    let (status, answer) = get("/livez", set_up).await;
    assert_eq!((status.as_u16(), answer), (code, want));
}

#[rstest]
#[case::starting(new_status, 503, json!({"ready": false, "reason": "starting"}))]
#[case::waiting_for_connections(waiting, 503, json!({"ready": false, "reason": "waiting-for-connections"}))]
#[case::started(started, 200, json!({"ready": true}))]
#[tokio::test]
async fn get_startupz(#[case] set_up: fn(&Status), #[case] code: u16, #[case] want: Value) {
    let (status, answer) = get("/startupz", set_up).await;
    assert_eq!((status.as_u16(), answer), (code, want));
}

#[rstest]
#[case::no_pass_yet(new_status, "starting")]
#[case::waiting_for_connections_gives_the_reason_of_the_first_pull(waiting, "starting")]
#[case::shutting_down(stopping, "shutting-down")]
#[tokio::test]
async fn get_readyz(#[case] set_up: fn(&Status), #[case] reason: &str) {
    let got = get("/readyz", set_up).await;
    let want = json!({"ready": false, "reason": reason});
    assert_eq!(got, (StatusCode::SERVICE_UNAVAILABLE, want));
}

#[rstest]
#[case::the_info("/info", StatusCode::OK)]
#[case::a_doubled_slash_is_cleaned("//info", StatusCode::OK)]
#[case::no_such_path("/info/more", StatusCode::NOT_FOUND)]
#[tokio::test]
async fn get_info(#[case] path: &str, #[case] want: StatusCode) {
    let state = app_state(Arc::new(Registry::default()), Settings::default());
    let request = Request::get(path).body(Body::empty()).expect("request");
    let response = match ops_router(state).oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    assert_eq!(response.status(), want);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
}

/// The same probes on the ops port.
mod ops {
    use super::{
        Arc, Body, BodyExt, Registry, Request, ServiceExt, Settings, Status, StatusCode, Value,
        app_state, json, new_status, ops_router, started, stopping, waiting,
    };
    use rstest::rstest;

    /// The answer of `GET path` of the ops port of a relay whose status is `set_up`.
    async fn get(path: &str, set_up: fn(&Status)) -> (StatusCode, Value) {
        let state = app_state(Arc::new(Registry::default()), Settings::default());
        set_up(&state.status);
        let request = Request::get(path).body(Body::empty()).expect("request");
        let response = match ops_router(state).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = response.into_body().collect().await.expect("body");
        let answer = serde_json::from_slice(&body.to_bytes()).expect("json");
        (status, answer)
    }

    #[tokio::test]
    async fn get_health() {
        let got = get("/health", stopping).await;
        assert_eq!(got, (StatusCode::OK, json!({"initialized": true})));
    }

    #[rstest]
    #[case::new(new_status, 200, json!({"live": true}))]
    #[case::waiting_for_connections(waiting, 503, json!({"live": false, "reason": "waiting-for-connections"}))]
    #[tokio::test]
    async fn get_livez(#[case] set_up: fn(&Status), #[case] code: u16, #[case] want: Value) {
        let (status, answer) = get("/livez", set_up).await;
        assert_eq!((status.as_u16(), answer), (code, want));
    }

    #[rstest]
    #[case::starting(new_status, 503, json!({"ready": false, "reason": "starting"}))]
    #[case::started(started, 200, json!({"ready": true}))]
    #[tokio::test]
    async fn get_startupz(#[case] set_up: fn(&Status), #[case] code: u16, #[case] want: Value) {
        let (status, answer) = get("/startupz", set_up).await;
        assert_eq!((status.as_u16(), answer), (code, want));
    }

    #[rstest]
    #[case::no_pass_yet(new_status, "starting")]
    #[case::shutting_down(stopping, "shutting-down")]
    #[tokio::test]
    async fn get_readyz(#[case] set_up: fn(&Status), #[case] reason: &str) {
        let got = get("/readyz", set_up).await;
        let want = json!({"ready": false, "reason": reason});
        assert_eq!(got, (StatusCode::SERVICE_UNAVAILABLE, want));
    }
}
