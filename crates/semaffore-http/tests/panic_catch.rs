//! A handler that panics is answered with 500 under the headers of the main port, and the service keeps serving.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{Ready, ready};
use std::panic::resume_unwind;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use http_body_util::BodyExt;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, MainService, Settings};
use semaffore_testhelpers::FixedClock;
use tower::{Service, ServiceExt, service_fn};

fn state() -> AppState {
    AppState {
        registry: Arc::new(Registry::new()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
        settings: Arc::new(Settings::default()),
    }
}

/// The answer of `service` to one request that carries a marker in its path and headers.
async fn answer<S>(service: &mut S, marker: &str) -> (Response, String)
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    let request = Request::post(format!("/ofrep/v1/evaluate/flags/{marker}"))
        .header("x-api-key", marker)
        .body(Body::from(marker.to_owned()))
        .unwrap_or_else(|_| Request::new(Body::empty()));
    let response = match service.ready().await {
        Ok(ready) => match ready.call(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        },
        Err(never) => match never {},
    };
    let (parts, body) = response.into_parts();
    let bytes = body
        .collect()
        .await
        .map_or_else(|_| Vec::new(), |all| all.to_bytes().to_vec());
    (
        Response::from_parts(parts, Body::empty()),
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn check(response: &Response, body: &str, marker: &str) {
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, "{\"message\":\"Internal Server Error\"}\n");
    assert!(!body.contains(marker));
    let headers = response.headers();
    let text = |name: header::HeaderName| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let want: BTreeMap<&str, Option<&str>> = BTreeMap::from([
        ("content-type", Some("application/json")),
        ("x-content-type-options", Some("nosniff")),
        ("vary", Some("Authorization, X-API-Key, Origin")),
        ("cache-control", Some("private, no-store")),
    ]);
    for (name, value) in want {
        let got = text(header::HeaderName::from_static(name));
        assert_eq!(got.as_deref(), value, "{name}");
    }
}

#[tokio::test]
async fn a_panic_in_the_future_is_a_500_and_the_service_keeps_serving() {
    let inner = service_fn(|_request: Request| async {
        if true {
            resume_unwind(Box::new("panic text with a marker"));
        }
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let mut service = MainService::new(inner, &state());
    for marker in ["first", "second"] {
        let (response, body) = answer(&mut service, marker).await;
        check(&response, &body, marker);
    }
}

#[tokio::test]
async fn a_panic_while_the_inner_service_is_called_is_a_500() {
    let inner = service_fn(|_request: Request| -> Ready<Result<Response, Infallible>> {
        resume_unwind(Box::new("panic text with a marker"))
    });
    let mut service = MainService::new(inner, &state());
    for marker in ["first", "second"] {
        let (response, body) = answer(&mut service, marker).await;
        check(&response, &body, marker);
    }
}

#[tokio::test]
async fn an_answer_that_does_not_panic_passes_unchanged() {
    let inner = service_fn(|_request: Request| {
        ready(Ok::<Response, Infallible>(
            (StatusCode::OK, "fine").into_response(),
        ))
    });
    let mut service = MainService::new(inner, &state());
    let (response, body) = answer(&mut service, "third").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body, "fine");
}
