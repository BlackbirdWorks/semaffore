//! A handler that panics is answered with 500 under the headers of the main port, and the service keeps serving.

use crate::common::app_state;
use parking_lot::Mutex;
use rstest::rstest;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::ready;
use std::panic::resume_unwind;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use http_body_util::BodyExt;
use semaffore_core::{Attr, Component, Registry, ServerStart, Span, SpanEnd, Trace, Tracer};
use semaffore_http::Traced;
use semaffore_http::{AppState, MainService, Settings, ops_service};
use semaffore_testhelpers::capture_logs;
use tower::{Service, ServiceExt, service_fn};

fn state() -> AppState {
    app_state(Arc::new(Registry::default()), Settings::default())
}

/// The answer of `service` to one request that carries a marker in its path and headers.
async fn answer<S>(service: &mut S, marker: &str, origin: Option<&str>) -> (Response, String)
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    let mut builder = Request::post(format!("/inner/{marker}")).header("x-api-key", marker);
    if let Some(origin) = origin {
        builder = builder.header(header::ORIGIN, origin);
    }
    let request = builder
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

fn check(response: &Response, body: &str, marker: &str, origin: Option<&str>) {
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, "{\"message\":\"Internal Server Error\"}\n");
    assert!(!body.contains(marker));
    assert!(!body.contains("panic text"));
    let headers = response.headers();
    for (name, value) in headers {
        let value = String::from_utf8_lossy(value.as_bytes());
        assert!(!value.contains("panic text"), "{name}");
    }
    let text = |name: header::HeaderName| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let mut want: BTreeMap<&str, Option<&str>> = BTreeMap::from([
        ("content-type", Some("application/json")),
        ("x-content-type-options", Some("nosniff")),
        ("vary", Some("Authorization, X-API-Key, Origin")),
        ("cache-control", Some("private, no-store")),
    ]);
    if origin.is_some() {
        want.insert("access-control-allow-origin", Some("*"));
        want.insert("access-control-expose-headers", Some("etag,retry-after"));
    } else {
        want.insert("access-control-allow-origin", None);
        want.insert("access-control-expose-headers", None);
    }
    for (name, value) in want {
        let got = text(header::HeaderName::from_static(name));
        assert_eq!(got.as_deref(), value, "{name}");
    }
}

/// Where the inner service panics.
#[derive(Clone, Copy)]
enum PanicsIn {
    Future,
    Call,
}

#[rstest]
#[case::in_the_future(PanicsIn::Future, None)]
#[case::in_the_future_with_origin(PanicsIn::Future, Some("https://app.example"))]
#[case::while_the_inner_service_is_called(PanicsIn::Call, None)]
#[case::while_the_inner_service_is_called_with_origin(PanicsIn::Call, Some("https://app.example"))]
#[tokio::test]
async fn a_panic_is_a_500_and_the_service_keeps_serving(
    #[case] at: PanicsIn,
    #[case] origin: Option<&str>,
) {
    let log = capture_logs();
    let inner = service_fn(move |_request: Request| {
        if matches!(at, PanicsIn::Call) {
            resume_unwind(Box::new("panic text with a marker"));
        }
        async {
            if true {
                resume_unwind(Box::new("panic text with a marker"));
            }
            Ok::<Response, Infallible>(Response::new(Body::empty()))
        }
    });
    let mut service = MainService::keyed(inner, &state());
    for marker in ["first", "second"] {
        let (response, body) = answer(&mut service, marker, origin).await;
        check(&response, &body, marker, origin);
    }
    assert_eq!(
        (
            log.lines_with("a request handler panicked"),
            log.lines_with("panic text with a marker")
        ),
        (2, 0)
    );
}

#[rstest]
#[tokio::test]
async fn an_answer_that_does_not_panic_passes_unchanged() {
    let inner = service_fn(|_request: Request| {
        ready(Ok::<Response, Infallible>(
            (StatusCode::OK, "fine").into_response(),
        ))
    });
    let mut service = MainService::keyed(inner, &state());
    let (response, body) = answer(&mut service, "third", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body, "fine");
}

#[rstest]
#[tokio::test]
async fn a_panic_on_the_ops_port_is_a_500_and_the_port_keeps_serving() {
    let log = capture_logs();
    let routes = Router::new()
        .route(
            "/boom",
            get(|| async {
                if true {
                    resume_unwind(Box::new("panic text with a marker"));
                }
                "never"
            }),
        )
        .route("/fine", get(|| async { "fine" }));
    let service = ops_service(routes, state());
    for marker in ["boom", "boom", "fine"] {
        let request = Request::get(format!("/{marker}"))
            .body(Body::empty())
            .unwrap_or_else(|_| Request::new(Body::empty()));
        let response = match service.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let headers = response.headers().clone();
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .map_or_else(|_| Vec::new(), |all| all.to_bytes().to_vec());
        let body = String::from_utf8_lossy(&body).into_owned();
        if marker == "boom" {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(body, "{\"message\":\"Internal Server Error\"}\n");
            assert!(!body.contains("marker"));
            assert_eq!(
                headers
                    .get(header::CONTENT_TYPE)
                    .map(axum::http::HeaderValue::as_bytes),
                Some(&b"application/json"[..])
            );
            assert!(headers.contains_key(header::X_CONTENT_TYPE_OPTIONS));
        } else {
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, "fine");
        }
    }
    assert_eq!(
        (
            log.lines_with("a request handler panicked"),
            log.lines_with("panic text with a marker")
        ),
        (2, 0)
    );
}

/// What the server spans were told: the exception events, then every attribute and status text.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<(String, String)>>>, Arc<Mutex<Vec<String>>>);

struct Recorded(Events);

#[cfg(test)]
impl Span for Recorded {
    fn finish(&mut self, _end: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.0.1.lock().push(format!("{key}={value:?}"));
    }

    fn fail(&mut self, description: &str) {
        self.0.1.lock().push(description.to_owned());
    }

    fn ok(&mut self) {}

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        self.0
            .0
            .lock()
            .push((exception_type.to_owned(), message.to_owned()));
    }
}

#[cfg(test)]
impl Tracer for Events {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _path: &str) -> bool {
        false
    }

    fn server(&self, _start: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(Recorded(self.clone()))
    }

    fn background(&self, _component: Component, _operation: &str) -> Box<dyn Span> {
        Box::new(Recorded(self.clone()))
    }
}

/// `event`: the text of the one exception event, when the handler panics.
#[rstest]
#[case::a_handler_that_panics(true, Some("panic recovered in a request handler"))]
#[case::a_handler_that_answers(false, None)]
#[tokio::test]
async fn the_server_span_of_a_panic_has_one_exception_event_with_a_fixed_text(
    #[case] panics: bool,
    #[case] event: Option<&str>,
) {
    let want: Vec<_> = event
        .map(|text| ("panic".to_owned(), text.to_owned()))
        .into_iter()
        .collect();
    let events = Events::default();
    let inner = service_fn(move |_request: Request| async move {
        if panics {
            resume_unwind(Box::new("panic text with a marker"));
        }
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let mut service = Traced::new(
        MainService::keyed(inner, &state()),
        Arc::new(events.clone()),
    );
    answer(&mut service, "marker", None).await;
    assert_eq!(*events.0.lock(), want);
    let told = events.1.lock().clone();
    assert!(
        !told.iter().any(|text| text.contains("panic text")),
        "{told:?}"
    );
}
