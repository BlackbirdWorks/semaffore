//! A handler that panics is answered with 500 under the headers of the main port, and the service keeps serving.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{Ready, ready};
use std::panic::resume_unwind;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine as _;
use http_body_util::BodyExt;
use semaffore_config::{ApiKey, Secret};
use semaffore_core::{
    Attr, Component, FlagSetState, Registry, RuleFailureLog, ServerStart, Snapshot, Span, SpanEnd,
    Status, Trace, Tracer, decode_base64, guarded_call, panic_message, resolve_secret_with,
};
use semaffore_http::Traced;
use semaffore_http::{AppState, MainService, Settings, ops_service};
use semaffore_testhelpers::{FixedClock, capture_logs};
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
    let request = Request::post(format!("/inner/{marker}"))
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
    let log = capture_logs();
    let inner = service_fn(|_request: Request| async {
        if true {
            resume_unwind(Box::new("panic text with a marker"));
        }
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let mut service = MainService::keyed(inner, &state());
    for marker in ["first", "second"] {
        let (response, body) = answer(&mut service, marker).await;
        check(&response, &body, marker);
    }
    assert_eq!(log.lines_with("panic text with a marker"), 2);
}

#[tokio::test]
async fn a_panic_while_the_inner_service_is_called_is_a_500() {
    let log = capture_logs();
    let inner = service_fn(|_request: Request| -> Ready<Result<Response, Infallible>> {
        resume_unwind(Box::new("panic text with a marker"))
    });
    let mut service = MainService::keyed(inner, &state());
    for marker in ["first", "second"] {
        let (response, body) = answer(&mut service, marker).await;
        check(&response, &body, marker);
    }
    assert_eq!(log.lines_with("panic text with a marker"), 2);
}

#[tokio::test]
async fn an_answer_that_does_not_panic_passes_unchanged() {
    let inner = service_fn(|_request: Request| {
        ready(Ok::<Response, Infallible>(
            (StatusCode::OK, "fine").into_response(),
        ))
    });
    let mut service = MainService::keyed(inner, &state());
    let (response, body) = answer(&mut service, "third").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body, "fine");
}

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
    assert_eq!(log.lines_with("panic text with a marker"), 2);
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
        self.0.1.lock().unwrap().push(format!("{key}={value:?}"));
    }

    fn fail(&mut self, description: &str) {
        self.0.1.lock().unwrap().push(description.to_owned());
    }

    fn ok(&mut self) {}

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        self.0
            .0
            .lock()
            .unwrap()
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

#[tokio::test]
async fn the_server_span_of_a_panic_has_one_exception_event_with_a_fixed_text() {
    struct Case {
        name: &'static str,
        panics: bool,
        want: Vec<(String, String)>,
    }
    let cases = [
        Case {
            name: "a handler that panics",
            panics: true,
            want: vec![(
                "panic".to_owned(),
                "panic recovered in a request handler".to_owned(),
            )],
        },
        Case {
            name: "a handler that answers",
            panics: false,
            want: Vec::new(),
        },
    ];
    for case in cases {
        let events = Events::default();
        let panics = case.panics;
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
        answer(&mut service, "marker").await;
        assert_eq!(*events.0.lock().unwrap(), case.want, "{}", case.name);
        let told = events.1.lock().unwrap().clone();
        assert!(
            !told.iter().any(|text| text.contains("panic text")),
            "{}: {told:?}",
            case.name
        );
    }
}

/// `zq-valkey-pass-91`
const VALKEY_PASSWORD_B64: &str = "enEtdmFsa2V5LXBhc3MtOTE=";
/// `zq/s3+secret=Key`
const S3_SECRET_B64: &str = "enEvczMrc2VjcmV0PUtleQ==";
/// `zq-flagset-key-07`
const API_KEY_B64: &str = "enEtZmxhZ3NldC1rZXktMDc=";
/// `zq-rotated-old-1`
const BEFORE_ROTATION_B64: &str = "enEtcm90YXRlZC1vbGQtMQ==";
/// `zq-rotated-new-2`
const AFTER_ROTATION_B64: &str = "enEtcm90YXRlZC1uZXctMg==";
/// `zq p@ss/w:rd`
const URL_PASSWORD_B64: &str = "enEgcEBzcy93OnJk";
/// `zq p@ss/w:rd`, percent-encoded
const URL_PASSWORD_ENCODED_B64: &str = "enElMjBwJTQwc3MlMkZ3JTNBcmQ=";
/// `zq"quo\te-pw`
const QUOTED_PASSWORD_B64: &str = "enEicXVvXHRlLXB3";
/// `zq-basic-pass-33`
const HEADER_PASSWORD_B64: &str = "enEtYmFzaWMtcGFzcy0zMw==";
/// `zq5ab`, five bytes
const SHORT_B64: &str = "enE1YWI=";
/// `zq-recovery-pass-5`
const HANDLER_PASSWORD_B64: &str = "enEtcmVjb3ZlcnktcGFzcy01";

fn plain(base64: &str) -> String {
    decode_base64(base64).unwrap_or_default()
}

/// The value of a secret reference, resolved as the adapters resolve theirs.
#[cfg(test)]
async fn configured(reference: serde_json::Value, variable: &str) {
    let secret: Secret = serde_json::from_value(reference).unwrap();
    let got = resolve_secret_with(Some(&secret), |_| Some(variable.to_owned())).await;
    assert!(matches!(got, Ok(Some(_))));
}

async fn from_env(base64: &str) {
    configured(serde_json::json!({"fromEnv": "V"}), &plain(base64)).await;
}

struct Scrubbed {
    name: &'static str,
    said: String,
    want: String,
}

#[tokio::test]
async fn a_configured_secret_value_never_reaches_the_log_of_a_panic() {
    let log = capture_logs();
    from_env(VALKEY_PASSWORD_B64).await;
    configured(serde_json::json!({"fromEnvB64": "V"}), S3_SECRET_B64).await;
    let registry = Registry::new();
    registry.store(Snapshot::new(vec![FlagSetState::shared(
        "a".to_owned(),
        vec![ApiKey::from(plain(API_KEY_B64))],
        Default::default(),
        "1".to_owned(),
        Arc::new(RuleFailureLog::new(Arc::default())),
    )]));
    let file = tempfile::NamedTempFile::new().unwrap();
    for password in [BEFORE_ROTATION_B64, AFTER_ROTATION_B64] {
        std::fs::write(file.path(), plain(password)).unwrap();
        configured(serde_json::json!({"fromFile": file.path()}), "").await;
    }
    from_env(URL_PASSWORD_B64).await;
    from_env(QUOTED_PASSWORD_B64).await;
    from_env(HEADER_PASSWORD_B64).await;
    from_env(SHORT_B64).await;

    let header = base64::engine::general_purpose::STANDARD.encode(plain(HEADER_PASSWORD_B64));
    let short = plain(SHORT_B64);
    let row = |name, said: String, want: &str| Scrubbed {
        name,
        said,
        want: want.to_owned(),
    };
    let rows = [
        row(
            "the valkey password",
            format!("login with {} refused", plain(VALKEY_PASSWORD_B64)),
            "login with [redacted] refused",
        ),
        row(
            "an S3 secret key, twice",
            format!("{0}{0} is wrong", plain(S3_SECRET_B64)),
            "[redacted][redacted] is wrong",
        ),
        row(
            "a flag set API key",
            format!("key {} of set a", plain(API_KEY_B64)),
            "key [redacted] of set a",
        ),
        row(
            "a password file before and after a rotation",
            format!(
                "was {} is {}",
                plain(BEFORE_ROTATION_B64),
                plain(AFTER_ROTATION_B64)
            ),
            "was [redacted] is [redacted]",
        ),
        row(
            "percent-encoded in a URL",
            format!("redis://u:{}@h:1/0", plain(URL_PASSWORD_ENCODED_B64)),
            "redis://u:[redacted]@h:1/0",
        ),
        row(
            "as Debug prints it",
            format!("{:?}", plain(QUOTED_PASSWORD_B64)),
            "\"[redacted]\"",
        ),
        row(
            "in base64",
            format!("header {header} sent"),
            "header [redacted] sent",
        ),
        row(
            "a value under six bytes",
            format!("word {short} stays"),
            &format!("word {short} stays"),
        ),
        row(
            "a text without a secret",
            "index 9 of 3: é %20 [x]".to_owned(),
            "index 9 of 3: é %20 [x]",
        ),
    ];
    let mut got = Vec::new();
    let mut wanted = Vec::new();
    for Scrubbed { name, said, want } in rows {
        let before = log.text().len();
        let caught = guarded_call("the row", || resume_unwind(Box::new(said.clone())));
        assert_eq!(caught, None::<()>, "{name}");
        let told = log.text().split_off(before);
        got.push((name, panic_message(&said).to_string(), told.contains(&said)));
        wanted.push((name, want.clone(), said == want));
    }
    assert_eq!(got, wanted);
}

#[tokio::test]
async fn a_handler_that_panics_with_a_configured_password_logs_it_redacted() {
    let log = capture_logs();
    from_env(HANDLER_PASSWORD_B64).await;
    let inner = service_fn(|_request: Request| async {
        if true {
            resume_unwind(Box::new(format!(
                "store refused {}",
                plain(HANDLER_PASSWORD_B64)
            )));
        }
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let mut service = MainService::keyed(inner, &state());
    let (response, body) = answer(&mut service, "fourth").await;
    check(&response, &body, "fourth");
    assert_eq!(
        (
            log.lines_with("store refused [redacted]"),
            log.lines_with(&plain(HANDLER_PASSWORD_B64))
        ),
        (1, 0)
    );
}
