//! The HTTP server of the main port: the OFREP routes, the health and the probes, and the headers every answer carries.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use semaffore_eval::Clock;
use serde::Serialize;
use tokio::net::TcpListener;
use tower_http::timeout::TimeoutLayer;

use crate::auth::carries_credential;
use crate::ofrep;
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_core::usage::UsageLedger;

/// Default largest request body of an evaluation (semaphore `helper.DefaultEvaluationMaxBodyBytes`).
pub const DEFAULT_MAX_BODY_BYTES: u64 = 64 * 1024;
/// Default bound of one request.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The settings of the server.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Largest request body of an evaluation (`server.evaluation.maxBodySize`).
    pub max_body_bytes: u64,
    /// Whether a client may move the clock of its evaluation (`server.allowContextDateTime`, default on).
    pub allow_context_date_time: bool,
    /// Whether the version headers are sent (`server.versionHeader`, default on).
    pub version_header: bool,
    /// The version the headers carry.
    pub version: String,
    /// Keeps `semaphore_cacheable` and `semaphore_defaultRule` out of the metadata (`evaluation.disableSemaphoreMetadata`).
    pub disable_semaphore_metadata: bool,
    /// Bound of one request.
    pub request_timeout: Duration,
    /// Where the answers are counted for the usage exporters; none when no exporter is configured.
    pub usage: Option<Arc<UsageLedger>>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            allow_context_date_time: true,
            version_header: true,
            version: format!("v{}", env!("CARGO_PKG_VERSION")),
            disable_semaphore_metadata: false,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            usage: None,
        }
    }
}

/// What every handler shares.
#[derive(Clone)]
pub struct AppState {
    /// The flag state.
    pub registry: Arc<Registry>,
    /// The readiness facts.
    pub status: Arc<Status>,
    /// The clock of the evaluations; the engine never reads the wall clock.
    pub clock: Arc<dyn Clock + Send + Sync>,
    /// The settings.
    pub settings: Arc<Settings>,
}

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];
const VARY: &str = "Authorization, X-API-Key, Origin";

async fn headers_layer(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let path = request.uri().path().to_owned();
    let credential = carries_credential(request.headers());
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    let version = state
        .settings
        .version_header
        .then(|| HeaderValue::from_str(&state.settings.version).ok())
        .flatten();
    if let Some(version) = version {
        headers.insert(
            HeaderName::from_static("x-semaphore-version"),
            version.clone(),
        );
        headers.insert(HeaderName::from_static("x-gofeatureflag-version"), version);
    }
    if !HEALTH_PATHS.contains(&path.as_str()) {
        headers.insert(header::VARY, HeaderValue::from_static(VARY));
        if credential || state.registry.load().auth_required() {
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("private, no-store"),
            );
        }
    }
    response
}

#[derive(Serialize)]
struct Initialized {
    initialized: bool,
}

#[derive(Serialize)]
struct Live {
    live: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

#[derive(Serialize)]
struct ProbeBody<'a> {
    #[serde(rename = "ready")]
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
}

fn probe(status: StatusCode, body: &impl Serialize) -> Response {
    let mut bytes = serde_json::to_vec(body).unwrap_or_default();
    bytes.push(b'\n');
    let mut response = (status, bytes).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn health() -> Response {
    let mut bytes = serde_json::to_vec(&Initialized { initialized: true }).unwrap_or_default();
    bytes.push(b'\n');
    let mut response = (StatusCode::OK, bytes).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

async fn livez(State(state): State<AppState>) -> Response {
    if state.status.is_waiting() {
        return probe(
            StatusCode::SERVICE_UNAVAILABLE,
            &Live {
                live: false,
                reason: Some("waiting-for-connections"),
            },
        );
    }
    probe(
        StatusCode::OK,
        &Live {
            live: true,
            reason: None,
        },
    )
}

async fn readyz(State(state): State<AppState>) -> Response {
    match state.status.readiness() {
        Readiness::Ready(word) => probe(
            StatusCode::OK,
            &ProbeBody {
                ok: true,
                state: Some(word),
                reason: None,
            },
        ),
        Readiness::NotReady(reason) => probe(
            StatusCode::SERVICE_UNAVAILABLE,
            &ProbeBody {
                ok: false,
                state: None,
                reason: Some(reason),
            },
        ),
    }
}

async fn startupz(State(state): State<AppState>) -> Response {
    if state.status.started() {
        probe(
            StatusCode::OK,
            &ProbeBody {
                ok: true,
                state: None,
                reason: None,
            },
        )
    } else {
        probe(
            StatusCode::SERVICE_UNAVAILABLE,
            &ProbeBody {
                ok: false,
                state: None,
                reason: Some(if state.status.is_waiting() {
                    "waiting-for-connections"
                } else {
                    "starting"
                }),
            },
        )
    }
}

async fn fallback() -> Response {
    ofrep::not_found()
}

/// The router of the main port.
pub fn router(state: AppState) -> Router {
    let timeout = state.settings.request_timeout;
    Router::new()
        .route("/ofrep/v1/evaluate/flags/{key}", post(ofrep::evaluate_one))
        .route("/ofrep/v1/evaluate/flags", post(ofrep::evaluate_bulk))
        .route("/health", get(health))
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .route("/startupz", get(startupz))
        .fallback(fallback)
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            timeout,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), headers_layer))
        .with_state(state)
}

/// Serve the main port on `listener` until `shutdown` resolves, then finish the requests in flight.
///
/// # Errors
/// The I/O error of the listener.
pub async fn serve(
    listener: TcpListener,
    router: Router,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}
