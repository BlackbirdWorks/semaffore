//! The HTTP server of the main port: the OFREP routes, the health and the probes, and the headers every answer carries.

mod cors;

use crate::EVALUATE_ONE;
use crate::docs::ApiDocs;
use crate::{
    Admitted, Message, Panicked, StreamInfo, StreamRefusal, cleanpath::clean_path, json_body,
};
use axum::http::Uri;
use axum::http::uri::PathAndQuery;
use percent_encoding::percent_decode_str;
use semaffore_core::RuleStats;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{Future, Ready, ready};
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::HttpBody as _;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Version, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use futures_util::FutureExt;
use futures_util::future::Either;
use semaffore_eval::Clock;
use serde::Serialize;
use tower_service::Service;
use tracing::Instrument as _;
use utoipa::ToSchema;
use utoipa::openapi::{InfoBuilder, LicenseBuilder};
use utoipa_axum::router::{OpenApiRouter, UtoipaMethodRouter};
use utoipa_axum::routes;

use crate::{
    access::{Line, Port},
    auth::Refusal,
    collect::{self, COLLECT},
    config_info::{ConfigInfo, config_info},
    listen::{Connections, Streamed},
    ofrep,
    otel_info::OpenTelemetryInfo,
    spanattr::SpanEntries,
    sse,
    streams::StreamGate,
    tls::{CertRegistry, ListenerInfo},
    ws,
};
use semaffore_core::{
    Builds, ConfigCheck, Elapsed, EventIntake, InProcess, Monotonic, Readiness, Registry, Snapshot,
    SpanLink, Status, Trace, ids_span,
};
use semaffore_stream::limiter::{Limiter, Transport};
use semaffore_usage::UsageLedger;

/// Default largest request body of an evaluation (semaphore `helper.DefaultEvaluationMaxBodyBytes`).
const DEFAULT_MAX_BODY_BYTES: u64 = 64 * 1024;

/// A wait of `/readyz` for the segments: for the first dial of their stores (semaphore `segments.waitForStores`), or
/// for the snapshot segments that the in-process providers are given.
///
/// Only what the served flag sets need is waited for. The wait ends for good once nothing is waited for, or the bound
/// of the start has passed.
pub struct StoreWait {
    /// The clock and the time of it at which the wait ends; none when there is no wait.
    until: Option<(Arc<dyn Elapsed>, Duration)>,
    over: AtomicBool,
    /// Whether the log says that the relay waits.
    told: AtomicBool,
}

impl std::fmt::Debug for StoreWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreWait")
            .field("over", &self.over)
            .finish_non_exhaustive()
    }
}

impl StoreWait {
    /// A wait of at most `limit`, the start bound (`startTimeout`), from the present time of `clock`.
    #[must_use]
    pub fn new(limit: Duration, clock: Arc<dyn Elapsed>) -> Self {
        let until = clock.elapsed().saturating_add(limit);
        Self {
            until: Some((clock, until)),
            over: AtomicBool::new(false),
            told: AtomicBool::new(false),
        }
    }

    /// No wait.
    #[must_use]
    pub fn off() -> Self {
        Self {
            until: None,
            over: AtomicBool::new(true),
            told: AtomicBool::new(false),
        }
    }

    /// Does the wait go on? It does while `waited` says so, in time; once it does not, it is over for good.
    fn holds(&self, waited: impl FnOnce() -> bool) -> bool {
        if self.over.load(Ordering::Acquire) {
            return false;
        }
        let in_time = self
            .until
            .as_ref()
            .is_some_and(|(clock, until)| clock.elapsed() < *until);
        let waited = in_time && waited();
        if !waited {
            self.over.store(true, Ordering::Release);
        }
        waited
    }
}

/// Has a segment store that the served flag sets need no outcome of its first dial yet?
fn awaits_stores(snapshot: &Snapshot) -> bool {
    // the public flag set serves the segments of keyless sets, which are among these
    snapshot
        .sets()
        .filter_map(|set| set.segments.as_ref())
        .any(|handle| handle.0.awaiting_first_dial())
}

/// Does a flag that the in-process providers read wait for the first load of its snapshot segments? It only counts:
/// a probe makes no configuration, which is made by the first client that asks for it.
fn awaits_snapshots(state: &AppState, snapshot: &Snapshot) -> bool {
    state.settings.in_process.is_some()
        && {
            let awaited: usize = snapshot.sets().map(|set| set.awaited_snapshots()).sum();
            if awaited > 0
                && !state
                    .settings
                    .snapshot_wait
                    .told
                    .swap(true, Ordering::AcqRel)
            {
                // the count alone, as semaphore writes it
                tracing::info!(
                    snapshotSegments = awaited,
                    "the relay is not ready until the snapshot segments that in-process clients are served are loaded"
                );
            }
            awaited > 0
        }
}

/// The clock of the `latency` of the access log.
#[derive(Clone)]
pub struct AccessClock(pub Arc<dyn Elapsed>);

impl std::fmt::Debug for AccessClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccessClock")
    }
}

impl Default for AccessClock {
    fn default() -> Self {
        Self(Arc::new(Monotonic::start()))
    }
}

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
    /// The configured `evaluation.contextEnrichment` with `evaluation.environment` under `env`: merged into the
    /// attributes of every evaluation context, winning over a request attribute of the same name (Go
    /// `flagdef.NewEnrichedContext`).
    pub context_enrichment: Arc<serde_json::Map<String, serde_json::Value>>,
    /// Where the answers are counted for the usage exporters; none when no exporter is configured.
    pub usage: Option<Arc<UsageLedger>>,
    /// The check that a bulk evaluation behind the relay asks for (`server.configSync`); none: no request waits.
    pub config_check: Option<Arc<dyn ConfigCheck>>,
    /// What `/info` says of the certificate of each TLS listener; empty when no listener serves TLS.
    pub certificates: Arc<CertRegistry>,
    /// What `/info` says of OpenTelemetry; none: the field is left out.
    pub open_telemetry: Option<Arc<OpenTelemetryInfo>>,
    /// What `observability.tracing.spanAttributes` adds to the evaluation spans.
    pub span_entries: Arc<SpanEntries>,
    /// Whether `/readyz` still waits for the segment stores.
    pub store_wait: Arc<StoreWait>,
    /// Whether `/readyz` still waits for the snapshot segments that the flag configuration needs; it is asked only with
    /// [`Self::in_process`].
    pub snapshot_wait: Arc<StoreWait>,
    /// The limits of a request of the data collector (`server.collector`).
    pub collector: collect::CollectLimits,
    /// The bytes that the bodies of the data collector hold, all requests together.
    pub collector_budget: Arc<collect::Budget>,
    /// Where the events of the data collector go; the default has no exporter of events.
    pub events: Arc<EventIntake>,
    /// The cap on open change streams, when the relay serves streams: `/info` shows its counts.
    pub streams: Option<Arc<Limiter>>,
    /// The route of the change stream over SSE, with [`Self::streams`]; none: the route is not there.
    pub sse: Option<sse::SseSettings>,
    /// The routes of the change stream over WebSocket, with [`Self::streams`]; none: they are not served.
    pub ws: Option<ws::WsSettings>,
    /// What bulk answers say of the change stream (`server.streams.sse.publicUrl`); none: nothing is advertised.
    pub event_stream: Option<Arc<sse::Advertised>>,
    /// The connections of each listener; `/info` says those of a listener with a limit
    /// (`server.listeners[].maxConnections`).
    pub connections: ListenerConnections,
    /// What the flag configuration shows of `evaluation.contextEnrichment` (without the environment), and the bounds of
    /// the segments it holds; none: the routes of the in-process providers, the data collector among them, are not
    /// there (`server.inProcessEvaluation`, default off).
    pub in_process: Option<Arc<InProcess>>,
    /// The owner of the builds of the flag change and flag configuration answers, which run beside the requests: the
    /// stop of the relay waits for them.
    pub builds: Builds,
    /// The clock of the `latency` of the access log.
    pub access_clock: AccessClock,
    /// The `OpenAPI` document and its page on the ops port (`server.ops.swagger`); none: not served.
    pub api_docs: Option<ApiDocs>,
}

/// The connections of the listeners, by role.
#[derive(Debug, Clone, Default)]
pub struct ListenerConnections {
    /// The client API listener.
    pub api: Arc<Connections>,
    /// The ops listener.
    pub ops: Arc<Connections>,
}

impl ListenerConnections {
    /// What `/info` says: the listeners that have a limit, so an answer without one is the answer of semaphore.
    fn limited(&self) -> Vec<ConnectionsInfo> {
        [("api", &self.api), ("ops", &self.ops)]
            .into_iter()
            .filter_map(|(name, connections)| {
                Some(ConnectionsInfo {
                    name,
                    open: connections.open(),
                    max: connections.max()?,
                })
            })
            .collect()
    }
}

/// One listener in `connections` of `/info`.
#[derive(Serialize, ToSchema)]
struct ConnectionsInfo {
    name: &'static str,
    open: usize,
    #[schema(value_type = usize, minimum = 1)]
    max: NonZeroUsize,
}

/// The version this binary reports (`--version`, the version header). A release build sets `SEMAFFORE_VERSION` from the
/// tag (without the `v`); every other build reports the workspace version of `Cargo.toml`.
pub const VERSION: &str = match option_env!("SEMAFFORE_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            allow_context_date_time: true,
            version_header: true,
            version: format!("v{VERSION}"),
            disable_semaphore_metadata: false,
            context_enrichment: Arc::default(),
            usage: None,
            config_check: None,
            certificates: Arc::new(CertRegistry::default()),
            open_telemetry: None,
            span_entries: Arc::new(SpanEntries::default()),
            store_wait: Arc::new(StoreWait::off()),
            snapshot_wait: Arc::new(StoreWait::off()),
            collector: collect::CollectLimits::default(),
            collector_budget: Arc::default(),
            events: Arc::new(EventIntake::default()),
            streams: None,
            sse: None,
            ws: None,
            event_stream: None,
            connections: ListenerConnections::default(),
            in_process: None,
            builds: Builds::default(),
            access_clock: AccessClock::default(),
            api_docs: None,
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
const VARY: HeaderValue = HeaderValue::from_static("Authorization, X-API-Key, Origin");
const VARY_ORIGIN: HeaderValue = HeaderValue::from_static("Origin");
const NO_SNIFF: HeaderValue = HeaderValue::from_static("nosniff");
const PRIVATE: HeaderValue = HeaderValue::from_static("private, no-store");
const STREAM_CACHE: HeaderValue = HeaderValue::from_static("private, no-store, no-cache");
const CLOSE: HeaderValue = HeaderValue::from_static("close");
const VERSION_HEADERS: [HeaderName; 2] = [
    HeaderName::from_static("x-semaphore-version"),
    HeaderName::from_static("x-gofeatureflag-version"),
];

/// What the main port reads before the router and on every answer, built once.
struct Shared {
    version: Option<HeaderValue>,
    /// The keys that a request of a keyed route is checked against before it is routed.
    registry: Arc<Registry>,
    /// Set by [`MainService::with_streams`].
    streams: Option<StreamGate>,
    /// The routes of the in-process providers are there (`server.inProcessEvaluation`).
    in_process: bool,
    /// The routes of the change streams are there, over SSE and over a WebSocket.
    sse: bool,
    websocket: bool,
    /// The clock of the `latency` of the access log.
    clock: Arc<dyn Elapsed>,
}

/// Why the main port refuses a request ahead of the router.
enum Refused {
    Evaluation(Refusal),
    Stream(StreamRefusal),
}

/// What the line and the IDs of one request of the main port are made from.
struct Arrival {
    port: Port,
    /// When the request came in, read only with debug on.
    begun: Option<Duration>,
    detailed: bool,
    trace_link: Option<SpanLink>,
}

impl Arrival {
    fn line(&self, request: &Request, shared: &Shared) -> Line {
        let started = self.begun.unwrap_or_else(|| shared.clock.elapsed());
        Line::of(request, started, self.port)
    }
}

/// Write the line of an answer made here, under the IDs of the request.
fn told_in(ids: &tracing::Span, line: Option<&Line>, shared: &Shared, response: &Response) {
    if let Some(line) = line {
        ids.in_scope(|| told(line, shared.clock.as_ref(), response));
    }
}

/// What the main port got from the inner service for one request.
enum Routed<F> {
    /// An answer made here, the inner service is not called: a preflight or a refused key.
    Answered(Response),
    /// The refusal of a stream, made here too.
    Stream(StreamRefusal),
    /// The inner service panicked while it was called.
    Panicked,
    /// The future of the inner service.
    Future(F),
}

const PANIC_BODY: &str = "{\"message\":\"Internal Server Error\"}\n";

/// The answer of a handler that panicked: 500 and the error body of the Go relay (`message` is the status text). The
/// panic is logged once, at error level, with no request data: the payload is not read, because it may quote what the
/// handler held. The panic hook of the relay (`app::log_panics`) logs the place alone, without the message.
fn panic_response() -> Response {
    tracing::error!("a request handler panicked; the request is answered with 500");
    let mut response = (StatusCode::INTERNAL_SERVER_ERROR, PANIC_BODY).into_response();
    response.extensions_mut().insert(Panicked);
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

impl Shared {
    /// Whether the route of this method and path asks for a key. Every evaluation pays this check, so it does not walk
    /// the templates as [`route_template`] does.
    fn is_keyed(&self, method: &Method, path: &str) -> bool {
        match *method {
            Method::POST => {
                is_keyed_path(path)
                    || (self.in_process && (path == COLLECT || path == FLAG_CONFIGURATION))
            }
            Method::GET | Method::HEAD => self.in_process && path == FLAG_CHANGE,
            _ => false,
        }
    }

    /// The key check of a request of a keyed route (the data collector is one), made here, ahead of the router, because a caller without a
    /// key may send any number of these: routing one builds path parameters and clones the route and the state for a
    /// handler that only says no. What an accepted request's check found goes with that request to its handler.
    fn admit(&self, request: &mut Request) -> Result<(), Refused> {
        if !self.is_keyed(request.method(), request.uri().path()) {
            return self.streams.as_ref().map_or(Ok(()), |gate| {
                gate.admit(&self.registry, request).map_err(Refused::Stream)
            });
        }
        let admitted = Admitted::check(&self.registry.peek(), request.headers())
            .map_err(Refused::Evaluation)?;
        request.extensions_mut().insert(admitted);
        Ok(())
    }

    /// The headers of every answer of the main port, put on `response`.
    fn finish(
        &self,
        response: &mut Response,
        cors: &cors::Request,
        health: bool,
        unread_body: bool,
    ) {
        let refused = response.status() == StatusCode::UNAUTHORIZED;
        let headers = response.headers_mut();
        // semaphore `CloseUnreadBody`: a 401 does not read the body, so the connection is closed, not drained
        if refused && unread_body {
            headers.insert(header::CONNECTION, CLOSE);
        }
        // axum adds `Allow` to a wrong-method answer; semaphore answers 404 there and sends none
        headers.remove(header::ALLOW);
        headers.insert(header::X_CONTENT_TYPE_OPTIONS, NO_SNIFF);
        if let Some(version) = &self.version {
            for name in VERSION_HEADERS {
                headers.insert(name, version.clone());
            }
        }
        // `Vary: Origin` is on every answer of the policy, with or without an `Origin` (a cache must not serve the
        // answer made without a grant to a page that sent one); the probes need no key, so they vary on it alone
        if health {
            headers.insert(header::VARY, VARY_ORIGIN);
        } else {
            headers.insert(header::VARY, VARY);
            // semaphore's authentication is always on (`AuthenticationEnabled` of its flag set adapter is true),
            // so no answer of a keyed route may be kept by a shared cache, whatever the flag sets are
            headers.insert(header::CACHE_CONTROL, PRIVATE);
        }
        match cors {
            cors::Request::Simple => cors::grant(headers),
            cors::Request::Preflight(_) => cors::vary_preflight(headers),
            cors::Request::None => {}
        }
        // a stream says `no-cache` too, next to what the port says (semaphore `setSSEHeaders`)
        if self.streams.is_some() && response.extensions().get::<Streamed>().is_some() {
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, STREAM_CACHE);
        }
    }

    fn of(state: &AppState) -> Self {
        let settings = &state.settings;
        Self {
            registry: Arc::clone(&state.registry),
            streams: None,
            in_process: settings.in_process.is_some(),
            // as `router` installs them: a stream without the limiter has no route
            sse: settings.streams.is_some() && settings.sse.is_some(),
            websocket: settings.streams.is_some() && settings.ws.is_some(),
            clock: Arc::clone(&settings.access_clock.0),
            version: settings
                .version_header
                .then(|| HeaderValue::from_str(&settings.version).ok())
                .flatten(),
        }
    }
}

/// The service of the main port: the router inside, the headers of every answer outside it.
///
/// This is a wrapper around the finished router, not a fallback hop and not a `from_fn` layer: axum boxes and clones a
/// service per request on those paths, and this relay does not.
#[derive(Clone)]
pub struct MainService<S> {
    inner: S,
    shared: Arc<Shared>,
}

impl<S> MainService<S> {
    /// Check the stream routes of `gate` ahead of the inner service: the key first, then the cap on open streams.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use axum::Router;
    /// use axum::body::Body;
    /// use axum::extract::Request;
    /// use axum::http::StatusCode;
    /// use axum::routing::get;
    /// use semaffore_core::Monotonic;
    /// use semaffore_core::{Registry, Status};
    /// use semaffore_testhelpers::FixedClock;
    /// use semaffore_http::{AppState, MainService, Settings};
    /// use semaffore_http::StreamGate;
    /// use semaffore_stream::limiter::{Caps, Limiter, Transport, random_jitter};
    /// use tower::ServiceExt as _;
    ///
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// # runtime.block_on(async {
    /// // no flag set is loaded, so no request has an accepted key
    /// let state = AppState {
    ///     registry: Arc::new(Registry::default()),
    ///     status: Arc::new(Status::new()),
    ///     clock: Arc::new(FixedClock::epoch()),
    ///     settings: Arc::new(Settings::default()),
    /// };
    /// let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let gate = StreamGate::new(vec![("/events", Transport::Sse)], limiter);
    /// let routes = Router::new().route("/events", get(|| async { "events" }));
    /// let service = MainService::keyed(routes, &state).with_streams(&state, gate);
    /// let request = Request::get("/events").body(Body::empty()).unwrap();
    /// let response = service.oneshot(request).await.unwrap();
    /// assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    /// # });
    /// ```
    #[must_use]
    pub fn with_streams(self, state: &AppState, gate: StreamGate) -> Self {
        Self {
            inner: self.inner,
            shared: Arc::new(Shared {
                streams: Some(gate),
                ..Shared::of(state)
            }),
        }
    }

    /// Wrap `inner` with the headers of the main port and its panic catch; a request of a keyed route with no accepted
    /// key of `state` is refused before it reaches `inner`. [`router`] uses it.
    #[must_use]
    pub fn keyed(inner: S, state: &AppState) -> Self {
        Self {
            inner,
            shared: Arc::new(Shared::of(state)),
        }
    }
}

/// The line of a routed request: written with the answer, or, when the request is dropped with no answer (the client
/// went away), at the debug level.
struct Pending<C: Clocked> {
    line: Option<Line>,
    held: C,
}

/// What a [`Pending`] line reads the clock from. A request of the main port holds the server's shared state already: a
/// count of the clock of its own would be a second write of every request to memory that all requests share.
trait Clocked {
    fn clock(&self) -> &dyn Elapsed;
}

impl Clocked for Arc<Shared> {
    fn clock(&self) -> &dyn Elapsed {
        self.clock.as_ref()
    }
}

impl Clocked for Arc<dyn Elapsed> {
    fn clock(&self) -> &dyn Elapsed {
        self.as_ref()
    }
}

impl<C: Clocked> Drop for Pending<C> {
    fn drop(&mut self) {
        if let Some(line) = self.line.take() {
            line.write(self.held.clock().elapsed(), Line::CLIENT_CLOSED, 0, None);
        }
    }
}

/// Write the access log line of an answer.
fn told(line: &Line, clock: &dyn Elapsed, response: &Response) {
    let status = response.status();
    // below 400 the line is of the debug level: with that off, nothing is read for a line that is not written
    if status.as_u16() < 400 && !Line::detailed() {
        return;
    }
    let error = if response.extensions().get::<Panicked>().is_some() {
        Some("panic recovered")
    } else {
        class_of(status)
    };
    let size = response.body().size_hint().exact().unwrap_or(0);
    line.write(clock.elapsed(), status.as_u16(), size, error);
}

/// Whether an HTTP/1 request announces a body. HTTP/2 has no `Connection` header: its stream is reset.
fn has_body(request: &Request) -> bool {
    let headers = request.headers();
    request.version() < Version::HTTP_2
        && (headers.contains_key(header::TRANSFER_ENCODING)
            || headers
                .get(header::CONTENT_LENGTH)
                .is_some_and(|length| length.as_bytes() != b"0"))
}

impl<S> MainService<S>
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    /// Ask whether `request` is admitted and hand it to the inner service when it is. `line` and `traced` are written
    /// ahead of the inner call, so that they stay when it panics.
    fn route(
        &mut self,
        mut request: Request,
        arrival: &Arrival,
        line: &mut Option<Line>,
        traced: &mut Option<tracing::Span>,
    ) -> Routed<S::Future> {
        match self.shared.admit(&mut request) {
            Ok(()) => {
                *line = Some(arrival.line(&request, &self.shared));
                let id_span = traced.insert(ids_span(arrival.trace_link));
                Routed::Future(id_span.in_scope(|| self.inner.call(request)))
            }
            Err(Refused::Evaluation(refusal)) => {
                let response = Refusal::response(refusal);
                if arrival.detailed || response.status() != StatusCode::UNAUTHORIZED {
                    *line = Some(arrival.line(&request, &self.shared));
                }
                Routed::Answered(response)
            }
            Err(Refused::Stream(refusal)) => {
                *line = Some(arrival.line(&request, &self.shared));
                Routed::Stream(refusal)
            }
        }
    }
}

impl<S> Service<Request> for MainService<S>
where
    S: Service<Request, Response = Response, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    /// An answer made here is ready at once and nothing is boxed for it; a routed request is boxed.
    type Future = Either<
        Ready<Result<Response, Infallible>>,
        Pin<Box<dyn Future<Output = Result<Response, Infallible>> + Send>>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request) -> Self::Future {
        // before anything that decides on the path: the key check, the headers and the router
        rewrite(&mut request);
        let health = HEALTH_PATHS.contains(&request.uri().path());
        // CORS (semaphore `browserPolicy`): a request without `Origin` costs one header lookup and nothing else
        let cors = cors::of(request.headers(), request.method());
        // read before the request moves into the router
        let unread_body = has_body(&request);
        // with debug off a refused key writes no line, so nothing is read or built for one ahead of the check
        let detailed = Line::detailed();
        let begun = detailed.then(|| self.shared.clock.elapsed());
        let mut line = None;
        // the IDs of the lines of this request, when it is traced: made only once it is known to write one, so that a
        // refused key builds no span
        let trace_link = request.extensions().get::<Trace>().and_then(Trace::link);
        let mut traced = None;
        let port = Port::Main {
            configuration: self.shared.in_process,
            sse: self.shared.sse,
            websocket: self.shared.websocket,
        };
        let arrival = Arrival {
            port,
            begun,
            detailed,
            trace_link,
        };
        // the panic catch of the main port (semaphore's recovery middleware): a handler that panics, while it is called or
        // while its future runs, becomes a 500 under the headers below and the process keeps serving
        let routed = match &cors {
            cors::Request::Preflight(answer) => {
                let response = answer.respond();
                // every line of a preflight is a debug line, so none is built with debug off
                if detailed {
                    line = Some(arrival.line(&request, &self.shared).of_preflight());
                }
                Routed::Answered(response)
            }
            cors::Request::None | cors::Request::Simple => {
                std::panic::catch_unwind(AssertUnwindSafe(|| {
                    self.route(request, &arrival, &mut line, &mut traced)
                }))
                .map_err(semaffore_core::discard_panic)
                .unwrap_or(Routed::Panicked)
            }
        };
        let shared = &self.shared;
        // every line logged while the request runs, is answered or is dropped carries the IDs
        let written = line.is_some() || matches!(routed, Routed::Panicked | Routed::Future(_));
        let ids = traced
            .or_else(|| written.then(|| ids_span(arrival.trace_link)))
            .unwrap_or_else(tracing::Span::none);
        let future = match routed {
            Routed::Answered(mut response) => {
                self.shared
                    .finish(&mut response, &cors, health, unread_body);
                told_in(&ids, line.as_ref(), shared, &response);
                return Either::Left(ready(Ok(response)));
            }
            Routed::Stream(refusal) => {
                let mut response = refusal.respond();
                self.shared
                    .finish(&mut response, &cors, health, unread_body);
                refusal.after(&mut response);
                told_in(&ids, line.as_ref(), shared, &response);
                return Either::Left(ready(Ok(response)));
            }
            Routed::Panicked => None,
            Routed::Future(future) => Some(future),
        };
        let mut pending = Pending {
            line,
            held: Arc::clone(shared),
        };
        let answered = async move {
            let mut response = match future {
                Some(future) => match AssertUnwindSafe(future).catch_unwind().await {
                    Ok(Ok(response)) => response,
                    Ok(Err(never)) => match never {},
                    Err(payload) => panicked(payload),
                },
                None => panic_response(),
            };
            pending
                .held
                .finish(&mut response, &cors, health, unread_body);
            if let Some(line) = pending.line.take() {
                told(&line, pending.held.clock(), &response);
            }
            Ok(response)
        };
        Either::Right(Box::pin(answered.instrument(ids)))
    }
}

#[derive(Serialize, ToSchema)]
struct Initialized {
    initialized: bool,
}

#[derive(Serialize, ToSchema)]
struct Live {
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    live: bool,
}

#[derive(Serialize, ToSchema)]
struct ProbeBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
    #[serde(rename = "ready")]
    ok: bool,
}

fn probe(status: StatusCode, body: &impl Serialize) -> Response {
    // Go `writeProbe` writes the encoder output as it is: no newline, fields in declaration order.
    let bytes = serde_json::to_vec(body).unwrap_or_default();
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

/// Whether the relay is up.
#[utoipa::path(get, path = "/health", responses((status = 200, description = "Up", body = Initialized)))]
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

/// The liveness probe.
#[utoipa::path(get, path = "/livez", responses(
    (status = 200, description = "Alive", body = Live),
    (status = 503, description = "Not alive", body = Live),
))]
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

/// The readiness probe.
#[utoipa::path(get, path = "/readyz", responses(
    (status = 200, description = "Ready", body = ProbeBody),
    (status = 503, description = "Not ready", body = ProbeBody),
))]
async fn readyz(State(state): State<AppState>) -> Response {
    let snapshot = state.registry.load();
    let (stores, snapshots) = (&state.settings.store_wait, &state.settings.snapshot_wait);
    let readiness = match state.status.readiness() {
        Readiness::Ready(_) if stores.holds(|| awaits_stores(&snapshot)) => {
            Readiness::NotReady("waiting-for-segment-stores")
        }
        Readiness::Ready(_) if snapshots.holds(|| awaits_snapshots(&state, &snapshot)) => {
            Readiness::NotReady("waiting-for-snapshot-segments")
        }
        other @ (Readiness::Ready(_) | Readiness::NotReady(_)) => other,
    };
    match readiness {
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

/// The startup probe.
#[utoipa::path(get, path = "/startupz", responses(
    (status = 200, description = "Started", body = ProbeBody),
    (status = 503, description = "Starting", body = ProbeBody),
))]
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

async fn fallback(method: Method) -> Response {
    // semaphore sends a 404 to a HEAD request with no `Content-Type` and no body
    if method == Method::HEAD {
        return StatusCode::NOT_FOUND.into_response();
    }
    not_found()
}

/// The route template of the bulk evaluation.
pub const EVALUATE_BULK: &str = "/ofrep/v1/evaluate/flags";
/// The route of the hashes that tell a client that a flag changed.
pub const FLAG_CHANGE: &str = "/v1/flag/change";
/// The route of the flag configuration, which the in-process providers read.
pub const FLAG_CONFIGURATION: &str = "/v1/flag/configuration";

/// Whether `path` is one of [`EVALUATE_BULK`], [`EVALUATE_ONE`] and [`COLLECT`], as the router matches them. Every
/// evaluation pays this check, so it does not walk the templates as [`route_template`] does.
fn is_keyed_path(path: &str) -> bool {
    path.strip_prefix(EVALUATE_BULK).is_some_and(|rest| {
        rest.is_empty()
            || rest
                .strip_prefix('/')
                .is_some_and(|key| !key.is_empty() && !key.contains('/'))
    })
}

/// A route of the main port.
///
/// [`router`] serves the routes of [`MainRoute::ALL`] and no other; those of the in-process providers
/// ([`MainRoute::Collect`], [`MainRoute::FlagChange`], [`MainRoute::FlagConfiguration`]) only when
/// [`Settings::in_process`] is set.
///
/// ```
/// use semaffore_http::{EVALUATE_BULK, MainRoute};
///
/// assert_eq!(MainRoute::EvaluateBulk.path(), EVALUATE_BULK);
/// assert!(MainRoute::ALL.contains(&MainRoute::EvaluateBulk));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MainRoute {
    /// The evaluation of one flag.
    EvaluateOne,
    /// The evaluation of the flags of a flag set.
    EvaluateBulk,
    /// The data collector.
    Collect,
    /// The hashes of the flags.
    FlagChange,
    /// The flags in full, for the in-process providers.
    FlagConfiguration,
    /// The health answer.
    Health,
    /// The liveness probe.
    Livez,
    /// The readiness probe.
    Readyz,
    /// The startup probe.
    Startupz,
}

impl MainRoute {
    /// Every route of the main port.
    pub const ALL: [Self; 9] = [
        Self::EvaluateOne,
        Self::EvaluateBulk,
        Self::Collect,
        Self::FlagChange,
        Self::FlagConfiguration,
        Self::Health,
        Self::Livez,
        Self::Readyz,
        Self::Startupz,
    ];

    /// The path the router matches. A caller names the routes of the main port with it: in the rules of a proxy, or for
    /// a layer of its own on some of them.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_http::MainRoute;
    ///
    /// assert_eq!(MainRoute::Livez.path(), "/livez");
    /// ```
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::EvaluateOne => EVALUATE_ONE,
            Self::EvaluateBulk => EVALUATE_BULK,
            Self::Collect => COLLECT,
            Self::FlagChange => FLAG_CHANGE,
            Self::FlagConfiguration => FLAG_CONFIGURATION,
            Self::Health => "/health",
            Self::Livez => "/livez",
            Self::Readyz => "/readyz",
            Self::Startupz => "/startupz",
        }
    }

    /// Is it a GO Feature Flag route of the providers that evaluate in process, not one of OFREP or a probe?
    const fn is_in_process(self) -> bool {
        matches!(
            self,
            Self::Collect | Self::FlagChange | Self::FlagConfiguration
        )
    }

    /// [`route_template`] of a path as it arrived, for a layer that runs ahead of the rewrite.
    pub(crate) fn template_as_sent(method: &Method, path: &str) -> Option<&'static str> {
        route_template(method, &plain_segments(&clean_path(path)))
    }

    /// The handler of the route, with what the `OpenAPI` document says of it.
    fn handler(self) -> UtoipaMethodRouter<AppState> {
        match self {
            Self::EvaluateOne => routes!(ofrep::evaluate_one),
            Self::EvaluateBulk => routes!(ofrep::evaluate_bulk),
            Self::Collect => Self::collect_route(),
            Self::FlagChange => Self::flag_change_route(),
            Self::FlagConfiguration => Self::flag_configuration_route(),
            Self::Health => routes!(health),
            Self::Livez => routes!(livez),
            Self::Readyz => routes!(readyz),
            Self::Startupz => routes!(startupz),
        }
    }
}

/// The route template that answers a method and a path (none: the fallback answers).
#[must_use]
pub fn route_template(method: &Method, path: &str) -> Option<&'static str> {
    let matches = |template: &str| {
        let mut want = template.split('/');
        let mut have = path.split('/');
        loop {
            match (want.next(), have.next()) {
                (None, None) => return true,
                (Some(w), Some(h)) if w.starts_with('{') => {
                    if h.is_empty() {
                        return false;
                    }
                }
                (Some(w), Some(h)) if w == h => {}
                _ => return false,
            }
        }
    };
    [EVALUATE_ONE, EVALUATE_BULK, COLLECT]
        .into_iter()
        .find(|template| method == Method::POST && matches(template))
        .or_else(|| match (method, path) {
            (&Method::GET | &Method::HEAD, FLAG_CHANGE) => Some(FLAG_CHANGE),
            (&Method::POST, FLAG_CONFIGURATION) => Some(FLAG_CONFIGURATION),
            (&Method::GET | &Method::HEAD, _) => [sse::SSE_PATH, ws::WS_PATH]
                .into_iter()
                .find(|stream| *stream == path),
            _ => None,
        })
}

/// The routes of the main port in one configuration, and what the `OpenAPI` document says of them: a route is added with
/// its `#[utoipa::path]` alone.
///
/// # Examples
///
/// ```
/// let (_router, document) = semaffore_http::main_api(true, false, false);
///
/// assert!(document.paths.paths.contains_key("/v1/flag/configuration"));
/// assert!(!document.paths.paths.contains_key("/stream/v1/sse/flag/change"));
/// ```
pub fn main_api(
    in_process: bool,
    sse: bool,
    websocket: bool,
) -> (Router<AppState>, utoipa::openapi::OpenApi) {
    let streams = [
        sse.then(MainRoute::sse_route),
        websocket.then(MainRoute::websocket_route),
    ];
    MainRoute::ALL
        .into_iter()
        .filter(|route| in_process || !route.is_in_process())
        .map(MainRoute::handler)
        .chain(streams.into_iter().flatten())
        .fold(OpenApiRouter::new(), |api, (schemas, paths, route)| {
            api.routes((schemas, paths, route.fallback(fallback)))
        })
        .split_for_parts()
}

/// The document of the ops port: its own routes, and the routes of the main port as `settings` turns them on.
///
/// # Examples
///
/// ```
/// use semaffore_http::{Settings, api_document};
///
/// let document = api_document(&Settings::default());
///
/// assert!(document.paths.paths.contains_key("/info"));
/// assert!(document.paths.paths.contains_key("/ofrep/v1/evaluate/flags"));
/// ```
#[must_use]
pub fn api_document(settings: &Settings) -> utoipa::openapi::OpenApi {
    let mut document = ops_api(&settings.version).1;
    let streams = settings.streams.is_some();
    let client = main_api(
        settings.in_process.is_some(),
        streams && settings.sse.is_some(),
        streams && settings.ws.is_some(),
    )
    .1;
    let docs = settings.api_docs.clone().unwrap_or_default();
    docs.add_client_routes(&mut document, client);
    document
}

/// The service of the main port.
pub fn router(state: AppState) -> MainService<Router> {
    if let Some(ledger) = &state.settings.usage {
        state.registry.count_into(Arc::clone(ledger));
    }
    let keys = state.clone();
    let settings = &state.settings;
    let limiter = settings.streams.clone();
    let sse = settings.sse.clone().filter(|_| limiter.is_some());
    let ws = settings.ws.clone().filter(|_| limiter.is_some());
    let in_process = state.settings.in_process.is_some();
    let (routes, _) = main_api(in_process, sse.is_some(), ws.is_some());
    // a stream that is off has no route, and the gate does not know its path
    let mut streams = Vec::new();
    let debug = ws
        .as_ref()
        .map(|ws| ws.debug)
        .or_else(|| sse.as_ref().map(|sse| sse.debug))
        .unwrap_or_default();
    if sse.is_some() {
        streams.push((sse::SSE_PATH, Transport::Sse));
    }
    if ws.is_some() {
        streams.push((ws::WS_PATH, Transport::WebSocket));
    }
    let service = MainService::keyed(routes.fallback(fallback).with_state(state), &keys);
    match limiter.filter(|_| !streams.is_empty()) {
        Some(limiter) => {
            let gate = StreamGate::new(streams, limiter);
            service.with_streams(&keys, gate.with_debug(debug))
        }
        None => service,
    }
}

const REFUSED_CROSS_SITE: &str = "{\"message\":\"Cross-site requests are refused: open this address directly in the browser (not from a link of another site) or call it with curl\"}\n";

/// Refuses a request that the browser marks as sent by a page of another site (semaphore `RefuseCrossSite`).
async fn refuse_cross_site(request: Request, next: Next) -> Response {
    let cross = request
        .headers()
        .get_all("sec-fetch-site")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|line| line.split(','))
        .any(|item| item.trim().eq_ignore_ascii_case("cross-site"));
    if cross {
        let mut response = (StatusCode::FORBIDDEN, REFUSED_CROSS_SITE).into_response();
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        return response;
    }
    next.run(request).await
}

/// The answer for a caught panic.
fn panicked(payload: Box<dyn std::any::Any + Send>) -> Response {
    semaffore_core::discard_panic(payload);
    panic_response()
}

/// The panic catch of the ops port, as on the main port: a handler that panics is answered with 500 and the process keeps
/// serving.
async fn ops_panic_catch(request: Request, next: Next) -> Response {
    AssertUnwindSafe(next.run(request))
        .catch_unwind()
        .await
        .unwrap_or_else(panicked)
}

/// Version and `nosniff` headers of the ops port (no CORS, no `Vary`: the ops routes need no key).
async fn ops_headers_layer(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    // axum adds `Allow` to a wrong-method answer; semaphore answers 404 there and sends none
    headers.remove(header::ALLOW);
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
    response
}

/// What `/info` says: semaphore `model.InfoResponse`. `cacheRefresh`, `flagsets`, `config`, `openTelemetry` and
/// `listeners`; and, of this relay alone, the counts of the change streams, `connections` and `modes`.
#[derive(Serialize, ToSchema)]
struct Info<'a> {
    #[serde(rename = "cacheRefresh")]
    cache_refresh: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    flagsets: BTreeMap<String, String>,
    /// Not in semaphore: the content digest of each flag set served, the same on every relay that serves the same
    /// content.
    #[serde(rename = "flagsetDigests", skip_serializing_if = "BTreeMap::is_empty")]
    flagset_digests: BTreeMap<String, String>,
    config: ConfigInfo,
    #[serde(rename = "openTelemetry", skip_serializing_if = "Option::is_none")]
    open_telemetry: Option<&'a OpenTelemetryInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    listeners: Vec<ListenerInfo>,
    /// Not in semaphore, whose stream counts are in its Prometheus metrics alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    streams: Option<StreamInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    connections: Vec<ConnectionsInfo>,
    /// Not in semaphore: the rules that failed or were costly. Left out while there is none.
    #[serde(skip_serializing_if = "Option::is_none")]
    rules: Option<RulesInfo>,
    /// Not in semaphore: which optional groups of routes of the main port are served.
    modes: ModesInfo,
    /// Not in semaphore: what was published, so an operator sees that a pass with nothing changed publishes nothing.
    publications: PublicationsInfo,
}

/// The modes that are on; OFREP, the health and the probes are served whatever these say.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct ModesInfo {
    in_process_evaluation: bool,
    streams: StreamModes,
}

/// The two change streams, in the shape of `server.streams`.
#[derive(Serialize, ToSchema)]
struct StreamModes {
    sse: StreamMode,
    websocket: StreamMode,
}

#[derive(Serialize, ToSchema)]
struct StreamMode {
    enabled: bool,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct PublicationsInfo {
    snapshots: u64,
    sets_rebuilt: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct RulesInfo {
    failures: u64,
    over_budget: u64,
    most_steps: u64,
    most_nodes: u64,
}

fn rules_info(stats: RuleStats) -> Option<RulesInfo> {
    (stats != RuleStats::default()).then_some(RulesInfo {
        failures: stats.failures,
        over_budget: stats.over_budget,
        most_steps: stats.most_steps,
        most_nodes: stats.most_nodes,
    })
}

/// The zero time semaphore sends for `cacheRefresh` when no flag set has loaded.
const NEVER: &str = "0001-01-01T00:00:00Z";

/// What the relay has loaded and how it runs.
// unlike the probes it sends no `Cache-Control`, as semaphore does not
#[utoipa::path(get, path = "/info", responses((status = 200, description = "What the relay serves", body = Info)))]
async fn info(State(state): State<AppState>) -> Response {
    let snapshot = state.registry.load();
    let publications = state.registry.publications();
    let modified = snapshot.modified();
    let body = Info {
        cache_refresh: modified
            .values()
            .max()
            .map_or_else(|| NEVER.to_owned(), ToString::to_string),
        flagsets: modified
            .iter()
            .map(|(name, at)| (name.clone(), at.to_string()))
            .collect(),
        flagset_digests: snapshot
            .sets()
            .map(|set| (set.name.clone(), set.content_digest()))
            .collect(),
        config: config_info(&state.status, &snapshot, state.clock.now()),
        open_telemetry: state.settings.open_telemetry.as_deref(),
        listeners: state.settings.certificates.snapshot(),
        streams: state.settings.streams.as_deref().map(|limiter| {
            let sse = state.settings.sse.as_ref();
            let ws = state.settings.ws.as_ref();
            StreamInfo::of(
                limiter,
                sse.map(|sse| &*sse.hub),
                ws.map(|ws| &*ws.broadcaster),
            )
        }),
        connections: state.settings.connections.limited(),
        rules: rules_info(state.registry.rule_failure_log().stats()),
        modes: ModesInfo {
            in_process_evaluation: state.settings.in_process.is_some(),
            streams: StreamModes {
                sse: StreamMode {
                    enabled: state.settings.streams.is_some() && state.settings.sse.is_some(),
                },
                websocket: StreamMode {
                    enabled: state.settings.streams.is_some() && state.settings.ws.is_some(),
                },
            },
        },
        publications: PublicationsInfo {
            snapshots: publications.snapshots,
            sets_rebuilt: publications.sets_rebuilt,
        },
    };
    let mut bytes = serde_json::to_vec(&body).unwrap_or_default();
    bytes.push(b'\n');
    let mut response = (StatusCode::OK, bytes).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// The routes of the ops port and the `OpenAPI` document of them: a route is added with its `#[utoipa::path]` alone, so
/// that the document lists what is served.
///
/// # Examples
///
/// ```
/// let (_router, document) = semaffore_http::ops_api("v1");
///
/// assert_eq!(document.info.version, "v1");
/// assert!(!document.paths.paths.contains_key("/ofrep/v1/evaluate/flags"));
/// ```
pub fn ops_api(version: &str) -> (Router<AppState>, utoipa::openapi::OpenApi) {
    let (schemas, paths, route) = routes!(info);
    let mut api = OpenApiRouter::new().routes((schemas, paths, route.fallback(fallback)));
    for (schemas, paths, route) in [
        routes!(health),
        routes!(livez),
        routes!(readyz),
        routes!(startupz),
    ] {
        api = api.routes((schemas, paths, route.fallback(fallback)));
    }
    let (routes, mut document) = api.split_for_parts();
    document.info = InfoBuilder::new()
        .title("Semaffore relay proxy endpoints")
        .version(version)
        .license(Some(LicenseBuilder::new().name("MIT").build()))
        .build();
    (routes, document)
}

/// The router of the ops port: the probes, `/info` and, with [`Settings::api_docs`], the `OpenAPI` document and its page;
/// no key, no CORS, cross-site requests refused.
pub fn ops_router(state: AppState) -> Router {
    let mut inner = ops_api(&state.settings.version).0;
    if let Some(api_docs) = &state.settings.api_docs {
        for (path, route) in api_docs.routes(&api_document(&state.settings)) {
            inner = inner.route(path, route.fallback(fallback));
        }
    }
    let inner = inner
        .fallback(fallback)
        .layer(middleware::from_fn(refuse_cross_site))
        .with_state(state.clone());
    ops_service(inner, state)
}

/// The access log of the ops listener, the same as the one of the main port.
async fn ops_access_layer(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    // before the line and before the router of the routes, which both see the cleaned path
    rewrite(&mut request);
    let clock = Arc::clone(&state.settings.access_clock.0);
    let port = Port::Ops {
        docs: state.settings.api_docs.is_some(),
    };
    let line = Line::of(&request, clock.elapsed(), port);
    let mut pending = Pending {
        line: Some(line),
        held: clock,
    };
    let response = next.run(request).await;
    if let Some(line) = pending.line.take() {
        told(&line, pending.held.clock(), &response);
    }
    response
}

/// `routes` under the headers and the panic catch of the ops port. [`ops_router`] uses it; a test may wrap routes of
/// its own.
pub fn ops_service(routes: Router, state: AppState) -> Router {
    Router::new()
        .fallback_service(routes)
        .layer(middleware::from_fn(ops_panic_catch))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            ops_headers_layer,
        ))
        .layer(middleware::from_fn_with_state(state, ops_access_layer))
}

impl AppState {
    /// Whether the main port has the route of `template`: the access log and the server span name no route of a request
    /// for one that is off.
    pub(crate) fn is_installed(
        template: &str,
        in_process: bool,
        sse: bool,
        websocket: bool,
    ) -> bool {
        match template {
            COLLECT | FLAG_CHANGE | FLAG_CONFIGURATION => in_process,
            sse::SSE_PATH => sse,
            ws::WS_PATH => websocket,
            _ => true,
        }
    }
}

/// The class of the error of an answer with that status: a fixed text, never the text of the failure.
#[must_use]
fn class_of(status: StatusCode) -> Option<&'static str> {
    // semaphore records no error for a refused key (`helper.WriteRefusal`), so its line has none
    let failed = status.is_client_error() || status.is_server_error();
    (failed && status != StatusCode::UNAUTHORIZED)
        .then(|| status.canonical_reason().unwrap_or("request failed"))
}

/// Whether a byte means the same in a path whether it is written as it is or as an escape (RFC 3986, unreserved).
const fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

/// The path with each segment that only escapes unreserved bytes written plainly, so that `/%68ealth` is the route
/// `/health`: the Go router compares the decoded segments. Every other segment stays as it came, for its handler to
/// decode.
fn plain_segments(path: &str) -> Cow<'_, str> {
    if !path.contains('%') {
        return Cow::Borrowed(path);
    }
    let segments: Vec<Cow<'_, str>> = path
        .split('/')
        .map(|segment| match percent_decode_str(segment).decode_utf8() {
            Ok(plain) if plain.bytes().all(is_unreserved) => plain,
            Ok(_) | Err(_) => Cow::Borrowed(segment),
        })
        .collect();
    let plain = segments.join("/");
    if plain == path {
        Cow::Borrowed(path)
    } else {
        Cow::Owned(plain)
    }
}

/// Give the request the cleaned path, the query as it was, so that everything behind sees one path.
fn rewrite(request: &mut Request) {
    if request.method() == Method::CONNECT {
        return;
    }
    let path = request.uri().path();
    let cleaned = clean_path(path);
    let plain = plain_segments(&cleaned);
    // nearly every request: nothing is built
    if plain == path {
        return;
    }
    let mut target = plain.into_owned();
    if let Some(query) = request.uri().query() {
        target.push('?');
        target.push_str(query);
    }
    // the segments are the ones of a parsed path, so it parses again
    let Ok(path_and_query) = PathAndQuery::try_from(target) else {
        return;
    };
    let mut parts = request.uri().clone().into_parts();
    parts.path_and_query = Some(path_and_query);
    if let Ok(uri) = Uri::from_parts(parts) {
        *request.uri_mut() = uri;
    }
}

/// The 404 answer of a path that is no route.
#[must_use]
fn not_found() -> Response {
    json_body(
        StatusCode::NOT_FOUND,
        &Message {
            message: "Not Found",
        },
    )
}
