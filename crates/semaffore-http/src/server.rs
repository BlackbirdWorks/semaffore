//! The HTTP server of the main port: the OFREP routes, the health and the probes, and the headers every answer carries.

mod routes;
use crate::sse::Streamed;
pub use routes::EVALUATE_BULK;
pub use routes::FLAG_CHANGE;
pub use routes::FLAG_CONFIGURATION;
pub use routes::MainRoute;
pub use routes::api_document;
use routes::fallback;
use routes::is_keyed_path;
pub use routes::main_api;
pub use routes::ops_api;
use routes::ops_headers_layer;
use routes::ops_panic_catch;
use routes::panicked;
use routes::refuse_cross_site;
pub use routes::route_template;
pub use routes::router;
use semaffore_core::Snapshot;
use std::sync::atomic::Ordering;

mod from_bootstrap;
mod settings;
pub use from_bootstrap::SettingsError;
pub use settings::AccessClock;
pub use settings::ListenerConnections;
pub use settings::Settings;
pub use settings::StoreWait;
pub use settings::VERSION;

mod cors;

use crate::{Admitted, Message, Panicked, StreamRefusal, cleanpath::clean_path, json_body};
use axum::http::Uri;
use axum::http::uri::PathAndQuery;
use percent_encoding::percent_decode_str;
use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::HttpBody as _;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Version, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use semaffore_eval::Clock;
use serde::Serialize;
use tower_service::Service;
use utoipa::ToSchema;

use crate::{
    access::{Line, Port},
    auth::Refusal,
    collect::COLLECT,
    sse,
    streams::StreamGate,
    ws,
};
use semaffore_core::{Elapsed, Registry, SpanLink, Status, Trace, ids_span};

/// Default largest request body of an evaluation (semaphore `helper.DefaultEvaluationMaxBodyBytes`).
const DEFAULT_MAX_BODY_BYTES: u64 = 64 * 1024;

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
        if let Some(line) = self.line.take()
            && Line::detailed()
        {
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

struct FinishState {
    pending: Pending<Arc<Shared>>,
    cors: cors::Request,
    health: bool,
    unread_body: bool,
}

impl FinishState {
    fn finish(mut self, mut response: Response) -> Response {
        let Self {
            pending,
            cors,
            health,
            unread_body,
        } = &mut self;
        pending
            .held
            .finish(&mut response, cors, *health, *unread_body);
        if let Some(line) = pending.line.take() {
            told(&line, pending.held.clock(), &response);
        }
        response
    }
}

pin_project_lite::pin_project! {
    #[project = MainFutureInnerProj]
    enum MainFutureInner<F> {
        Ready {
            response: Option<Response>,
        },
        Running {
            #[pin]
            future: F,
            state: Option<FinishState>,
        },
    }
}

pin_project_lite::pin_project! {
    /// Concrete unboxed future of [`MainService`]: avoids allocating a `Box` per request.
    pub struct MainFuture<F> {
        #[pin]
        inner: MainFutureInner<F>,
        // the span of the IDs of a traced request that reached the inner service
        ids: Option<tracing::Span>,
    }

    impl<F> PinnedDrop for MainFuture<F> {
        // a client that went away drops the request: what is logged from here, its line included, carries the IDs
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            let _entered = this.ids.as_ref().map(tracing::Span::enter);
            this.inner.set(MainFutureInner::Ready { response: None });
        }
    }
}

impl<F> MainFuture<F> {
    const fn ready(response: Response) -> Self {
        Self {
            inner: MainFutureInner::Ready {
                response: Some(response),
            },
            ids: None,
        }
    }

    const fn running(future: F, state: FinishState, ids: Option<tracing::Span>) -> Self {
        Self {
            inner: MainFutureInner::Running {
                future,
                state: Some(state),
            },
            ids,
        }
    }
}

impl<F> Future for MainFuture<F>
where
    F: Future<Output = Result<Response, Infallible>>,
{
    type Output = Result<Response, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        // every line logged while the request runs or is answered carries the IDs, the one of a panic included
        let _entered = this.ids.as_ref().map(tracing::Span::enter);
        match this.inner.project() {
            MainFutureInnerProj::Ready { response } => {
                Poll::Ready(Ok(response.take().unwrap_or_else(panic_response)))
            }
            MainFutureInnerProj::Running { future, state } => poll_running(future, state, cx),
        }
    }
}

fn poll_running<F>(
    future: Pin<&mut F>,
    state: &mut Option<FinishState>,
    cx: &mut Context<'_>,
) -> Poll<Result<Response, Infallible>>
where
    F: Future<Output = Result<Response, Infallible>>,
{
    let polled = std::panic::catch_unwind(AssertUnwindSafe(|| future.poll(cx)));
    let response = match polled {
        Ok(Poll::Pending) => return Poll::Pending,
        Ok(Poll::Ready(Ok(response))) => response,
        Ok(Poll::Ready(Err(never))) => match never {},
        Err(payload) => panicked(payload),
    };
    let response = match state.take() {
        Some(finish) => finish.finish(response),
        None => response,
    };
    Poll::Ready(Ok(response))
}

fn finish_immediate(
    shared: &Shared,
    ids: Option<&tracing::Span>,
    line: Option<&Line>,
    mut response: Response,
    (cors, health, unread_body): (&cors::Request, bool, bool),
) -> Response {
    shared.finish(&mut response, cors, health, unread_body);
    match ids {
        Some(span) => told_in(span, line, shared, &response),
        None => {
            if let Some(line) = line {
                told(line, shared.clock.as_ref(), &response);
            }
        }
    }
    response
}

impl<S> Service<Request> for MainService<S>
where
    S: Service<Request, Response = Response, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    /// Concrete unboxed future: zero heap allocation per request.
    type Future = MainFuture<S::Future>;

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
        let written = line.is_some() || matches!(routed, Routed::Panicked | Routed::Future(_));
        let ids = traced.filter(|span| !span.is_none()).or_else(|| {
            written
                .then(|| arrival.trace_link.map(|link| ids_span(Some(link))))
                .flatten()
        });
        let meta = (&cors, health, unread_body);
        let future = match routed {
            Routed::Answered(response) => {
                return MainFuture::ready(finish_immediate(
                    shared,
                    ids.as_ref(),
                    line.as_ref(),
                    response,
                    meta,
                ));
            }
            Routed::Stream(refusal) => {
                let mut response = refusal.respond();
                shared.finish(&mut response, &cors, health, unread_body);
                refusal.after(&mut response);
                if let Some(span) = &ids {
                    told_in(span, line.as_ref(), shared, &response);
                } else if let Some(line) = line.as_ref() {
                    told(line, shared.clock.as_ref(), &response);
                }
                return MainFuture::ready(response);
            }
            Routed::Panicked => {
                let response = ids
                    .as_ref()
                    .map_or_else(panic_response, |span| span.in_scope(panic_response));
                return MainFuture::ready(finish_immediate(
                    shared,
                    ids.as_ref(),
                    line.as_ref(),
                    response,
                    meta,
                ));
            }
            Routed::Future(future) => future,
        };
        MainFuture::running(
            future,
            FinishState {
                pending: Pending {
                    line,
                    held: Arc::clone(shared),
                },
                cors,
                health,
                unread_body,
            },
            ids,
        )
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
    if matches!(cleaned, Cow::Borrowed(_)) && !path.as_bytes().contains(&b'%') {
        return;
    }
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
