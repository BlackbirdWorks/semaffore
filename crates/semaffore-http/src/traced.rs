//! The server span of the main port (Go `apiChain` with `tracing.Handler`, outermost, and the filter that leaves the
//! health and probe paths and `observability.tracing.skipPaths` out).
//!
//! This is a wrapper that the wiring puts around the main service only when a tracer is configured: with no tracer the
//! relay serves the bare service and no code of this module runs.

use crate::{OverTls, Panicked, server::AppState};
use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use pin_project_lite::pin_project;

use crate::server::MainRoute;
use axum::body::{Body, HttpBody};
use axum::extract::{ConnectInfo, Request};
use axum::http::{Version, header};
use axum::response::Response;
use hyper::body::{Bytes, Frame, SizeHint};
use percent_encoding::percent_decode_str;
use semaffore_core::{HeaderLookup, ServerStart, SharedTracer, Span, SpanEnd};
use tower_service::Service;

/// The headers of a request, as the tracer asks for them.
#[derive(Debug)]
struct Headers<'a>(&'a axum::http::HeaderMap);

impl HeaderLookup for Headers<'_> {
    fn header(&self, name: &str) -> Option<&str> {
        self.0.get(name).and_then(|value| value.to_str().ok())
    }
}

/// The most bytes of a path or a host that a span carries (Go `requestlog.MaxFieldBytes`).
const MAX_FIELD_BYTES: usize = 2048;

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];
/// The value as it is when it has at most [`MAX_FIELD_BYTES`] bytes, else its first bytes cut at a character boundary
/// and a marker with the length (Go `requestlog.Bound`).
fn bound(value: &str) -> Cow<'_, str> {
    if value.len() <= MAX_FIELD_BYTES {
        return Cow::Borrowed(value);
    }
    let end = value.floor_char_boundary(MAX_FIELD_BYTES);
    let head = value.get(..end).unwrap_or_default();
    Cow::Owned(format!("{head}...[cut: {} bytes]", value.len()))
}

/// The path as the router sees it (Go `cleanedPath`): `//` and dot segments removed, a trailing slash kept, the escapes
/// of a segment decoded except an encoded slash, which stays data of its segment.
fn cleaned_path(path: &str) -> Cow<'_, str> {
    let plain = path.starts_with('/')
        && !path.contains('%')
        && !path.contains("//")
        && !path
            .split('/')
            .any(|segment| segment == "." || segment == "..");
    if plain {
        return Cow::Borrowed(path);
    }
    let mut kept: Vec<String> = Vec::new();
    for segment in path.split('/') {
        // a segment that is not UTF-8 once decoded stays as it is
        let decoded = percent_decode_str(segment)
            .decode_utf8()
            .unwrap_or(Cow::Borrowed(segment));
        match decoded.as_ref() {
            "" | "." => {}
            ".." => {
                kept.pop();
            }
            _ => kept.push(decoded.replace('/', "%2F")),
        }
    }
    let mut cleaned = format!("/{}", kept.join("/"));
    if path.ends_with('/') && cleaned.len() > 1 {
        cleaned.push('/');
    }
    Cow::Owned(cleaned)
}

/// The right-most `X-Forwarded-For` entry of the last line, when it is an address (Go `forwardedClient`).
fn forwarded_client(request: &Request) -> Option<String> {
    let line = request
        .headers()
        .get_all("x-forwarded-for")
        .iter()
        .next_back()?
        .to_str()
        .ok()?;
    let entry = line.rsplit(',').next()?.trim();
    if let Ok(socket) = entry.parse::<SocketAddr>() {
        return Some(socket.ip().to_string());
    }
    entry
        .trim_matches(['[', ']'])
        .parse::<IpAddr>()
        .ok()
        .map(|ip| ip.to_string())
}

const fn version_text(version: Version) -> &'static str {
    match version {
        Version::HTTP_09 => "0.9",
        Version::HTTP_10 => "1.0",
        Version::HTTP_2 => "2.0",
        Version::HTTP_3 => "3.0",
        _ => "1.1",
    }
}

/// What the handlers have read of a request body.
#[derive(Debug, Default)]
struct BodyRead {
    bytes: AtomicU64,
    /// The body was read to its end, which is all that tells the length of a chunked one.
    ended: AtomicBool,
}

/// The body of a request, which notes in `read` what is taken of it.
struct Watched {
    inner: Body,
    read: Arc<BodyRead>,
}

impl hyper::body::Body for Watched {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        let polled = ready!(Pin::new(&mut this.inner).poll_frame(cx));
        match &polled {
            Some(Ok(frame)) => {
                let length = frame.data_ref().map_or(0, Bytes::len);
                let length = u64::try_from(length).unwrap_or(u64::MAX);
                this.read.bytes.fetch_add(length, Ordering::Relaxed);
            }
            Some(Err(_)) => {}
            None => this.read.ended.store(true, Ordering::Relaxed),
        }
        Poll::Ready(polled)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// The span of a request whose future may be dropped before there is an answer: the write limit cut it, or
/// the client went away.
struct Unanswered {
    span: Option<Box<dyn Span>>,
    /// The length the request declares for its body; none for a chunked one.
    declared: Option<u64>,
    read: Arc<BodyRead>,
}

impl Drop for Unanswered {
    /// semaphore has no request without a status: a handler that cannot read the body answers 400, and the status its
    /// writer starts with is 200, whether or not the client gets it (Go `tracing.Handler`).
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            let read = self.read.bytes.load(Ordering::Relaxed);
            let whole = self.read.ended.load(Ordering::Relaxed)
                || self.declared.is_some_and(|declared| read >= declared);
            span.finish(SpanEnd {
                status: Some(if whole { 200 } else { 400 }),
                failed: false,
                request_body: read,
                response_body: 0,
            });
        }
    }
}

/// The main service inside a server span.
#[derive(Clone)]
pub struct Traced<S> {
    inner: S,
    tracer: SharedTracer,
    in_process: bool,
    sse: bool,
    websocket: bool,
}

impl<S> Traced<S> {
    /// Wrap `inner`; every request but the probes and the skipped paths starts a server span on `tracer`.
    #[must_use]
    pub fn new(inner: S, tracer: SharedTracer) -> Self {
        Self {
            inner,
            tracer,
            in_process: false,
            sse: false,
            websocket: false,
        }
    }

    /// Whether the main service has the flag configuration route ([`crate::server::Settings::in_process`]): without it
    /// a request of that path has no route, and its span names none.
    #[must_use]
    pub const fn in_process(mut self, on: bool) -> Self {
        self.in_process = on;
        self
    }

    /// Which change streams the main service serves: the span of a request for one that is off names no route.
    #[must_use]
    pub const fn streams(mut self, sse: bool, websocket: bool) -> Self {
        self.sse = sse;
        self.websocket = websocket;
        self
    }
}

pin_project! {
    #[project = TracedStateProj]
    enum TracedState<F> {
        Bypass {
            #[pin]
            future: F,
        },
        Observed {
            #[pin]
            future: F,
            unanswered: Unanswered,
            read: Arc<BodyRead>,
        },
    }
}

pin_project! {
    /// The response future of [`Traced`], stored inline without heap boxing.
    pub struct TracedFuture<F> {
        #[pin]
        inner: TracedState<F>,
    }
}

impl<F> Future for TracedFuture<F>
where
    F: Future<Output = Result<Response, Infallible>>,
{
    type Output = Result<Response, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project().inner.project() {
            TracedStateProj::Bypass { future } => future.poll(cx),
            TracedStateProj::Observed {
                future,
                unanswered,
                read,
            } => {
                let answered = ready!(future.poll(cx));
                let span = unanswered.span.take();
                Poll::Ready(Ok(finish_traced(answered, span, read)))
            }
        }
    }
}

fn finish_traced(
    answered: Result<Response, Infallible>,
    span: Option<Box<dyn Span>>,
    read: &BodyRead,
) -> Response {
    match answered {
        Ok(response) => {
            if let Some(mut span) = span {
                if response.extensions().get::<Panicked>().is_some() {
                    // a fixed text: the panic value may quote what the handler held
                    span.record_exception("panic", "panic recovered in a request handler");
                }
                span.finish(SpanEnd {
                    status: Some(response.status().as_u16()),
                    failed: false,
                    request_body: read.bytes.load(Ordering::Relaxed),
                    response_body: response.body().size_hint().exact().unwrap_or(0),
                });
            }
            response
        }
        Err(never) => match never {},
    }
}

impl<S> Service<Request> for Traced<S>
where
    S: Service<Request, Response = Response, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    type Future = TracedFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request) -> Self::Future {
        let path = request.uri().path();
        let cleaned = cleaned_path(path);
        if HEALTH_PATHS.contains(&cleaned.as_ref()) || self.tracer.skips(&cleaned) {
            return TracedFuture {
                inner: TracedState::Bypass {
                    future: self.inner.call(request),
                },
            };
        }
        let headers = request.headers();
        let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                request
                    .uri()
                    .authority()
                    .map(axum::http::uri::Authority::as_str)
            })
            .unwrap_or("");
        let peer = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|info| info.0);
        let client = self
            .tracer
            .trusted_caller()
            .then(|| forwarded_client(&request))
            .flatten();
        let shown_path = bound(path);
        let shown_host = bound(host);
        // neither is checked before this point, and the span queue is bounded by count, not by bytes
        let shown_method = bound(request.method().as_str());
        let shown_agent = text("user-agent").map(bound);
        let start = ServerStart {
            method: &shown_method,
            // the router takes the rewritten path, and this layer runs ahead of the rewrite
            route: MainRoute::template_as_sent(request.method(), path).filter(|route| {
                AppState::is_installed(route, self.in_process, self.sse, self.websocket)
            }),
            path: &shown_path,
            host: &shown_host,
            peer,
            client: client.as_deref(),
            user_agent: shown_agent.as_deref(),
            http_version: version_text(request.version()),
            tls: request.extensions().get::<OverTls>().is_some(),
            headers: &Headers(request.headers()),
        };
        let span = self.tracer.server(&start);
        // the handlers start their child spans from this handle
        request.extensions_mut().insert(span.trace());
        let read = Arc::new(BodyRead::default());
        let mut unanswered = Unanswered {
            span: None,
            declared: hyper::body::Body::size_hint(request.body()).exact(),
            read: Arc::clone(&read),
        };
        let request = request.map(|inner| {
            let read = Arc::clone(&read);
            Body::new(Watched { inner, read })
        });
        // the access log takes the IDs of the lines of a request from the handle above, after the key check: nothing is
        // built here for a request that may write no line
        let future = self.inner.call(request);
        unanswered.span = Some(span);
        TracedFuture {
            inner: TracedState::Observed {
                future,
                unanswered,
                read,
            },
        }
    }
}
