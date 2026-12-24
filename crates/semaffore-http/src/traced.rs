//! The server span of the main port (Go `apiChain` with `tracing.Handler`, outermost, and the filter that leaves the
//! health and probe paths and `observability.tracing.skipPaths` out).
//!
//! This is a wrapper that the wiring puts around the main service only when a tracer is configured: with no tracer the
//! relay serves the bare service and no code of this module runs.

use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};

use crate::listen::{BodyRead, OverTls};
use crate::server::{FLAG_CONFIGURATION, Panicked, route_template};
use axum::body::{Body, HttpBody};
use axum::extract::{ConnectInfo, Request};
use axum::http::{Version, header};
use axum::response::Response;
use http_body_util::BodyExt;
use semaffore_core::trace::{ServerStart, SharedTracer, Span, SpanEnd};
use tower_service::Service;

/// The most bytes of a path or a host that a span carries (Go `requestlog.MaxFieldBytes`).
const MAX_FIELD_BYTES: usize = 2048;

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];
/// The value as it is when it has at most [`MAX_FIELD_BYTES`] bytes, else its first bytes cut at a character boundary
/// and a marker with the length (Go `requestlog.Bound`).
fn bound(value: &str) -> Cow<'_, str> {
    if value.len() <= MAX_FIELD_BYTES {
        return Cow::Borrowed(value);
    }
    let mut end = MAX_FIELD_BYTES;
    while end > 0 && !value.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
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
        let decoded = unescape(segment);
        match decoded.as_str() {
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

/// One path segment with its escapes decoded; a segment that is not valid UTF-8 after decoding stays as it is.
fn unescape(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let hex = |from: usize| {
            bytes
                .get(from..from.saturating_add(2))
                .and_then(|pair| std::str::from_utf8(pair).ok())
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
        };
        if let (b'%', Some(decoded)) = (byte, hex(at.saturating_add(1))) {
            out.push(decoded);
            at = at.saturating_add(3);
        } else {
            out.push(byte);
            at = at.saturating_add(1);
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| segment.to_owned())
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

/// The span of a request whose future may be dropped before there is an answer: the write limit cut it, or
/// the client went away.
struct Unanswered {
    span: Option<Box<dyn Span>>,
    body_read: Option<BodyRead>,
    read: Arc<AtomicU64>,
}

impl Drop for Unanswered {
    /// semaphore has no request without a status: a handler that cannot read the body answers 400, and the status its
    /// writer starts with is 200, whether or not the client gets it (Go `tracing.Handler`).
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            let whole = self
                .body_read
                .as_ref()
                .is_none_or(|BodyRead(done): &BodyRead| AtomicBool::load(done, Ordering::Acquire));
            span.finish(SpanEnd {
                status: Some(if whole { 200 } else { 400 }),
                failed: false,
                request_body: self.read.load(Ordering::Relaxed),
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
}

impl<S> Traced<S> {
    /// Wrap `inner`; every request but the probes and the skipped paths starts a server span on `tracer`.
    #[must_use]
    pub fn new(inner: S, tracer: SharedTracer) -> Self {
        Self {
            inner,
            tracer,
            in_process: false,
        }
    }

    /// Whether the main service has the flag configuration route ([`crate::server::Settings::in_process`]): without it
    /// a request of that path has no route, and its span names none.
    #[must_use]
    pub const fn in_process(mut self, on: bool) -> Self {
        self.in_process = on;
        self
    }
}

impl<S> Service<Request> for Traced<S>
where
    S: Service<Request, Response = Response, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request) -> Self::Future {
        let path = request.uri().path();
        let cleaned = cleaned_path(path);
        if HEALTH_PATHS.contains(&cleaned.as_ref()) || self.tracer.skips(&cleaned) {
            return Box::pin(self.inner.call(request));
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
            route: route_template(request.method(), path)
                .filter(|route| self.in_process || *route != FLAG_CONFIGURATION),
            path: &shown_path,
            host: &shown_host,
            peer,
            client: client.as_deref(),
            user_agent: shown_agent.as_deref(),
            http_version: version_text(request.version()),
            tls: request.extensions().get::<OverTls>().is_some(),
            traceparent: text("traceparent"),
            tracestate: text("tracestate"),
        };
        let span = self.tracer.server(&start);
        // the handlers start their child spans from this handle
        request.extensions_mut().insert(span.trace());
        // the bytes the handlers read from the body
        let read = Arc::new(AtomicU64::new(0));
        let mut unanswered = Unanswered {
            span: None,
            body_read: request.extensions().get::<BodyRead>().cloned(),
            read: Arc::clone(&read),
        };
        let request = {
            let counter = Arc::clone(&read);
            let (parts, body) = request.into_parts();
            let body = body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref() {
                    counter.fetch_add(
                        u64::try_from(data.len()).unwrap_or(u64::MAX),
                        Ordering::Relaxed,
                    );
                }
                frame
            });
            Request::from_parts(parts, Body::new(body))
        };
        let future = self.inner.call(request);
        unanswered.span = Some(span);
        Box::pin(async move {
            let answered = future.await;
            let span = unanswered.span.take();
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
                            request_body: read.load(Ordering::Relaxed),
                            response_body: response.body().size_hint().exact().unwrap_or(0),
                        });
                    }
                    Ok(response)
                }
                Err(never) => match never {},
            }
        })
    }
}
