//! The server span of the main port (Go `apiChain` with `tracing.Handler`, outermost, and the filter that leaves the
//! health and probe paths and `observability.tracing.skipPaths` out).
//!
//! This is a wrapper that the wiring puts around the main service only when a tracer is configured: with no tracer the
//! relay serves the bare service and no code of this module runs.

use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use axum::extract::{ConnectInfo, Request};
use axum::http::{Method, Version, header};
use axum::response::Response;
use semaffore_core::trace::{ServerStart, SharedTracer, SpanEnd};
use tower_service::Service;

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];
const ONE: &str = "/ofrep/v1/evaluate/flags/{key}";
const BULK: &str = "/ofrep/v1/evaluate/flags";

/// The route template of a request, as the router matches it (none for a path no route answers).
fn route(method: &Method, path: &str) -> Option<&'static str> {
    if method != Method::POST {
        return None;
    }
    if path == BULK {
        return Some(BULK);
    }
    path.strip_prefix("/ofrep/v1/evaluate/flags/")
        .filter(|key| !key.is_empty() && !key.contains('/'))
        .map(|_| ONE)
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
        Version::HTTP_2 => "2",
        Version::HTTP_3 => "3",
        _ => "1.1",
    }
}

/// The main service inside a server span.
#[derive(Clone)]
pub struct Traced<S> {
    inner: S,
    tracer: SharedTracer,
}

impl<S> Traced<S> {
    /// Wrap `inner`; every request but the probes and the skipped paths starts a server span on `tracer`.
    #[must_use]
    pub fn new(inner: S, tracer: SharedTracer) -> Self {
        Self { inner, tracer }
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

    fn call(&mut self, request: Request) -> Self::Future {
        let path = request.uri().path();
        if HEALTH_PATHS.contains(&path) || self.tracer.skips(path) {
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
        let start = ServerStart {
            method: request.method().as_str(),
            route: route(request.method(), path),
            path,
            host,
            peer,
            client: client.as_deref(),
            user_agent: text("user-agent"),
            http_version: version_text(request.version()),
            traceparent: text("traceparent"),
            tracestate: text("tracestate"),
        };
        let mut span = self.tracer.server(&start);
        let future = self.inner.call(request);
        Box::pin(async move {
            match future.await {
                Ok(response) => {
                    span.finish(SpanEnd {
                        status: Some(response.status().as_u16()),
                        failed: false,
                    });
                    Ok(response)
                }
                Err(never) => match never {},
            }
        })
    }
}
