//! CORS of the main port: any origin, no credentials, the methods the API uses, any request header, `ETag` and
//! `Retry-After` exposed, no `Access-Control-Max-Age` (Go: `internal/relay/api` `browserPolicy`).
//!
//! Preflights are answered by `tower-http`'s `CorsLayer`. The grant of every other answer is two fixed headers put on
//! here: the layer allocates a header map for each request it sees, and an evaluation request may not pay that.

use axum::Router;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, header};
use tower_http::cors::{AllowHeaders, Any, Cors, CorsLayer};
use tower_layer::Layer;

const METHODS: [Method; 6] = [
    Method::GET,
    Method::HEAD,
    Method::PUT,
    Method::PATCH,
    Method::POST,
    Method::DELETE,
];

/// What a request is to the CORS policy.
#[derive(Clone, Copy)]
pub(super) enum Request {
    /// No `Origin`: nothing is granted.
    None,
    /// A request with an `Origin`: the answer carries the grant.
    Simple,
    /// A preflight: answered by [`preflight`], the router never sees it.
    Preflight,
}

/// Classify a request; costs one header lookup when it has no `Origin`.
pub(super) fn of(headers: &HeaderMap, method: &Method) -> Request {
    if !headers.contains_key(header::ORIGIN) {
        return Request::None;
    }
    if method == Method::OPTIONS && headers.contains_key(header::ACCESS_CONTROL_REQUEST_METHOD) {
        return Request::Preflight;
    }
    Request::Simple
}

/// The service that answers preflights. It never calls the router it wraps: the layer answers every `OPTIONS` itself.
pub(super) fn preflight() -> Cors<Router> {
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(METHODS)
        .allow_headers(AllowHeaders::mirror_request())
        // `Vary` is written with the other headers of the port
        .vary(Vec::<HeaderName>::new())
        .layer(Router::new())
}

/// The grant of an answer to a request with an `Origin`; `Vary` is the layer's, on every answer of the policy.
pub(super) fn grant(headers: &mut HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("ETag, Retry-After"),
    );
}

/// The two `Vary` lines a preflight answer adds to the `Origin` one.
pub(super) fn vary_preflight(headers: &mut HeaderMap) {
    headers.append(
        header::VARY,
        HeaderValue::from_static("Access-Control-Request-Method"),
    );
    headers.append(
        header::VARY,
        HeaderValue::from_static("Access-Control-Request-Headers"),
    );
}
