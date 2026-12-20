//! CORS of the main port.
//!
//! Go: `internal/relay/api` `browserPolicy` (a constant policy, no bootstrap key) and the
//! `huma-middleware` `cors` handler it feeds: any origin, no credentials, the methods the API uses, any request header
//! (at most 64 names and 4096 bytes), `ETag` and `Retry-After` exposed, no `Access-Control-Max-Age`.
//!
//! `tower-http`'s `CorsLayer` is not used: it answers a preflight with 200 and lets a refused preflight reach the router,
//! where the Go handler answers 204 and 403 and the router never sees either.

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

const METHODS: [&str; 6] = ["GET", "HEAD", "PUT", "PATCH", "POST", "DELETE"];
const ALLOW_METHODS: &str = "GET, HEAD, PUT, PATCH, POST, DELETE";
const MAX_REQUEST_HEADERS: usize = 64;
const MAX_REQUEST_HEADERS_LEN: usize = 4096;
const REQUEST_METHOD: &str = "access-control-request-method";
const REQUEST_HEADERS: &str = "access-control-request-headers";

/// What the CORS policy makes of a request.
pub enum Request {
    /// No usable `Origin`: nothing is granted.
    None,
    /// A request with one `Origin`: the answer carries the grant.
    Simple,
    /// A preflight: answered here, the router never sees it.
    Preflight(Preflight),
}

/// A preflight request and whether the policy allows it.
pub struct Preflight {
    allowed: bool,
    reflected: Option<HeaderValue>,
}

/// Classify a request; costs one header lookup when it has no `Origin`.
pub fn of(headers: &HeaderMap, method: &Method) -> Request {
    let origins = headers.get_all(header::ORIGIN).iter().count();
    if origins == 0 {
        return Request::None;
    }
    let single = origins == 1;
    let asked = headers
        .get(REQUEST_METHOD)
        .filter(|_| method == Method::OPTIONS);
    let Some(asked) = asked else {
        return if single {
            Request::Simple
        } else {
            Request::None
        };
    };
    let lines = headers.get_all(REQUEST_HEADERS).iter().count();
    let list = headers.get(REQUEST_HEADERS).map(|v| v.to_str().ok());
    let allowed = single
        && lines <= 1
        && METHODS.iter().any(|m| m.as_bytes() == asked.as_bytes())
        && !matches!(list, Some(None))
        && headers_ok(list.flatten().unwrap_or(""));
    let reflected = headers
        .get(REQUEST_HEADERS)
        .filter(|v| !v.is_empty())
        .cloned();
    Request::Preflight(Preflight { allowed, reflected })
}

/// The list of names of `Access-Control-Request-Headers`: tokens only, bounded.
fn headers_ok(list: &str) -> bool {
    if list.len() > MAX_REQUEST_HEADERS_LEN {
        return false;
    }
    let mut count = 0_usize;
    for name in list.split(',') {
        count = count.saturating_add(1);
        if count > MAX_REQUEST_HEADERS {
            return false;
        }
        let name = name.trim_matches([' ', '\t']);
        if !name.is_empty() && !name.bytes().all(is_tchar) {
            return false;
        }
    }
    true
}

const fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

impl Preflight {
    /// The answer: 204 with the grant, or 403 for a refused preflight.
    pub fn respond(&self) -> Response {
        if !self.allowed {
            return StatusCode::FORBIDDEN.into_response();
        }
        let mut response = StatusCode::NO_CONTENT.into_response();
        let headers = response.headers_mut();
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static(ALLOW_METHODS),
        );
        if let Some(reflected) = &self.reflected {
            headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, reflected.clone());
        }
        response
    }
}

fn vary_has(headers: &HeaderMap, token: &str) -> bool {
    headers
        .get_all(header::VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|line| line.split(','))
        .any(|t| t.trim().eq_ignore_ascii_case(token))
}

/// The grant of an answer to a request with an `Origin`.
pub fn grant(headers: &mut HeaderMap) {
    if !vary_has(headers, "origin") {
        headers.append(header::VARY, HeaderValue::from_static("Origin"));
    }
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("ETag, Retry-After"),
    );
}

/// `Vary` of a preflight answer, granted or not.
pub fn vary_preflight(headers: &mut HeaderMap) {
    if !vary_has(headers, "origin") {
        headers.append(header::VARY, HeaderValue::from_static("Origin"));
    }
    headers.append(
        header::VARY,
        HeaderValue::from_static("Access-Control-Request-Method"),
    );
    headers.append(
        header::VARY,
        HeaderValue::from_static("Access-Control-Request-Headers"),
    );
}
