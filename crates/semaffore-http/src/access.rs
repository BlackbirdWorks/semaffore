//! The access log: one line for each request (Go `internal/relay/requestlog`, `AccessLog`), with the levels of
//! semaphore and fewer fields on purpose.
//!
//! A line has `method`, `route`, `status`, `latency`, `size` and, for a failed request, `error`. It holds no byte that
//! the caller chose: the route is the template of the router, never the path, the method is one of the standard names,
//! and the error is a fixed class. No key, flag key, id, query, header value or client address is in it.

use std::time::Duration;

use axum::extract::Request;
use axum::http::{Method, StatusCode, Uri};
use tracing::Level;

use crate::server::{is_installed, route_template};

/// The status of a request whose client went away before there was an answer (Go `requestlog.StatusClientClosed`).
pub const CLIENT_CLOSED: u16 = 499;

/// The paths of monitoring, which are logged only with the debug level on (Go `IsQuietPath`).
const QUIET_PATHS: [&str; 6] = [
    "/health",
    "/livez",
    "/readyz",
    "/startupz",
    "/info",
    "/metrics",
];

/// The route of a request that no route serves (the fallback pattern of semaphore).
const UNMATCHED: &str = "/";

/// Whether the debug level is on, so that the quiet lines (success, a refused key, a probe) are written.
#[must_use]
pub fn detailed() -> bool {
    tracing::enabled!(Level::DEBUG)
}

/// The listener of a request, whose routes its line names.
///
/// ```
/// use semaffore_http::access::Port;
///
/// let port = Port::Main {
///     configuration: false,
///     sse: true,
///     websocket: true,
/// };
/// assert!(matches!(port, Port::Main { .. }));
/// ```
#[derive(Debug, Clone, Copy)]
pub enum Port {
    /// The main port, with the routes that it has only when they are on.
    Main {
        /// Whether it serves the flag configuration of the in-process evaluation.
        configuration: bool,
        /// Whether it serves the change stream over SSE.
        sse: bool,
        /// Whether it serves the change stream over a WebSocket.
        websocket: bool,
    },
    /// The ops port: the probes and `/info`, all of them monitoring paths.
    Ops,
}

/// What is kept of a request until it has an answer. Making one copies no text.
///
/// ```
/// use std::time::Duration;
///
/// use axum::body::Body;
/// use axum::extract::Request;
/// use semaffore_http::access::{Line, Port};
///
/// let request = Request::get("/health").body(Body::empty()).unwrap();
/// let line = Line::of(&request, Duration::ZERO, Port::Ops);
/// line.write(Duration::from_millis(1), 200, 0, None);
/// ```
pub struct Line {
    port: Port,
    method: &'static str,
    uri: Uri,
    started: Duration,
}

impl Line {
    /// The line of `request`, cleaned as its listener serves it, which began at `started` on the clock of the server.
    #[must_use]
    pub fn of(request: &Request, started: Duration, port: Port) -> Self {
        Self {
            port,
            method: method_name(request.method()),
            uri: request.uri().clone(),
            started,
        }
    }

    /// Write the line of the answer, when its level is on; nothing is built otherwise.
    pub fn write(&self, now: Duration, status: u16, size: u64, error: Option<&'static str>) {
        let path = self.uri.path();
        let quiet = QUIET_PATHS.iter().find(|quiet| **quiet == path).copied();
        if quiet.is_some() && !detailed() {
            return;
        }
        let route = || {
            quiet.unwrap_or_else(|| {
                let method = Method::from_bytes(self.method.as_bytes()).unwrap_or_default();
                match self.port {
                    Port::Main {
                        configuration,
                        sse,
                        websocket,
                    } => route_template(&method, path)
                        .filter(|route| is_installed(route, configuration, sse, websocket)),
                    Port::Ops => None,
                }
                .unwrap_or(UNMATCHED)
            })
        };
        // a monitoring path never answers 404 itself: its listener has no route for it
        let level = level_of(status, || quiet.is_some() || route() == UNMATCHED);
        let message = match status {
            500.. => "Server error",
            400..500 => "Client error",
            300..400 => "Redirection",
            _ => "Success",
        };
        macro_rules! line {
            ($level:expr) => {
                if tracing::enabled!($level) {
                    tracing::event!(
                        $level,
                        method = self.method,
                        route = route(),
                        status,
                        latency = ?now.saturating_sub(self.started),
                        size,
                        error,
                        "{message}"
                    );
                }
            };
        }
        match level {
            Level::ERROR => line!(Level::ERROR),
            Level::WARN => line!(Level::WARN),
            _ => line!(Level::DEBUG),
        }
    }
}

/// The level of the line of a request with that status (Go `requestLevel`).
fn level_of(status: u16, unmatched: impl FnOnce() -> bool) -> Level {
    match status {
        500.. => Level::ERROR,
        // a refused key is expected traffic (the keys are shipped in clients), and a caller without a key picks the
        // path of an unmatched request: a warning for each would let a client flood the log
        CLIENT_CLOSED | 401 => Level::DEBUG,
        404 if unmatched() => Level::DEBUG,
        400.. => Level::WARN,
        _ => Level::DEBUG,
    }
}

/// The method when it is a standard one: any other name is text of the caller.
const fn method_name(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "_OTHER",
    }
}

/// The class of the error of an answer with that status: a fixed text, never the text of the failure.
///
/// ```
/// use axum::http::StatusCode;
/// use semaffore_http::access::class_of;
///
/// assert_eq!(class_of(StatusCode::BAD_REQUEST), Some("Bad Request"));
/// assert_eq!(class_of(StatusCode::UNAUTHORIZED), None);
/// ```
#[must_use]
pub fn class_of(status: StatusCode) -> Option<&'static str> {
    // semaphore records no error for a refused key (`helper.WriteRefusal`), so its line has none
    let failed = status.is_client_error() || status.is_server_error();
    (failed && status != StatusCode::UNAUTHORIZED)
        .then(|| status.canonical_reason().unwrap_or("request failed"))
}
