//! The access log: one line for each request (Go `internal/relay/requestlog`, `AccessLog`), with the levels of
//! semaphore and fewer fields on purpose.
//!
//! A line has `method`, `route`, `status`, `latency`, `size` and, for a failed request, `error`. It holds no byte that
//! the caller chose: the route is the template of the router, never the path, the method is one of the standard names,
//! and the error is a fixed class. No key, flag key, id, query, header value or client address is in it.

use crate::docs::ApiDocs;
use crate::server::AppState;
use std::time::Duration;

use axum::extract::Request;
use axum::http::{Method, Uri};
use tracing::Level;

use crate::server::route_template;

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

/// The event of a line. The route and the latency are made only when the level is on. A macro, since the level of an
/// event is part of its call site.
macro_rules! line {
    ($level:expr, $line:expr, $route:expr, $answer:expr) => {
        if tracing::enabled!($level) {
            tracing::event!(
                $level,
                method = $line.method,
                route = $route(),
                status = $answer.status,
                latency = ?$answer.now.saturating_sub($line.started),
                size = $answer.size,
                error = $answer.error,
                "{}",
                message_of($answer.status)
            );
        }
    };
}

/// The listener of a request, whose routes its line names.
///
/// ```
/// use semaffore_http::Port;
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
        /// Whether it serves the routes of the in-process providers (the data collector, the flag change and the flag
        /// configuration).
        configuration: bool,
        /// Whether it serves the change stream over SSE.
        sse: bool,
        /// Whether it serves the change stream over a WebSocket.
        websocket: bool,
    },
    /// The ops port.
    Ops {
        /// Whether it serves the `OpenAPI` document and its page.
        docs: bool,
    },
}

/// What is kept of a request until it has an answer. Making one copies no text.
///
/// ```
/// use std::time::Duration;
///
/// use axum::body::Body;
/// use axum::extract::Request;
/// use semaffore_http::{Line, Port};
///
/// let request = Request::get("/health").body(Body::empty()).unwrap();
/// let line = Line::of(&request, Duration::ZERO, Port::Ops { docs: false });
/// line.write(Duration::from_millis(1), 200, 0, None);
/// ```
pub struct Line {
    port: Port,
    method: &'static str,
    uri: Uri,
    started: Duration,
    refused_preflight: bool,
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
            refused_preflight: false,
        }
    }

    /// The line of a CORS preflight that the policy refuses. It is written at `debug`, as that of a refused key is: a
    /// caller needs no key for it either.
    pub(crate) const fn of_refused_preflight(mut self) -> Self {
        self.refused_preflight = true;
        self
    }

    /// Write the line of the answer, when its level is on; nothing is built otherwise.
    pub fn write(&self, now: Duration, status: u16, size: u64, error: Option<&'static str>) {
        let path = self.uri.path();
        let quiet = QUIET_PATHS.iter().find(|quiet| **quiet == path).copied();
        if quiet.is_some() && !Self::detailed() {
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
                    } => route_template(&method, path).filter(|route| {
                        AppState::is_installed(route, configuration, sse, websocket)
                    }),
                    Port::Ops { docs } => {
                        docs.then(|| ApiDocs::route_name(&method, path)).flatten()
                    }
                }
                .unwrap_or(UNMATCHED)
            })
        };
        // a monitoring path never answers 404 itself: its listener has no route for it
        // a file of the page that is not there is a path that the caller picked, like one with no route
        let level = if self.refused_preflight {
            Level::DEBUG
        } else {
            level_of(status, || {
                quiet.is_some() || [UNMATCHED, ApiDocs::ASSET_ROUTE].contains(&route())
            })
        };
        let answer = Answer {
            now,
            status,
            size,
            error,
        };
        self.tell(level, route, &answer);
    }

    /// The event of the line at `level`.
    fn tell(&self, level: Level, route: impl Fn() -> &'static str, answer: &Answer) {
        match level {
            Level::ERROR | Level::WARN => self.tell_fault(level, route, answer),
            _ => line!(Level::DEBUG, self, route, answer),
        }
    }

    /// The event of the line of a request that failed.
    fn tell_fault(&self, level: Level, route: impl Fn() -> &'static str, answer: &Answer) {
        match level {
            Level::ERROR => line!(Level::ERROR, self, route, answer),
            _ => line!(Level::WARN, self, route, answer),
        }
    }
}

/// What a request was answered with, and when.
struct Answer {
    now: Duration,
    status: u16,
    size: u64,
    error: Option<&'static str>,
}

/// The message of the line of a request with that status.
const fn message_of(status: u16) -> &'static str {
    match status {
        500.. => "Server error",
        400..500 => "Client error",
        300..400 => "Redirection",
        _ => "Success",
    }
}

/// The level of the line of a request with that status (Go `requestLevel`).
fn level_of(status: u16, unmatched: impl FnOnce() -> bool) -> Level {
    match status {
        500.. => Level::ERROR,
        // a refused key is expected traffic (the keys are shipped in clients), and a caller without a key picks the
        // path of an unmatched request: a warning for each would let a client flood the log
        Line::CLIENT_CLOSED | 401 => Level::DEBUG,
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

impl Line {
    /// The status of a request whose client went away before there was an answer (Go `requestlog.StatusClientClosed`).
    pub(crate) const CLIENT_CLOSED: u16 = 499;

    /// Whether the debug level is on, so that the quiet lines (success, a refused key, a probe) are written.
    #[must_use]
    pub(crate) fn detailed() -> bool {
        tracing::enabled!(Level::DEBUG)
    }
}
