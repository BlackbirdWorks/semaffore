//! What a request for a change stream passes ahead of its route: the key, then the cap on open streams. Port of
//! semaphore `middleware.StreamAuthorizer`, `middleware.StreamLimiter` and `helper.StreamAPIKey`.
//!
//! [`StreamGate`] is given the routes that are streams.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use crate::ws::{Broadcaster, Closed};
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use semaffore_core::state::{KeyId, Registry, Snapshot};
use semaffore_stream::hub::Hub;
use semaffore_stream::limiter::{
    Caller, Limiter, PerReason, PerTransport, Reason, Slot, Transport,
};
use serde::Serialize;

use crate::auth::{Refusal, header_key, resolve};
use crate::configsync::decode;

/// The query parameter that holds the key of a client that cannot set headers (the `EventSource` of a browser).
const KEY_PARAMETER: &str = "apiKey";

/// The most parameters `url.ParseQuery` takes (`defaultMaxParams`): a query with more holds no key.
const MAX_QUERY_PARAMETERS: usize = 10_000;

const REFUSED_CAP: &str = "{\"message\":\"Too many open streams, retry later\"}\n";
const REFUSED_SHARE: &str =
    "{\"message\":\"Too many open streams for this caller, retry later\"}\n";
const REFUSED_DRAINING: &str = "{\"message\":\"Shutting down, retry later\"}\n";
/// The 401 body of a relay that logs at debug level.
const REFUSED_KEY_DEBUG: &str = "{\"message\":\"Unauthorized\",\"error\":\"Unauthorized\"}\n";

/// The first value of the query parameter `name`, as `url.ParseQuery(raw).Get(name)` gives it.
///
/// A pair that does not parse (a bad escape, a semicolon) is skipped, `+` is a space. None when the query does not have
/// the parameter.
///
/// ```
/// use semaffore_http::streams::query_value;
///
/// assert_eq!(query_value("x=1&apiKey=a%20b", "apiKey").as_deref(), Some(&b"a b"[..]));
/// assert_eq!(query_value("apiKey=%zz", "apiKey"), None);
/// ```
#[must_use]
pub fn query_value<'a>(raw: &'a str, name: &str) -> Option<Cow<'a, [u8]>> {
    if raw.split('&').nth(MAX_QUERY_PARAMETERS).is_some() {
        return None;
    }
    raw.split('&')
        .filter(|pair| !pair.is_empty() && !pair.contains(';'))
        .find_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            if *unescaped(key)? != *name.as_bytes() {
                return None;
            }
            unescaped(value)
        })
}

/// A query part without its escapes; one that has none is not copied.
fn unescaped(text: &str) -> Option<Cow<'_, [u8]>> {
    if text.contains(['%', '+']) {
        decode(text).map(Cow::Owned)
    } else {
        Some(Cow::Borrowed(text.as_bytes()))
    }
}

/// The key of a request for a stream: `X-API-Key`, else the bearer token, else the query. An `Authorization` header
/// that is no bearer token (a proxy may add one) is ignored.
fn stream_key<'a>(headers: &'a HeaderMap, query: Option<&'a str>) -> Option<Cow<'a, [u8]>> {
    header_key(headers)
        .map(|(key, _)| Cow::Borrowed(key))
        .or_else(|| query_value(query?, KEY_PARAMETER))
        .filter(|key| !key.is_empty())
}

/// Why a request for a stream is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamRefusal {
    /// The key is not accepted; at debug level the body says so twice, as in semaphore.
    Key { debug: bool },
    /// No slot: the client is told to come back after so many seconds.
    Limit { reason: Reason, retry_after: u64 },
}

impl StreamRefusal {
    /// The answer, before the headers of the main port. The bodies are constants.
    pub(crate) fn respond(self) -> Response {
        let (status, body) = match self {
            Self::Key { debug: false } => (StatusCode::UNAUTHORIZED, Refusal::Key.body()),
            Self::Key { debug: true } => (StatusCode::UNAUTHORIZED, REFUSED_KEY_DEBUG),
            Self::Limit { reason, .. } => (
                StatusCode::SERVICE_UNAVAILABLE,
                match reason {
                    Reason::Cap => REFUSED_CAP,
                    Reason::KeyCap | Reason::AnonymousCap => REFUSED_SHARE,
                    Reason::Draining => REFUSED_DRAINING,
                },
            ),
        };
        let mut response = Response::new(Body::from(body));
        *response.status_mut() = status;
        let headers = response.headers_mut();
        // one allocation for these and the headers of the main port
        headers.reserve(9);
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }

    /// The headers of a refusal for want of a slot, which win over the ones of the main port.
    pub(crate) fn after(self, response: &mut Response) {
        let Self::Limit { retry_after, .. } = self else {
            return;
        };
        let headers = response.headers_mut();
        headers.insert(header::RETRY_AFTER, HeaderValue::from(retry_after));
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
}

/// An admitted request for a stream, in the extensions of the request.
///
/// The slot is given back when the last clone of it is dropped, so the handler moves it into what writes the stream
/// (the body of the answer, or the task of an upgraded connection), which ends when [`Slot::ended`] resolves.
///
/// Only [`StreamGate`] makes one; the handler of a stream route reads it from the request:
///
/// ```
/// use axum::extract::Request;
/// use axum::http::StatusCode;
/// use semaffore_http::streams::OpenStream;
///
/// async fn events(request: Request) -> StatusCode {
///     let Some(stream) = request.extensions().get::<OpenStream>() else {
///         return StatusCode::NOT_FOUND;
///     };
///     let (_slot, _set) = (stream.slot(), stream.flag_set_name());
///     StatusCode::OK
/// }
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// // a request that did not pass a gate has none
/// let request = Request::new(axum::body::Body::empty());
/// assert_eq!(runtime.block_on(events(request)), StatusCode::NOT_FOUND);
/// ```
#[derive(Clone)]
pub struct OpenStream {
    slot: Arc<Slot>,
    /// The name of the flag set of the key: the state of the set holds its keys, so it is not kept.
    set: Arc<str>,
    /// The keyed identifier of the key of the request, to check its access again at each publication; none for a
    /// caller without one. The key itself is not kept.
    key: Option<KeyId>,
}

impl fmt::Debug for OpenStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenStream")
            .field("slot", &self.slot)
            .finish_non_exhaustive()
    }
}

impl OpenStream {
    /// The place of the stream among the open ones.
    #[must_use]
    pub fn slot(&self) -> Arc<Slot> {
        Arc::clone(&self.slot)
    }

    /// The name of the flag set of the key.
    #[must_use]
    pub fn flag_set_name(&self) -> &str {
        &self.set
    }

    /// Whether the caller has no key.
    #[must_use]
    pub const fn is_anonymous(&self) -> bool {
        self.key.is_none()
    }

    /// [`Self::is_allowed`] on its own: it holds no slot and no flags, so it may outlive the stream.
    pub(crate) fn access(&self) -> impl Fn(&Snapshot) -> bool + Clone + Send + Sync + 'static {
        let (key, name) = (self.key, Arc::clone(&self.set));
        move |snapshot| may_read(snapshot, key, &name)
    }

    /// Whether a request made now would still read the flag set of this stream: its key leads to it, or there are
    /// public flags for a caller without one.
    #[must_use]
    pub fn is_allowed(&self, snapshot: &Snapshot) -> bool {
        may_read(snapshot, self.key, &self.set)
    }
}

/// Whether the caller behind `key` reads the flag set `name` of `snapshot`.
fn may_read(snapshot: &Snapshot, key: Option<KeyId>, name: &str) -> bool {
    key.map_or_else(
        || snapshot.public().is_some_and(|set| set.name == name),
        |key| snapshot.routes_to(key, name),
    )
}

/// The check of the stream routes, ahead of the router.
#[derive(Debug)]
pub struct StreamGate {
    routes: Vec<(&'static str, Transport)>,
    limiter: Arc<Limiter>,
    debug: bool,
}

impl StreamGate {
    /// The gate of `routes`, each a whole path with the transport it serves. [`MainService::with_streams`] puts it ahead
    /// of the router.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::ratelimit::Monotonic;
    /// use semaffore_http::streams::StreamGate;
    /// use semaffore_stream::limiter::{Caps, Limiter, Transport, random_jitter};
    ///
    /// let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let gate = StreamGate::new(vec![("/events", Transport::Sse)], limiter).with_debug(true);
    /// assert!(format!("{gate:?}").contains("/events"));
    /// ```
    ///
    /// [`MainService::with_streams`]: crate::server::MainService::with_streams
    #[must_use]
    pub const fn new(routes: Vec<(&'static str, Transport)>, limiter: Arc<Limiter>) -> Self {
        Self {
            routes,
            limiter,
            debug: false,
        }
    }

    /// Whether the relay logs at debug level: the 401 then carries the error, as in semaphore.
    #[must_use]
    pub const fn with_debug(mut self, debug: bool) -> Self {
        self.debug = debug;
        self
    }

    /// Admit a request of a stream route, with an [`OpenStream`] in its extensions; any other request passes.
    pub(crate) fn admit(
        &self,
        registry: &Registry,
        request: &mut Request,
    ) -> Result<(), StreamRefusal> {
        // a pattern `GET` of the Go router takes HEAD too
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return Ok(());
        }
        let path = request.uri().path();
        let Some((_, transport)) = self.routes.iter().find(|(route, _)| *route == path) else {
            return Ok(());
        };
        let key = stream_key(request.headers(), request.uri().query());
        let snapshot = registry.load();
        let set = key
            .as_deref()
            .map_or_else(|| snapshot.public(), |key| resolve(&snapshot, key))
            .ok_or(StreamRefusal::Key { debug: self.debug })?;
        let caller = key.as_deref().map_or(Caller::Anonymous, Caller::Keyed);
        // a key that was accepted is text
        let held = key
            .as_deref()
            .and_then(|key| std::str::from_utf8(key).ok())
            .map(|key| snapshot.key_id(key));
        let slot =
            self.limiter
                .acquire(*transport, caller)
                .map_err(|reason| StreamRefusal::Limit {
                    reason,
                    retry_after: self.limiter.retry_after(),
                })?;
        request.extensions_mut().insert(OpenStream {
            slot: Arc::new(slot),
            set: Arc::from(set.name.as_str()),
            key: held,
        });
        Ok(())
    }
}

/// The counts of one transport in `/info`.
#[derive(Serialize)]
struct TransportInfo {
    open: u64,
    /// The clients that a change published now reaches (semaphore `Stats.Registered`).
    registered: u64,
    refused: RefusedInfo,
}

/// The refusals by reason, under the labels of the metrics.
#[derive(Serialize)]
struct RefusedInfo {
    cap: u64,
    draining: u64,
    key_cap: u64,
    anonymous_cap: u64,
}

/// The change streams in `/info`: the limits (0 for none) and the counts.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamInfo {
    max: u64,
    max_per_key: u64,
    max_anonymous: u64,
    /// The events that a client skipped because a newer one took their place.
    stale_events: u64,
    /// The SSE streams that ended before their first frames were written, when the relay serves that stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    start_write_errors: Option<u64>,
    /// The WebSocket connections that the relay closed for their own fault, when it serves that stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    websocket_closed: Option<Closed>,
    sse: TransportInfo,
    websocket: TransportInfo,
}

/// What `/info` says of the change streams.
pub(crate) fn info(
    limiter: &Limiter,
    hub: Option<&Hub>,
    broadcaster: Option<&Broadcaster>,
) -> StreamInfo {
    let (caps, stats) = (limiter.caps(), limiter.stats());
    let of = |transport, registered| {
        let refused: &PerReason<u64> = PerTransport::of(&stats.refused, transport);
        TransportInfo {
            open: *stats.open.of(transport),
            registered: u64::try_from(registered).unwrap_or(u64::MAX),
            refused: RefusedInfo {
                cap: refused.cap,
                draining: refused.draining,
                key_cap: refused.key_cap,
                anonymous_cap: refused.anonymous_cap,
            },
        }
    };
    StreamInfo {
        max: caps.max.unwrap_or(0),
        max_per_key: caps.per_key.unwrap_or(0),
        max_anonymous: caps.anonymous.unwrap_or(0),
        stale_events: hub
            .map_or(0, Hub::stale)
            .saturating_add(broadcaster.map_or(0, Broadcaster::stale)),
        start_write_errors: hub.map(Hub::start_failures),
        websocket_closed: broadcaster.map(Broadcaster::closed),
        sse: of(Transport::Sse, hub.map_or(0, Hub::clients)),
        websocket: of(
            Transport::WebSocket,
            broadcaster.map_or(0, Broadcaster::clients),
        ),
    }
}
