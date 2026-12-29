//! The HTTP adapter of semaffore: the OFREP routes, the health and probes, key authentication and the axum server.
//! It takes the core's state ([`semaffore_core::Registry`]); it knows no source and no segment store.
//!
//! Go to Rust map: `internal/relay/handler/ofrep` -> `ofrep`; `internal/relay/api` (routes, key authentication,
//! protected responses, probes) -> `server`, `auth`; its `stream_authorizer.go` and `stream_limiter.go` ->
//! `streams`.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use semaffore_config::gojson;
use semaffore_core::FlagSetState;
use semaffore_stream::limiter::Reason;
use serde::Serialize;
use utoipa::ToSchema;

mod access;
mod auth;
mod cleanpath;
mod collect;
mod config_info;
mod configsync;
mod docs;
mod etag;
mod flag_routes;
mod listen;
mod ofrep;
mod otel_info;
mod pretag;
mod request;
mod server;
mod spanattr;
mod sse;
mod streams;
mod tls;
mod traced;
mod ws;

pub use access::{Line, Port};
pub use auth::Refusal;
pub use cleanpath::clean_path;
pub use collect::{
    Admission, Batch, Budget, COLLECT, CollectError, CollectEvent, CollectLimits, CollectRequest,
    decode_events,
};
pub use config_info::{ConfigInfo, config_info};
pub use configsync::{Target, behind};
pub use docs::ApiDocs;
pub use etag::{etag_matches, etag_matches_any};
pub use flag_routes::{ConfigurationFailure, ConfiguredFlag, FlagConfigurationAnswer};
pub use listen::{
    Connections, Counted, CutWrite, DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, Prefixed,
    READ_HEADER_TIMEOUT, READ_TIMEOUT, STREAM_WRITE_TIMEOUT, ServeError, Streamed, TlsListener,
    WRITE_TIMEOUT, serve_any, serve_tls, speaks_http,
};
pub use ofrep::{evaluate_bulk, evaluate_one};
pub use otel_info::{OpenTelemetryInfo, SignalInfo};
pub use pretag::{DEFAULT_BULK_TAG_MEMO, TagMemo};
pub use request::{
    BodyError, EvaluationContext, EvaluationRequest, FlagConfigurationRequest, decode_context,
    decode_flag_list,
};
pub use server::{
    AccessClock, AppState, EVALUATE_BULK, FLAG_CHANGE, FLAG_CONFIGURATION, ListenerConnections,
    MainRoute, MainService, Settings, StoreWait, VERSION, api_document, main_api, ops_api,
    ops_router, ops_service, route_template, router,
};
pub use spanattr::SpanEntries;
pub use sse::{Advertised, EventStream, SSE_PATH, SseSettings};
pub use streams::{OpenStream, StreamGate, query_value};
pub use tls::{
    CertOrigin, CertRegistry, CertSource, Identity, ListenerInfo, PairFault, Redacted,
    SelfSignedSpec, TlsError, TlsSettings,
};
pub use traced::Traced;
pub use ws::{
    Broadcaster, Closed, Socket, WS_PATH, WS_QUEUE, WsSettings, full_message, origin_allowed,
    publish_changes, serve_socket,
};

const JSON: &str = "application/json";

#[derive(Serialize)]
struct Message {
    message: &'static str,
}

/// Why a request could not be read.
enum ReadError {
    Unsupported,
    TooLarge(u64),
    Bad,
}

/// Marks the answer of a handler that panicked, for the server span.
#[derive(Debug, Clone, Copy)]
struct Panicked;

/// An accepted request: the flag set of its key. The snapshot it was found in is not held, so a request writes the
/// count of its own flag set alone.
///
/// The check ahead of the router puts it in the extensions of that one request and the handler takes it out, so that
/// the key is looked up once. The type is private to this crate: only [`Admitted::authenticate`] makes one.
#[derive(Clone)]
struct Admitted {
    set: Option<Arc<FlagSetState>>,
}

/// In the extensions of each request: how far its body was read.
#[derive(Clone)]
struct BodyRead(Arc<Unread>);

/// The state of a request body that its handler and its connection share.
struct Unread {
    done: AtomicBool,
    /// Whether the body was asked for, which is when a client that expects `100 Continue` is told to send.
    polled: AtomicBool,
}

/// In the extensions of an answer that refuses a body for its size, or a request before its body is looked at: over
/// HTTP/1.1 the connection closes with it and says so, instead of taking what is left of the body (semaphore
/// `CloseUnreadBody`, and `http.MaxBytesReader` past its limit).
#[derive(Debug, Clone, Copy)]
struct CloseUnread;

/// In the extensions of each request that came over TLS.
#[derive(Debug, Clone, Copy)]
struct OverTls;

/// Why a request for a stream is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamRefusal {
    /// The key is not accepted; at debug level the body says so twice, as in semaphore.
    Key { debug: bool },
    /// No slot: the client is told to come back after so many seconds.
    Limit { reason: Reason, retry_after: u64 },
}

/// The group of the OFREP routes, as semaphore names it.
const OFREP_TAG: &str = "OpenFeature Remote Evaluation Protocol (OFREP)";
/// The group of the routes of the in-process providers.
const EVALUATION_TAG: &str = "Semaphore Evaluation API";
/// The group of the streams of changes.
const STREAM_TAG: &str = "Semaphore Evaluation Stream API";

/// The body of a refused or failed request.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[schema(as = errorMessage)]
struct Refused {
    message: String,
}

/// The route templates of the main port, the ones the router is built from: the span of a request names its route from
/// this table (`http.route`).
const EVALUATE_ONE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";

/// The change streams in `/info`: the limits (0 for none) and the counts.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct StreamInfo {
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

fn json_body(status: StatusCode, value: &impl Serialize) -> Response {
    let mut bytes = gojson::to_vec(value).unwrap_or_default();
    bytes.push(b'\n');
    let mut response = (status, bytes).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON));
    response
}

fn matches_tag(headers: &HeaderMap, tag: &[u8]) -> bool {
    let lines = headers.get_all(header::IF_NONE_MATCH);
    etag_matches_any(lines.iter().map(HeaderValue::as_bytes), tag)
}

/// An answer of the bulk route with room for [`BULK_HEADERS`], so that its header map is made once and does not grow.
fn bulk_response(status: StatusCode, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = HeaderMap::with_capacity(BULK_HEADERS);
    response
}

/// The counts of one transport in `/info`.
#[derive(Serialize, ToSchema)]
struct TransportInfo {
    open: u64,
    /// The clients that a change published now reaches (semaphore `Stats.Registered`).
    registered: u64,
    refused: RefusedInfo,
}

/// The headers a bulk answer can hold by the time it is written: its own, those of every answer of the main port, a
/// CORS grant, and the date and length of HTTP/2.
const BULK_HEADERS: usize = 12;

/// The refusals by reason, under the labels of the metrics.
#[derive(Serialize, ToSchema)]
struct RefusedInfo {
    cap: u64,
    draining: u64,
    key_cap: u64,
    anonymous_cap: u64,
}

/// The 128-bit hash of everything that decides the body of a bulk answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Key([u64; 2]);
