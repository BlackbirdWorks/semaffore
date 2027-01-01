//! `POST /v1/data/collector`: the evaluations and tracking events that the GO Feature Flag providers send.
//!
//! Port of semaphore `internal/relay/handler/semaphore/collect_eval_data.go` and `collect_events_limit.go`.
//!
//! The body is read up to its limit, then the events one at a time up to theirs: a list over the limit is refused at
//! its first event too many and nothing of it is handed over. An event with a member of the wrong type is counted and
//! left out; an element that is no object, or a number out of range, refuses the request. An event of a kind that no
//! exporter takes is checked and dropped at once, so a request keeps no list of events that go nowhere.
//!
//! What a request can make the relay hold is bounded by its size. A value or a map that no exporter takes is checked
//! while it is read and never built: for the rule on repeated names the member names of its objects are kept, all in
//! one table, so that an object costs what its names cost. One that an exporter takes is copied no further than its
//! bounds, and the copies of a request no further than a multiple of its body. [`Budget`] bounds the buffers of the
//! bodies of all requests together.

mod decode;
pub use decode::decode_events;

mod budget;
pub use budget::Budget;
pub use budget::CollectLimits;
use budget::Held;
use budget::Share;

use crate::server::MainRoute;
use crate::{Admitted, CloseUnread, READ_TIMEOUT, ReadError, json_body};
use crate::{EVALUATION_TAG, Refused};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

use axum::Extension;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt as _;
use semaffore_core::{
    Attr, ClientEvent, EventIntake, EventKind, FlagSetState, Handed, SpanKind, Trace,
};
use serde::Serialize;
use serde_json::Value;

use crate::{auth::Refusal, server::AppState};

/// The path of the data collector.
pub const COLLECT: &str = "/v1/data/collector";

/// The source of an event that has none (Go `sourceProviderCache`).
const PROVIDER_CACHE: &str = "PROVIDER_CACHE";
const TRACKING: &str = "tracking";
/// The last creation date that is in seconds (year 2286); a greater one is in a smaller unit.
const MAX_SECONDS: i64 = 9_999_999_999;
/// 2^63, the first `f64` that is no `i64`.
const INT64_END: f64 = 9_223_372_036_854_775_808.0;
/// Every whole number up to 2^53 is an `f64`.
const EXACT: u64 = 1 << 53;
/// A body above this size is decoded off the threads that serve the connections.
const INLINE_BYTES: usize = 64 * 1024;
/// The read buffers of all bodies take at most this many times `maxBodySize`, those of one flag set `maxBodySize`.
const READ_SHARES: u64 = 4;
/// The most one name of the table of [`Members`] costs: a slot of 48 bytes in nodes at least 5 of 11 full.
const NAME_BYTES: usize = 128;
/// What the copies for an exporter are counted as: a map's first node, a later entry, an item of a list.
const OBJECT_BYTES: usize = 640;
const ENTRY_COPY_BYTES: usize = 128;
const ITEM_BYTES: usize = 64;
/// The copies of values and maps made for an exporter, their strings included, are counted up to this and
/// [`COPY_FACTOR`] times the body of the request as it arrived. The text fields of an event are not such copies.
const COPY_FLOOR: usize = 64 << 10;
const COPY_FACTOR: usize = 16;
/// The step by which the buffer of a body grows where its double does not fit the budget.
const BUFFER_STEP: usize = 16 << 10;

/// Why a request is not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CollectError {
    /// The API key opens no flag set.
    #[error("the request is not authorized")]
    Refused(Refusal),
    /// The body is over its limit.
    #[error("the request body is too large")]
    TooLarge,
    /// The body did not arrive in time.
    #[error("the request body is late")]
    Late,
    /// The bodies of other requests hold all the bytes of the [`Budget`].
    #[error("too many request bodies are being read")]
    Busy,
    /// The body could not be read.
    #[error("the request body cannot be read")]
    Unread,
    /// There is no body.
    #[error("the request has no body")]
    Empty,
    /// The body is no list of events.
    #[error("the request body is not a list of events")]
    Invalid,
    /// There are more events than this limit.
    #[error("the request has more than {0} events")]
    TooMany(u64),
}

#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = collectorMessage)]
struct Message<'a> {
    message: &'a str,
}

impl IntoResponse for CollectError {
    fn into_response(self) -> Response {
        let say = |status, message: &str| json_body(status, &Message { message });
        match self {
            Self::Refused(refusal) => Refusal::response(refusal),
            Self::TooLarge => {
                let mut answer = say(StatusCode::PAYLOAD_TOO_LARGE, "Request Entity Too Large");
                answer.extensions_mut().insert(CloseUnread);
                answer
            }
            Self::Busy => {
                let mut answer = say(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
                answer.extensions_mut().insert(CloseUnread);
                answer
            }
            Self::Late => {
                let mut answer = say(StatusCode::REQUEST_TIMEOUT, "Request Timeout");
                answer.extensions_mut().insert(CloseUnread);
                answer
            }
            Self::Unread => say(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error"),
            Self::Empty => say(StatusCode::BAD_REQUEST, "Bad Request"),
            Self::Invalid => say(
                StatusCode::BAD_REQUEST,
                "collectEvalData: invalid input data",
            ),
            Self::TooMany(limit) => say(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!("collectEvalData: too many events in the request: the limit is {limit}"),
            ),
        }
    }
}

#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = collectorAnswer)]
struct Answer {
    #[serde(rename = "ingestedContentCount")]
    ingested: u64,
}

/// The body, with the bytes it holds of the budget.
async fn read_body(
    headers: &HeaderMap,
    body: Body,
    share: Share<'_>,
    budget: &Budget,
) -> Result<(Bytes, Option<Held>), CollectError> {
    let limit = share.limit;
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|bytes| bytes > limit) {
        return Err(CollectError::TooLarge);
    }
    let room = usize::try_from(limit).unwrap_or(usize::MAX);
    let declared = declared.map(|bytes| usize::try_from(bytes).unwrap_or(room));
    let mut buffer = Buffer::default();
    let mut chunks = body.into_data_stream();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_| CollectError::Unread)?;
        if chunk.len() > room.saturating_sub(buffer.bytes.len()) {
            return Err(CollectError::TooLarge);
        }
        // a body longer than its declared length does not stop at it
        let needed = buffer.bytes.len().saturating_add(chunk.len());
        let most = declared.filter(|&most| most >= needed).unwrap_or(room);
        buffer.extend(&chunk, most, share, budget)?;
    }
    if buffer.bytes.is_empty() {
        return Err(CollectError::Empty);
    }
    Ok((Bytes::from(buffer.bytes), buffer.held))
}

/// The bytes of a body being read. [`Buffer::extend`] is all that grows them, so their capacity is always taken from
/// the budget.
#[derive(Default)]
struct Buffer {
    bytes: Vec<u8>,
    held: Option<Held>,
}

impl Buffer {
    /// Add `chunk`. Where the buffer has to grow, what it grows by is taken first, past `most` only for the chunk
    /// itself.
    fn extend(
        &mut self,
        chunk: &[u8],
        most: usize,
        share: Share<'_>,
        budget: &Budget,
    ) -> Result<(), CollectError> {
        let (len, capacity) = (self.bytes.len(), self.bytes.capacity());
        let needed = len.saturating_add(chunk.len());
        if needed > capacity {
            let ahead = capacity.saturating_mul(2).min(most).max(needed);
            // where the double does not fit, a step rather than each small chunk
            let step = needed.next_multiple_of(BUFFER_STEP).min(ahead).max(needed);
            // none is below `needed`, so none takes nothing
            let more = [ahead, step, needed].map(|to| to.saturating_sub(capacity));
            let taken = budget.take(share, more, &mut self.held)?;
            self.bytes
                .reserve_exact(capacity.saturating_add(taken).saturating_sub(len));
        }
        self.bytes.extend_from_slice(chunk);
        debug_assert!(
            self.held
                .as_ref()
                .map_or(0, |held| held.set.num_permits().min(held.all.num_permits()))
                >= self.bytes.capacity(),
            "a buffer that is not charged"
        );
        Ok(())
    }
}

/// Set when the request is dropped, which is how `hyper` tells that the client has left (Go `ctx.Done()`).
#[derive(Default)]
struct Left(Arc<AtomicBool>);

impl Drop for Left {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// What an accepted request held.
struct Taken {
    received: u64,
    features: u64,
    tracking: u64,
}

/// The events of one request on their way to the intake. One that is given up counts only the events left out before
/// the last one handed over, as Go, which counts them as they are offered.
struct Handover {
    intake: Arc<EventIntake>,
    received: u64,
    invalid: u64,
    not_public: u64,
    millis: u64,
    /// For each event left out by the decoder, the number of events kept before it.
    left_out_after: Vec<usize>,
    handed: usize,
    /// Those that the intake finds over a bound.
    over_bound: u64,
    features: u64,
    tracking: u64,
    ended: bool,
}

impl Handover {
    /// Decode a body. A body that is refused comes before a key that is, as in Go.
    fn open(
        body: &[u8],
        set: Result<Option<Arc<FlagSetState>>, Refusal>,
        intake: &Arc<EventIntake>,
        limit: u64,
    ) -> Result<(Self, Vec<ClientEvent>), CollectError> {
        let flags = set.as_ref().ok().and_then(Option::as_ref);
        let admission = Admission {
            limit,
            has_flag: &|key| flags.is_some_and(|set| set.flags.contains_key(key)),
            takes: &|kind| intake.takes(kind),
        };
        let batch = decode_events(body, &admission)?;
        set.map_err(CollectError::Refused)?;
        let handover = Self {
            intake: Arc::clone(intake),
            received: batch.received,
            invalid: batch.invalid,
            not_public: batch.not_public,
            millis: batch.millis,
            left_out_after: batch.left_out_after,
            handed: 0,
            over_bound: 0,
            features: 0,
            tracking: 0,
            ended: false,
        };
        Ok((handover, batch.events))
    }

    fn hand(&mut self, event: ClientEvent) {
        let count = match event.kind() {
            EventKind::Feature => &mut self.features,
            EventKind::Tracking => &mut self.tracking,
        };
        self.handed = self.handed.saturating_add(1);
        match self.intake.hand(event) {
            Handed::Taken => *count = count.saturating_add(1),
            Handed::Oversized => self.over_bound = self.over_bound.saturating_add(1),
            Handed::Refused => {}
        }
    }

    /// Count the request: all its events have been handed over.
    fn end(mut self) -> Taken {
        self.ended = true;
        let left_out = u64::try_from(self.left_out_after.len()).unwrap_or(u64::MAX);
        let oversized = self.over_bound.saturating_add(left_out);
        self.intake
            .count(self.received, self.invalid, self.not_public);
        self.intake.count_oversized(left_out);
        if self.invalid > 0 || self.not_public > 0 || oversized > 0 || self.millis > 0 {
            tracing::debug!(
                events = self.received,
                invalid = self.invalid,
                creation_date_in_milliseconds = self.millis,
                not_public = self.not_public,
                oversized,
                "events of the collector that were not taken as they were"
            );
        }
        Taken {
            received: self.received,
            features: self.features,
            tracking: self.tracking,
        }
    }
}

impl Drop for Handover {
    fn drop(&mut self) {
        if !self.ended {
            let offered = self.left_out_after.iter().filter(|&&at| at < self.handed);
            self.intake
                .count_oversized(u64::try_from(offered.count()).unwrap_or(u64::MAX));
        }
    }
}

/// Decode a large body and hand its events over, on a thread of its own.
fn take(
    body: &[u8],
    set: Result<Option<Arc<FlagSetState>>, Refusal>,
    intake: &Arc<EventIntake>,
    limit: u64,
    left: &AtomicBool,
) -> Result<Taken, CollectError> {
    let (mut handover, events) = Handover::open(body, set, intake, limit)?;
    // as in Go, a request whose client has left takes no more events and is not counted
    let gone = || left.load(Ordering::Relaxed);
    if handover.received > 0 && gone() {
        return Err(CollectError::Unread);
    }
    for event in events {
        if gone() {
            return Err(CollectError::Unread);
        }
        handover.hand(event);
    }
    Ok(handover.end())
}

/// What decides which events of a request are kept.
#[derive(Clone, Copy)]
pub struct Admission<'a> {
    /// The most events.
    pub limit: u64,
    /// Whether the flag set of the caller holds a flag.
    pub has_flag: &'a dyn Fn(&str) -> bool,
    /// Whether an exporter takes events of a kind; the others are checked and not kept.
    pub takes: &'a dyn Fn(EventKind) -> bool,
}

impl fmt::Debug for Admission<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admission")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

/// The events of a request.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Batch {
    /// The events to hand over, in their order.
    pub events: Vec<ClientEvent>,
    /// All events of the request.
    pub received: u64,
    /// Events with a member of the wrong type.
    pub invalid: u64,
    /// Feature events of a flag that the flag set does not hold.
    pub not_public: u64,
    /// Events whose creation date was not in seconds.
    pub millis: u64,
    /// Events left out because the copies of the request used up their room.
    pub oversized: u64,
    /// For each of those, the number of events kept before it.
    left_out_after: Vec<usize>,
    /// An upper bound of the bytes that decoding took besides the body and its text: the names kept for the rule on
    /// repeated names and the copies for the exporters.
    pub held: u64,
}

/// What a decode holds, and what is left for its copies.
struct Tally {
    held: usize,
    copies: usize,
    /// A copy did not fit since this was last looked at.
    cut: bool,
}

impl Tally {
    const fn new(body: usize) -> Self {
        Self {
            held: 0,
            copies: COPY_FLOOR.saturating_add(body.saturating_mul(COPY_FACTOR)),
            cut: false,
        }
    }

    const fn name(&mut self) {
        self.held = self.held.saturating_add(NAME_BYTES);
    }

    /// Take room for a part of a copy; none is left after the first part that does not fit.
    const fn copy(&mut self, bytes: usize) -> bool {
        if let Some(left) = self.copies.checked_sub(bytes) {
            self.copies = left;
            self.held = self.held.saturating_add(bytes);
            true
        } else {
            self.copies = 0;
            self.cut = true;
            false
        }
    }
}

/// The shape of the body of a collector request, for the `OpenAPI` document.
///
/// The relay reads the body with [`decode_events`]; an event with a member of the wrong type is left out, not
/// refused. A test holds the two together.
///
/// # Examples
///
/// ```
/// use semaffore_http::CollectRequest;
/// use utoipa::ToSchema as _;
///
/// assert_eq!(CollectRequest::name(), "collectorRequest");
/// ```
#[derive(utoipa::ToSchema)]
#[schema(as = collectorRequest, description = "The events and the metadata. An event with a member of the wrong type is left out.")]
pub struct CollectRequest {
    /// Takes the place of the metadata of every feature event.
    #[schema(value_type = Object, required = false)]
    pub meta: Option<BTreeMap<String, String>>,
    /// The events.
    pub events: Vec<Option<CollectEvent>>,
}

/// One event of a collector request: a feature event, or a tracking event with `kind: tracking`.
///
/// # Examples
///
/// ```
/// use semaffore_http::CollectEvent;
/// use utoipa::ToSchema as _;
///
/// assert_eq!(CollectEvent::name(), "CollectEvent");
/// ```
#[derive(utoipa::ToSchema)]
#[schema(description = "A feature event, or a tracking event with the kind `tracking`")]
pub struct CollectEvent {
    /// `tracking` for a tracking event.
    pub kind: Option<String>,
    /// `user` or `anonymousUser`.
    #[schema(rename = "contextKind")]
    pub context_kind: Option<String>,
    /// The targeting key.
    #[schema(rename = "userKey")]
    pub user_key: Option<String>,
    /// The flag, or the name of the tracking event.
    pub key: Option<String>,
    /// Unix seconds.
    #[schema(rename = "creationDate")]
    pub creation_date: Option<i64>,
    /// The variation that was served (feature).
    pub variation: Option<String>,
    /// The version of the flag (feature).
    pub version: Option<String>,
    /// Where the evaluation was made (feature).
    pub source: Option<String>,
    /// Whether the default value of the client was served (feature).
    pub default: Option<bool>,
    /// The value that was served (feature).
    #[schema(value_type = Option<Value>)]
    pub value: Option<Value>,
    /// The metadata of the event (feature).
    #[schema(value_type = Option<Object>)]
    pub metadata: Option<BTreeMap<String, String>>,
    /// The evaluation context (tracking).
    #[schema(rename = "evaluationContext", value_type = Option<Object>)]
    pub evaluation_context: Option<BTreeMap<String, String>>,
    /// The details of the event (tracking).
    #[schema(rename = "trackingEventDetails", value_type = Option<Object>)]
    pub tracking_event_details: Option<BTreeMap<String, String>>,
}

/// Take the events of the evaluations that a provider made itself.
///
/// The key, the body and the events are checked before anything is kept.
#[utoipa::path(
    post,
    path = COLLECT,
    tag = EVALUATION_TAG,
    request_body(content = CollectRequest, content_type = "application/json", description = "The events and the metadata"),
    responses(
        (status = 200, description = "The events are taken", body = Answer),
        (status = 400, description = "No list of events", body = Message),
        (status = 401, description = "No key, or a wrong one", body = Refused),
        (status = 408, description = "The body did not arrive in time", body = Message),
        (status = 413, description = "Over a limit", body = Message),
        (status = 500, description = "Internal server error", body = Message),
        (status = 503, description = "Too busy", body = Message),
    ),
    security(("ApiKeyAuth" = []), ("XApiKeyAuth" = []), ()),
)]
// the errors: the key opens no flag set, the body is over a limit, late or missing, or is no list of events
async fn collect(
    State(state): State<AppState>,
    trace: Option<Extension<Trace>>,
    request: Request,
) -> Result<Response, CollectError> {
    let (
        Parts {
            headers,
            mut extensions,
            ..
        },
        body,
    ) = request.into_parts();
    let admitted =
        Admitted::of(&mut extensions, &headers, &state.registry).map_err(CollectError::Refused)?;
    let name = admitted.set.as_ref().map_or("", |set| set.name.as_str());
    let limits = state.settings.collector;
    let budget = &state.settings.collector_budget;
    let share = Share {
        set: name,
        limit: limits.body_bytes,
        registry: &state.registry,
    };
    let read = read_body(&headers, body, share, budget);
    let (body, held) = tokio::time::timeout(READ_TIMEOUT, read)
        .await
        .map_err(|_| CollectError::Late)??;
    let mut span = trace
        .map_or_else(Trace::off, |Extension(trace)| trace)
        .child("collectEventData", SpanKind::Internal);
    if !ReadError::is_json(&headers) {
        return Err(CollectError::Invalid);
    }
    let decoding = budget.decode(body.len(), limits.body_bytes).await?;
    // looked up again after the body, which can take long to arrive: a reload may have taken the key away
    let set = Admitted::authenticate(&state.registry.peek(), &headers);
    let intake = Arc::clone(&state.settings.events);
    let left = Left::default();
    let taken = if body.len() <= INLINE_BYTES {
        let (mut handover, events) = Handover::open(&body, set, &intake, limits.events)?;
        if handover.received > 0 && events.is_empty() {
            tokio::task::yield_now().await;
        }
        for event in events {
            // Go asks `ctx.Done()` before each event: here `hyper` can only give the request up while it gives way
            tokio::task::yield_now().await;
            handover.hand(event);
        }
        handover.end()
    } else {
        // the bytes are held by the task, which outlives a request that is given up and is told so by `left`
        let gone = Arc::clone(&left.0);
        let decode = move || {
            let taken = take(&body, set, &intake, limits.events, &gone);
            drop((body, held, decoding));
            taken
        };
        match tokio::task::spawn_blocking(decode).await {
            Ok(taken) => taken?,
            Err(ended) => match ended.try_into_panic() {
                // the panic catch of the main port answers it
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(_) => return Err(CollectError::Unread),
            },
        }
    };
    for (name, count) in [
        ("collectEventData.eventCollectionSize", taken.received),
        ("collectEventData.trackingCollectionSize", taken.tracking),
        ("collectEventData.evaluationCollectionSize", taken.features),
    ] {
        span.set(name, Attr::Int(i64::try_from(count).unwrap_or(i64::MAX)));
    }
    Ok(json_body(
        StatusCode::OK,
        &Answer {
            ingested: taken.features.saturating_add(taken.tracking),
        },
    ))
}

impl MainRoute {
    /// The route of the collector.
    pub(crate) fn collect_route() -> UtoipaMethodRouter<AppState> {
        routes!(collect)
    }
}
