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

use crate::server::MainRoute;
use crate::{Admitted, BodyRead, CloseUnread, ReadError, json_body, request::BodyError};
use crate::{EVALUATION_TAG, Refused};
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

use arc_swap::ArcSwap;
use axum::Extension;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt as _;
use semaffore_core::{
    Attr, ClientEvent, ENTRY_BYTES, EventIntake, EventKind, FeatureEvent, FlagSetState, Handed,
    MAX_ENTRIES, MAX_STRING_BYTES, MAX_VALUE_BYTES, MAX_VALUE_DEPTH, Registry, SpanKind, Trace,
    TrackingEvent,
};
use serde::Deserializer as _;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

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

/// The limits of a request (`server.collector`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectLimits {
    /// The largest body, in bytes (`maxBodySize`).
    pub body_bytes: u64,
    /// The most events (`maxEvents`).
    pub events: u64,
}

impl Default for CollectLimits {
    fn default() -> Self {
        Self {
            body_bytes: 16 * 1024 * 1024,
            events: 20_000,
        }
    }
}

/// The bytes that the bodies of the collector may hold at once.
///
/// The buffer of a body being read grows as its bytes arrive, and its capacity is taken from the share of its flag set
/// (`maxBodySize`) and from the total of all sets (four times that) before it grows, so a slow caller can use up the
/// share of its own flag set only. A buffer at least doubles while the shares have room, never past the declared length
/// or the limit; a body longer than its declared length is charged for all that arrives. Not counted: the old buffer while one is moved to a larger one, and a chunk as it arrives. Bodies are
/// decoded, which takes a multiple of their size, at most `maxBodySize` bytes of body at a time; the others wait, and
/// what they wait for is work of this process, never a client.
///
/// ```
/// use semaffore_http::Budget;
///
/// let budget = Budget::default();
/// assert_eq!((budget.free(1024), budget.refused(), budget.waited()), (4096, 0, 0));
/// ```
#[derive(Debug, Default)]
pub struct Budget {
    reading: OnceLock<Arc<Semaphore>>,
    /// The share of each flag set that has sent a body, by its name; swapped whole when one is added, and the shares
    /// of flag sets that are no longer served go then ([`Budget::share`]).
    sets: ArcSwap<BTreeMap<String, Arc<Semaphore>>>,
    rewrites: AtomicU64,
    decoding: OnceLock<Arc<Semaphore>>,
    refused: AtomicU64,
    waited: AtomicU64,
}

/// Whose share of the [`Budget`] a body takes.
#[derive(Clone, Copy)]
struct Share<'a> {
    /// The name of the flag set.
    set: &'a str,
    /// The largest body.
    limit: u64,
    /// What tells the flag sets that are served.
    registry: &'a Registry,
}

/// The bytes a body holds while it is read and decoded.
#[derive(Debug)]
struct Held {
    all: OwnedSemaphorePermit,
    set: OwnedSemaphorePermit,
}

impl Held {
    fn add(held: &mut Option<Self>, more: Self) {
        match held {
            Some(held) => {
                held.all.merge(more.all);
                held.set.merge(more.set);
            }
            None => *held = Some(more),
        }
    }
}

fn semaphore(bytes: u64) -> Arc<Semaphore> {
    let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
    Arc::new(Semaphore::new(bytes.min(Semaphore::MAX_PERMITS)))
}

impl Budget {
    /// Requests refused since the start because the bytes were taken.
    #[must_use]
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Requests that had to wait to be decoded, since the start.
    #[must_use]
    pub fn waited(&self) -> u64 {
        self.waited.load(Ordering::Relaxed)
    }

    /// The bytes not held by a body of any flag set, where `limit` is the largest body.
    #[must_use]
    pub fn free(&self, limit: u64) -> u64 {
        u64::try_from(self.reading(limit).available_permits()).unwrap_or(u64::MAX)
    }

    fn reading(&self, limit: u64) -> &Arc<Semaphore> {
        self.reading
            .get_or_init(|| semaphore(limit.saturating_mul(READ_SHARES)))
    }

    /// The shares that are held: those of the flag sets that have sent a body, without the ones that went.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Budget::default().shares(), 0);
    /// ```
    #[must_use]
    pub fn shares(&self) -> usize {
        self.sets.load().len()
    }

    /// How often the map of the shares was written again, since the start: once for each request that found no share of
    /// its flag set and wrote the map, however many shares that write added or removed.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Budget::default().rewrites(), 0);
    /// ```
    #[must_use]
    pub fn rewrites(&self) -> u64 {
        self.rewrites.load(Ordering::Relaxed)
    }

    /// The share of a flag set. One that is there is read without a lock or an allocation. Adding one also drops the
    /// idle shares (all bytes free) of the flag sets that are no longer served.
    ///
    /// One race is left, for a flag set that was not served when the map was written and whose share looked idle then:
    /// a request that read the old map takes its bytes from the dropped share and keeps to it until it ends
    /// ([`Budget::try_take`]). A later request of that name makes a new share, so for a moment the name has two and may
    /// hold up to twice `maxBodySize`. The bytes of all flag sets together are a separate semaphore, `reading`, which
    /// every take also goes through, so their bound of four times `maxBodySize` holds.
    fn share(&self, of: Share<'_>) -> Arc<Semaphore> {
        if let Some(share) = self.sets.load().get(of.set) {
            return Arc::clone(share);
        }
        let new = semaphore(of.limit);
        let whole = new.available_permits();
        let mut taken = Arc::clone(&new);
        self.sets.rcu(|sets| {
            // asked for anew on each try: a set that another request just added is served in what is published now
            let served = of.registry.peek();
            let mut sets = BTreeMap::clone(sets);
            sets.retain(|name, share| {
                served.told_set(name).is_some() || share.available_permits() < whole
            });
            taken = Arc::clone(
                sets.entry(of.set.to_owned())
                    .or_insert_with(|| Arc::clone(&new)),
            );
            sets
        });
        self.rewrites.fetch_add(1, Ordering::Relaxed);
        taken
    }

    /// Take more for the buffer of a request of the flag set `set` that holds `held`: the first of `sizes` that fits.
    /// Returns what was taken.
    fn take(
        &self,
        share: Share<'_>,
        sizes: [usize; 3],
        held: &mut Option<Held>,
    ) -> Result<usize, CollectError> {
        let taken = sizes
            .into_iter()
            .find(|&bytes| self.try_take(share, bytes, held));
        taken.ok_or_else(|| {
            self.refused.fetch_add(1, Ordering::Relaxed);
            CollectError::Busy
        })
    }

    /// A body that holds bytes takes the rest from the same share, whatever the map says by then: the permits of two
    /// semaphores cannot be merged.
    fn try_take(&self, share: Share<'_>, bytes: usize, held: &mut Option<Held>) -> bool {
        let Ok(bytes) = u32::try_from(bytes) else {
            return false;
        };
        let set = held.as_ref().map_or_else(
            || self.share(share),
            |held| Arc::clone(held.set.semaphore()),
        );
        // both or neither: what one of the two gave is given back at once
        let both = (
            set.try_acquire_many_owned(bytes).ok(),
            Arc::clone(self.reading(share.limit))
                .try_acquire_many_owned(bytes)
                .ok(),
        );
        let (Some(set), Some(all)) = both else {
            return false;
        };
        Held::add(held, Held { all, set });
        true
    }

    /// Wait until a body of `bytes` may be decoded.
    async fn decode(&self, bytes: usize, limit: u64) -> Result<OwnedSemaphorePermit, CollectError> {
        let decoding = Arc::clone(self.decoding.get_or_init(|| semaphore(limit)));
        // a body is never over `limit`, so it fits when the others are done
        let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
        if let Ok(permit) = Arc::clone(&decoding).try_acquire_many_owned(bytes) {
            return Ok(permit);
        }
        self.waited.fetch_add(1, Ordering::Relaxed);
        decoding
            .acquire_many_owned(bytes)
            .await
            .map_err(|_| CollectError::Unread)
    }
}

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
            Self::Busy => say(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable"),
            Self::Late => say(StatusCode::REQUEST_TIMEOUT, "Request Timeout"),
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
        let chunk = chunk.map_err(|error| {
            if BodyRead::is_late(&error) {
                CollectError::Late
            } else {
                CollectError::Unread
            }
        })?;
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

/// The events of a body `{"meta": {...}, "events": [...]}`, read as semaphore reads them.
///
/// The names are matched without case, `_` and `-`; a repeated member is read again and the last one wins; invalid
/// UTF-8 becomes U+FFFD. The metadata of the request takes the place of the metadata of each feature event.
///
/// # Errors
/// [`CollectError::TooMany`] at the first event over the limit, [`CollectError::Invalid`] for a body that is no list
/// of events.
///
/// ```
/// use semaffore_http::{Admission, CollectError, decode_events};
///
/// let admission = Admission { limit: 1, has_flag: &|key| key == "f", takes: &|_| true };
/// let batch = decode_events(br#"{"events":[{"kind":"feature","key":"f"}]}"#, &admission);
/// assert_eq!(batch.map(|batch| batch.events.len()), Ok(1));
/// let over = decode_events(br#"{"events":[{"key":"f"},{"key":"f"}]}"#, &admission);
/// assert_eq!(over, Err(CollectError::TooMany(1)));
/// ```
pub fn decode_events(body: &[u8], admission: &Admission<'_>) -> Result<Batch, CollectError> {
    let text = BodyError::utf8_lossy_per_byte(body);
    let text = BodyError::mend_surrogates(&text);
    let over = Cell::new(false);
    let mut tally = Tally::new(body.len());
    let mut deserializer = serde_json::Deserializer::from_str(&text);
    let batch = (&mut deserializer)
        .deserialize_any(Top {
            admission,
            over: &over,
            tally: &mut tally,
        })
        .and_then(|batch| deserializer.end().map(|()| batch));
    match batch {
        _ if over.get() => Err(CollectError::TooMany(admission.limit)),
        Ok(Some(mut batch)) => {
            batch.held = u64::try_from(tally.held).unwrap_or(u64::MAX);
            Ok(batch)
        }
        Ok(None) | Err(_) => Err(CollectError::Invalid),
    }
}

/// Put the metadata of the request on every feature event of the batch, in place of its own.
fn share_metadata(meta: Value, batch: Option<&mut Batch>) {
    if let (Value::Object(meta), Some(batch)) = (meta, batch) {
        // one map for all events: a copy for each would multiply the size of the body by their number
        let meta = Arc::new(meta);
        for event in &mut batch.events {
            if let ClientEvent::Feature(event) = event {
                event.metadata = Some(Arc::clone(&meta));
            }
        }
    }
}

/// `name` spells `member`: case, `_` and `-` are left out, as `encoding/json/v2` matches the names of a struct. The
/// two letters outside ASCII that fold to one inside count as it, as in `strings.EqualFold`.
fn spells(name: &str, member: &str) -> bool {
    name.chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .map(|c| match c {
            '\u{17F}' => 's',
            '\u{212A}' => 'k',
            _ => c.to_ascii_lowercase(),
        })
        .eq(member.chars().map(|c| c.to_ascii_lowercase()))
}

/// The request: an object; none when it has no list of events.
struct Top<'a> {
    admission: &'a Admission<'a>,
    over: &'a Cell<bool>,
    tally: &'a mut Tally,
}

impl<'de> Visitor<'de> for Top<'_> {
    type Value = Option<Batch>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut meta = Value::Null;
        let mut kind = Kind::Null;
        let mut members = Members::default();
        let mut meta_cut = false;
        let mut room = usize::MAX;
        let keep = (self.admission.takes)(EventKind::Feature);
        let mut batch = None;
        while let Some(name) = access.next_key::<String>()? {
            if spells(&name, "meta") {
                access.next_value_seed(Check {
                    kind: &mut kind,
                    members: &mut members,
                    tally: self.tally,
                    keep: keep.then(|| Keep::map(&mut meta, &mut room)),
                })?;
                meta_cut |= std::mem::take(&mut self.tally.cut);
                if !matches!(kind, Kind::Null | Kind::Object(_)) {
                    return Err(de::Error::custom("the metadata is not an object"));
                }
            } else if spells(&name, "events") {
                batch = access.next_value_seed(Events {
                    admission: self.admission,
                    over: self.over,
                    tally: self.tally,
                })?;
            } else {
                access.next_value::<IgnoredAny>()?;
            }
        }
        if meta_cut && let Some(batch) = batch.as_mut() {
            // every feature event would carry the metadata that did not fit
            batch.drop_features();
        }
        share_metadata(meta, batch.as_mut());
        Ok(batch)
    }
}

/// The list of events; none for `null`.
struct Events<'a> {
    admission: &'a Admission<'a>,
    over: &'a Cell<bool>,
    tally: &'a mut Tally,
}

impl<'de> DeserializeSeed<'de> for Events<'_> {
    type Value = Option<Batch>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Events<'_> {
    type Value = Option<Batch>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list of events")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut batch = Batch::default();
        while access
            .next_element_seed(Element {
                events: &mut self,
                batch: &mut batch,
            })?
            .is_some()
        {}
        Ok(Some(batch))
    }
}

/// One element of the list, put into the batch.
struct Element<'a, 'e> {
    events: &'a mut Events<'e>,
    batch: &'a mut Batch,
}

impl<'de> DeserializeSeed<'de> for Element<'_, '_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        // before the element is read: nothing past the limit is decoded
        if self.batch.received >= self.events.admission.limit {
            self.events.over.set(true);
            return Err(de::Error::custom("too many events"));
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Element<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an event")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.batch
            .add(Fields::default(), self.events.admission, self.events.tally);
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let mut fields = Fields::default();
        while let Some(name) = access.next_key::<String>()? {
            fields.read(&name, &mut access, self.events.admission, self.events.tally)?;
        }
        self.batch
            .add(fields, self.events.admission, self.events.tally);
        Ok(())
    }
}

impl Batch {
    /// Leave every feature event out as oversized.
    fn drop_features(&mut self) {
        let mut kept = 0_usize;
        // for each former number of events kept before a place, the number that stays
        let mut stays = vec![0];
        let mut dropped = Vec::new();
        self.events.retain(|event| {
            let keep = event.kind() != EventKind::Feature;
            if keep {
                kept = kept.saturating_add(1);
            } else {
                dropped.push(kept);
            }
            stays.push(kept);
            keep
        });
        for at in &mut self.left_out_after {
            *at = stays.get(*at).copied().unwrap_or(kept);
        }
        let cut = u64::try_from(dropped.len()).unwrap_or(u64::MAX);
        self.oversized = self.oversized.saturating_add(cut);
        self.left_out_after.append(&mut dropped);
    }

    fn add(&mut self, fields: Fields, admission: &Admission<'_>, tally: &mut Tally) {
        let cut = std::mem::take(&mut tally.cut);
        self.received = self.received.saturating_add(1);
        let tracking = fields.kind.value == TRACKING;
        if !tracking && !(admission.has_flag)(&fields.key.value) {
            self.not_public = self.not_public.saturating_add(1);
            return;
        }
        let built = if tracking {
            fields.tracking()
        } else {
            fields.feature()
        };
        let Some((event, millis)) = built else {
            self.invalid = self.invalid.saturating_add(1);
            return;
        };
        if millis {
            self.millis = self.millis.saturating_add(1);
        }
        if (admission.takes)(event.kind()) {
            if cut {
                self.oversized = self.oversized.saturating_add(1);
                self.left_out_after.push(self.events.len());
            } else {
                self.events.push(event);
            }
        }
    }
}

/// A value of a type that the member does not take.
struct WrongType;

/// A member of an event: its last value of the right type, and whether the last value was of another type.
#[derive(Default)]
struct Member<T> {
    value: T,
    wrong: bool,
}

impl<T: Default> Member<T> {
    /// `null` is the empty value.
    fn put(&mut self, read: Read, pick: impl FnOnce(Read) -> Result<T, WrongType>) {
        let value = if matches!(read, Read::Null) {
            Ok(T::default())
        } else {
            pick(read)
        };
        self.wrong = value.is_err();
        if let Ok(value) = value {
            self.value = value;
        }
    }
}

/// The members of an element, whatever its kind (Go `eventFields`).
#[derive(Default)]
struct Fields {
    kind: Member<String>,
    context_kind: Member<String>,
    user_key: Member<String>,
    key: Member<String>,
    creation_date: Member<Option<Number>>,
    variation: Member<String>,
    version: Member<String>,
    source: Member<String>,
    default: Member<bool>,
    metadata: Member<Option<Map<String, Value>>>,
    value: Value,
    evaluation_context: Member<Option<Map<String, Value>>>,
    details: Member<Option<Map<String, Value>>>,
}

impl Fields {
    fn read<'de, A: MapAccess<'de>>(
        &mut self,
        name: &str,
        access: &mut A,
        admission: &Admission<'_>,
        tally: &mut Tally,
    ) -> Result<(), A::Error> {
        let text = [
            ("kind", &mut self.kind),
            ("contextKind", &mut self.context_kind),
            ("userKey", &mut self.user_key),
            ("key", &mut self.key),
            ("variation", &mut self.variation),
            ("version", &mut self.version),
            ("source", &mut self.source),
        ]
        .into_iter()
        .find(|(member, _)| spells(name, member));
        if let Some((_, member)) = text {
            member.put(access.next_value_seed(Reader::Scalar)?, Read::text);
            return Ok(());
        }
        let map = [
            ("metadata", &mut self.metadata, EventKind::Feature),
            (
                "evaluationContext",
                &mut self.evaluation_context,
                EventKind::Tracking,
            ),
            (
                "trackingEventDetails",
                &mut self.details,
                EventKind::Tracking,
            ),
        ]
        .into_iter()
        .find(|(member, ..)| spells(name, member));
        if let Some((_, member, kind)) = map {
            let keep = (admission.takes)(kind);
            member.put(
                access.next_value_seed(Reader::Map { keep, tally })?,
                Read::map,
            );
            return Ok(());
        }
        if spells(name, "creationDate") {
            self.creation_date
                .put(access.next_value_seed(Reader::Scalar)?, Read::number);
        } else if spells(name, "default") {
            self.default
                .put(access.next_value_seed(Reader::Scalar)?, Read::bool);
        } else if spells(name, "value") {
            self.value = Value::Null;
            // one byte more than a value may have, so a used up room says that it is over
            let mut room = MAX_VALUE_BYTES + 1;
            access.next_value_seed(Check {
                kind: &mut Kind::Null,
                members: &mut Members::default(),
                tally,
                keep: (admission.takes)(EventKind::Feature)
                    .then(|| Keep::value(&mut self.value, &mut room)),
            })?;
            if room == 0 {
                // a filler over the bound; it counts as the copies do
                if tally.copy(MAX_VALUE_BYTES + 1) {
                    self.value = Value::String(" ".repeat(MAX_VALUE_BYTES + 1));
                }
            }
        } else {
            // a number out of range refuses the request here too, which `IgnoredAny` would not see
            access.next_value_seed(Reader::Skip)?;
        }
        Ok(())
    }

    const fn common_is_wrong(&self) -> bool {
        self.kind.wrong
            || self.context_kind.wrong
            || self.user_key.wrong
            || self.key.wrong
            || self.creation_date.wrong
    }

    /// The tracking event, and whether its date was not in seconds; none when a member is of the wrong type or the
    /// date is no whole number.
    fn tracking(self) -> Option<(ClientEvent, bool)> {
        if self.common_is_wrong() || self.evaluation_context.wrong || self.details.wrong {
            return None;
        }
        let date = Date::of(self.creation_date.value.as_ref());
        if !date.whole {
            return None;
        }
        let (creation_date, millis) = date.seconds();
        let event = TrackingEvent {
            kind: self.kind.value,
            context_kind: self.context_kind.value,
            user_key: self.user_key.value,
            creation_date,
            key: self.key.value,
            evaluation_context: self.evaluation_context.value,
            details: self.details.value,
        };
        Some((ClientEvent::Tracking(Box::new(event)), millis))
    }

    /// The feature event, and whether its date was not in seconds; none when a member is of the wrong type.
    fn feature(self) -> Option<(ClientEvent, bool)> {
        if self.common_is_wrong()
            || self.variation.wrong
            || self.version.wrong
            || self.source.wrong
            || self.default.wrong
            || self.metadata.wrong
        {
            return None;
        }
        let (creation_date, millis) = Date::of(self.creation_date.value.as_ref()).seconds();
        let source = if self.source.value.is_empty() {
            PROVIDER_CACHE.to_owned()
        } else {
            self.source.value
        };
        let event = FeatureEvent {
            kind: self.kind.value,
            context_kind: self.context_kind.value,
            user_key: self.user_key.value,
            creation_date,
            key: self.key.value,
            variation: self.variation.value,
            value: self.value,
            default: self.default.value,
            version: self.version.value,
            source,
            metadata: self.metadata.value.map(Arc::new),
        };
        Some((ClientEvent::Feature(Box::new(event)), millis))
    }
}

/// A creation date as Go converts it from a `float64`.
struct Date {
    unix: i64,
    /// It was a whole number in range.
    whole: bool,
}

impl Date {
    fn of(number: Option<&Number>) -> Self {
        let Some(number) = number else {
            return Self {
                unix: 0,
                whole: true,
            };
        };
        if let Some(unix) = number.as_i64().filter(|i| i.unsigned_abs() <= EXACT) {
            return Self { unix, whole: true };
        }
        let float = number.as_f64().unwrap_or(INT64_END);
        let inside = float > -INT64_END && float < INT64_END;
        // out of range is the smallest number, as the conversion of Go gives on amd64
        let unix = if inside {
            format!("{:.0}", float.trunc()).parse().unwrap_or(i64::MIN)
        } else {
            i64::MIN
        };
        Self {
            unix,
            whole: inside && float.fract() == 0.0,
        }
    }

    /// The date in seconds: the first ten digits of a longer one (Go `formatCreationDate`), and whether it was longer.
    const fn seconds(self) -> (i64, bool) {
        let mut unix = self.unix;
        while unix > MAX_SECONDS {
            unix /= 10;
        }
        (unix, unix != self.unix)
    }
}

/// A value as a member takes it.
enum Read {
    Null,
    Bool(bool),
    Number(Number),
    Text(String),
    Map(Map<String, Value>),
    /// A value that was read over.
    Skipped,
}

impl Read {
    fn text(self) -> Result<String, WrongType> {
        match self {
            Self::Text(text) => Ok(text),
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    fn number(self) -> Result<Option<Number>, WrongType> {
        match self {
            Self::Number(number) => Ok(Some(number)),
            Self::Null | Self::Bool(_) | Self::Text(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    fn bool(self) -> Result<bool, WrongType> {
        match self {
            Self::Bool(value) => Ok(value),
            Self::Null | Self::Number(_) | Self::Text(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    fn map(self) -> Result<Option<Map<String, Value>>, WrongType> {
        match self {
            Self::Map(map) => Ok(Some(map)),
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::Text(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }
}

/// How a value is read; what is not kept is still checked.
enum Reader<'t> {
    /// A string, a number, a bool or `null` is kept.
    Scalar,
    /// An object is checked, and copied within its bounds when an exporter takes it.
    Map { keep: bool, tally: &'t mut Tally },
    /// Nothing is kept.
    Skip,
}

impl<'de> DeserializeSeed<'de> for Reader<'_> {
    type Value = Read;

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<Read, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Reader<'_> {
    type Value = Read;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Read, E> {
        Ok(Read::Null)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Read, E> {
        Ok(Read::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Read, E> {
        Ok(Read::Number(Number::from(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Read, E> {
        Ok(Read::Number(Number::from(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Read, E> {
        Number::from_f64(v)
            .map(Read::Number)
            .ok_or_else(|| E::custom("number out of range"))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Read, E> {
        Ok(match self {
            Self::Scalar => Read::Text(v.to_owned()),
            Self::Map { .. } | Self::Skip => Read::Skipped,
        })
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Read, A::Error> {
        while access.next_element_seed(Self::Skip)?.is_some() {}
        Ok(Read::Skipped)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Read, A::Error> {
        if let Self::Map { keep, tally } = self {
            let mut object = Value::Null;
            let mut room = usize::MAX;
            Check {
                kind: &mut Kind::Null,
                members: &mut Members::default(),
                tally,
                keep: keep.then(|| Keep::map(&mut object, &mut room)),
            }
            .visit_map(access)?;
            return Ok(Read::Map(match object {
                Value::Object(map) => map,
                _ => Map::new(),
            }));
        }
        while access.next_key::<IgnoredAny>()?.is_some() {
            access.next_value_seed(Self::Skip)?;
        }
        Ok(Read::Skipped)
    }
}

/// What is left of a value: its kind, and of an object its number in [`Members`]. A list keeps nothing.
#[derive(Clone, Copy, Default)]
enum Kind {
    #[default]
    Null,
    Bool,
    Number,
    Text,
    List,
    Object(u32),
}

/// The kinds of the members of the objects of one value, which is what the rule on a repeated name needs, each with the
/// room that its copy took. One table for
/// all objects: a table for each would cost a node of its own, many times the bytes that the object takes in the body.
#[derive(Default)]
struct Members<'de> {
    kinds: BTreeMap<(u32, Cow<'de, str>), (Kind, usize)>,
    objects: u32,
}

/// A member name, borrowed from the body where it has no escape.
#[derive(Deserialize)]
struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

/// The copy of a value for an exporter. It goes a little past each bound of
/// [`ClientEvent::within_bounds`] and no further, so what was cut is still found to be over.
struct Keep<'k> {
    slot: &'k mut Value,
    /// Levels of nesting that may still hold entries.
    depth: usize,
    /// The entries of a map or a list.
    entries: usize,
    /// The bytes of a string.
    text: usize,
    /// The bytes left of the whole value, as `within_bounds` counts them.
    room: &'k mut usize,
    /// The room that the value in `slot` took when it was kept, so that it is never gone over to size it.
    taken: usize,
}

impl<'k> Keep<'k> {
    const fn value(slot: &'k mut Value, room: &'k mut usize) -> Self {
        Self {
            slot,
            depth: MAX_VALUE_DEPTH,
            entries: usize::MAX,
            text: MAX_VALUE_BYTES,
            room,
            taken: 0,
        }
    }

    const fn map(slot: &'k mut Value, room: &'k mut usize) -> Self {
        // nesting far past `MAX_NESTING`: it is the entries of a level that cost memory
        Self {
            slot,
            depth: MAX_VALUE_DEPTH,
            entries: MAX_ENTRIES,
            text: MAX_STRING_BYTES,
            room,
            taken: 0,
        }
    }

    const fn charge(&mut self, bytes: usize) {
        *self.room = self.room.saturating_sub(bytes);
    }

    /// Give back the room of what is written again. A used up room stays so: what did not fit was not copied.
    const fn give_back(&mut self, bytes: usize) {
        if *self.room > 0 {
            *self.room = self.room.saturating_add(bytes);
        }
    }

    /// The copy of an entry of this value, in `slot`.
    const fn entry<'a>(&'a mut self, slot: &'a mut Value) -> Keep<'a> {
        Keep {
            slot,
            depth: self.depth.saturating_sub(1),
            entries: self.entries,
            text: self.text,
            room: self.room,
            taken: 0,
        }
    }

    /// Make the slot an object, unless it is one already.
    fn make_object(&mut self) {
        if !self.slot.is_object() {
            *self.slot = Value::Object(Map::new());
        }
    }

    /// The name under which the member `name` of this object is copied, with its room taken; none when it is not.
    /// `taken` is the room of what stands under the name, which is left in `merged` when the two are merged.
    fn entry_name(
        &mut self,
        tally: &mut Tally,
        name: &str,
        taken: usize,
        merged: &mut usize,
    ) -> Option<String> {
        let Value::Object(entries) = &*self.slot else {
            return None;
        };
        // nothing is looked up for a repeat once the room is used up
        if tally.cut {
            return None;
        }
        let node = if entries.is_empty() {
            OBJECT_BYTES
        } else {
            ENTRY_COPY_BYTES
        };
        let old = entries.get(name).map(Value::is_object);
        let fits = (old.is_some() || self.has_room(entries.len()))
            && tally.copy(node.saturating_add(name.len()));
        fits.then(|| {
            // the entry is charged again; its value too, except an object
            let entry = ENTRY_BYTES.saturating_add(name.len());
            if let Some(object) = old {
                let value = if object { 0 } else { taken };
                self.give_back(entry.saturating_add(value));
            }
            if old == Some(true) {
                *merged = taken;
            }
            self.charge(entry);
            name.to_owned()
        })
    }

    /// The copy of the entry `name` of this object, which holds `taken` already.
    fn named_entry(&mut self, name: String, taken: usize) -> Option<Keep<'_>> {
        let Keep {
            slot,
            depth,
            entries,
            text,
            room,
            taken: _,
        } = self;
        slot.as_object_mut().map(|map| Keep {
            slot: map.entry(name).or_insert(Value::Null),
            depth: depth.saturating_sub(1),
            entries: *entries,
            text: *text,
            room,
            taken,
        })
    }

    /// Whether one more entry is copied to a value that has `len`.
    const fn has_room(&self, len: usize) -> bool {
        self.depth > 0 && len <= self.entries && *self.room > 0
    }
}

/// The number of the object that a value of kind `kind` is read into: its own, or a new one for `null`.
fn object_number<E: de::Error>(kind: &mut Kind, members: &mut Members<'_>) -> Result<u32, E> {
    match *kind {
        Kind::Object(object) => Ok(object),
        Kind::Null => {
            members.objects = members.objects.saturating_add(1);
            *kind = Kind::Object(members.objects);
            Ok(members.objects)
        }
        Kind::Bool | Kind::Number | Kind::Text | Kind::List => {
            Err(E::custom("a repeated member has another kind of value"))
        }
    }
}

/// The room a merged member takes: what it held, and the difference that the new value made to the room left.
const fn taken_by(merged: usize, before: usize, after: usize) -> usize {
    merged
        .saturating_add(before.saturating_sub(after))
        .saturating_sub(after.saturating_sub(before))
}

/// Reads a JSON value over what was read before into the same place, with the answers of `Merge` of an evaluation
/// context: `null` takes any kind, otherwise the new value must be of the kind that is there.
struct Check<'s, 'k, 'de> {
    kind: &'s mut Kind,
    members: &'s mut Members<'de>,
    tally: &'s mut Tally,
    keep: Option<Keep<'k>>,
}

impl Check<'_, '_, '_> {
    fn put<E: de::Error>(
        self,
        kind: Kind,
        value: impl FnOnce(&mut Keep<'_>, &mut Tally) -> Value,
    ) -> Result<(), E> {
        if !matches!(self.kind, Kind::Null)
            && std::mem::discriminant(self.kind) != std::mem::discriminant(&kind)
        {
            return Err(E::custom("a repeated member has another kind of value"));
        }
        *self.kind = kind;
        if let Some(mut keep) = self.keep {
            *keep.slot = value(&mut keep, self.tally);
        }
        Ok(())
    }

    fn scalar<E: de::Error>(self, kind: Kind, value: Value) -> Result<(), E> {
        self.put(kind, |keep, _| {
            keep.charge(ENTRY_BYTES);
            value
        })
    }
}

impl<'de> DeserializeSeed<'de> for Check<'_, '_, 'de> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Check<'_, '_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        *self.kind = Kind::Null;
        if let Some(mut keep) = self.keep {
            // only an object is still there to give back: the parent did so for the other kinds
            if keep.slot.is_object() {
                keep.give_back(keep.taken);
            }
            keep.charge(ENTRY_BYTES);
            *keep.slot = Value::Null;
        }
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.scalar(Kind::Bool, Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.scalar(Kind::Number, Value::Number(Number::from(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.scalar(Kind::Number, Value::Number(Number::from(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        let number = Number::from_f64(v).ok_or_else(|| E::custom("number out of range"))?;
        self.scalar(Kind::Number, Value::Number(number))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.put(Kind::Text, |keep, tally| {
            keep.charge(v.len());
            // past the bound by at least one byte, on a character boundary
            let cut = v.floor_char_boundary(keep.text.saturating_add(4));
            let copy = v.get(..cut).unwrap_or(v);
            if tally.copy(copy.len()) {
                Value::String(copy.to_owned())
            } else {
                Value::Null
            }
        })
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let mut keep = self.keep;
        let mut items = Vec::new();
        loop {
            let mut item = Value::Null;
            let tally = &mut *self.tally;
            let copy = keep
                .as_mut()
                .filter(|keep| !tally.cut && keep.has_room(items.len()));
            // the room before the entry, given back when there is no further entry
            let before = copy.as_ref().map(|keep| *keep.room);
            let copied = copy.is_some();
            let seed = Check {
                kind: &mut Kind::Null,
                members: &mut Members::default(),
                tally: &mut *self.tally,
                keep: copy.map(|keep| {
                    keep.charge(ENTRY_BYTES);
                    keep.entry(&mut item)
                }),
            };
            if access.next_element_seed(seed)?.is_none() {
                if let (Some(before), Some(keep)) = (before, keep.as_mut()) {
                    *keep.room = before;
                }
                break;
            }
            if copied && self.tally.copy(ITEM_BYTES) {
                items.push(item);
            }
        }
        let seed = Check {
            kind: self.kind,
            members: self.members,
            tally: self.tally,
            keep,
        };
        seed.put(Kind::List, |_, _| Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let object = object_number(self.kind, self.members)?;
        let mut keep = self.keep;
        if let Some(keep) = keep.as_mut() {
            keep.make_object();
        }
        while let Some(Name(name)) = access.next_key::<Name<'de>>()? {
            let member = (object, name);
            let known = self.members.kinds.get(&member).copied();
            if known.is_none() {
                self.tally.name();
            }
            let (mut kind, mut taken) = known.unwrap_or_default();
            // what an object already holds under this name: the new one is merged into it
            let mut merged = 0;
            let copy = keep.as_mut().and_then(|keep| {
                keep.entry_name(self.tally, member.1.as_ref(), taken, &mut merged)
            });
            let before = keep.as_ref().map_or(0, |keep| *keep.room);
            let copied = copy.is_some();
            let entry = match (copy, keep.as_mut()) {
                (Some(copy), Some(keep)) => keep.named_entry(copy, merged),
                _ => None,
            };
            access.next_value_seed(Check {
                kind: &mut kind,
                members: &mut *self.members,
                tally: &mut *self.tally,
                keep: entry,
            })?;
            if copied && let Some(keep) = keep.as_ref() {
                taken = taken_by(merged, before, *keep.room);
            }
            self.members.kinds.insert(member, (kind, taken));
        }
        Ok(())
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
    let (body, held) = read_body(&headers, body, share, budget).await?;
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
