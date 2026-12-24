//! The events that clients send to the data collector: the port [`EventSink`] and the [`EventIntake`] in front of it.
//!
//! Mirrors the hand-off of semaphore `internal/relay/events/dispatcher.go` (`CollectClient`, `admit`) and the bounds of
//! its `exporter/bounds.go`. An event is ingested only when an exporter of its kind took it. This relay has no such
//! exporter: its one exporter writes usage counts, and semaphore does not count collected events as usage either.
//! Every field of an event was chosen by a client, so nothing of an event is printed or logged.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Map, Value};

/// The largest user key of an event, in bytes (Go `MaxUserKeyBytes`).
const MAX_USER_KEY_BYTES: usize = 1024;
/// The largest other string of an event, in bytes (Go `MaxEventStringBytes`).
pub const MAX_STRING_BYTES: usize = 1024;
/// The most entries of a map or a list of an event (Go `MaxEventMapKeys`).
pub const MAX_ENTRIES: usize = 64;
/// The deepest nesting of the maps of an event (Go `MaxEventNesting`).
const MAX_NESTING: usize = 2;
/// The largest value of a feature event (Go `MaxClientValueBytes`).
pub const MAX_VALUE_BYTES: usize = 64 << 10;
/// The deepest nesting of that value (Go `MaxClientValueDepth`).
pub const MAX_VALUE_DEPTH: usize = 64;
/// What an entry of a map or a list counts for besides its strings (Go `entryOverhead`).
pub const ENTRY_BYTES: usize = 16;

/// The two kinds of event a client sends; an exporter takes one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    /// The evaluation of a flag.
    Feature,
    /// An action of the application.
    Tracking,
}

/// The evaluation of a flag, as a client reports it (Go `exporter.FeatureEvent`).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct FeatureEvent {
    /// The kind as sent: every kind but `tracking` is a feature event.
    pub kind: String,
    /// `user` or `anonymousUser`.
    pub context_kind: String,
    /// The targeting key.
    pub user_key: String,
    /// Unix seconds (UTC).
    pub creation_date: i64,
    /// The flag.
    pub key: String,
    /// The variation that was served.
    pub variation: String,
    /// The value that was served.
    pub value: Value,
    /// Whether the default value of the client was served.
    pub default: bool,
    /// The version of the flag.
    pub version: String,
    /// Where the evaluation was made.
    pub source: String,
    /// The metadata of the request, shared by its events, else the one of the event.
    pub metadata: Option<Arc<Map<String, Value>>>,
}

/// An action of the application (Go `exporter.TrackingEvent`).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct TrackingEvent {
    /// `tracking`.
    pub kind: String,
    /// `user` or `anonymousUser`.
    pub context_kind: String,
    /// The targeting key.
    pub user_key: String,
    /// Unix seconds (UTC).
    pub creation_date: i64,
    /// The name of the event.
    pub key: String,
    /// The evaluation context.
    pub evaluation_context: Option<Map<String, Value>>,
    /// The details of the event.
    pub details: Option<Map<String, Value>>,
}

/// One event of a client.
#[derive(Clone, PartialEq, Eq)]
pub enum ClientEvent {
    /// The evaluation of a flag.
    Feature(Box<FeatureEvent>),
    /// An action of the application.
    Tracking(Box<TrackingEvent>),
}

// the fields are user data: the `Debug` forms name the type and nothing else
impl fmt::Debug for FeatureEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeatureEvent").finish_non_exhaustive()
    }
}

impl fmt::Debug for TrackingEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackingEvent").finish_non_exhaustive()
    }
}

impl fmt::Debug for ClientEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Feature(event) => event.fmt(f),
            Self::Tracking(event) => event.fmt(f),
        }
    }
}

impl ClientEvent {
    /// The kind of exporter that takes the event.
    #[must_use]
    pub const fn kind(&self) -> EventKind {
        match self {
            Self::Feature(_) => EventKind::Feature,
            Self::Tracking(_) => EventKind::Tracking,
        }
    }

    /// Whether every field is within the bounds of an event that a client made (Go `WithinClientBounds`): user key and
    /// strings of 1024 bytes, maps and lists of 64 entries nested twice, a flag value of 64 KiB nested 64 times.
    ///
    /// ```
    /// use semaffore_core::events::{ClientEvent, TrackingEvent};
    ///
    /// let event = |key: String| {
    ///     ClientEvent::Tracking(Box::new(TrackingEvent { key, ..TrackingEvent::default() }))
    /// };
    /// assert!(event("k".repeat(1024)).within_bounds());
    /// assert!(!event("k".repeat(1025)).within_bounds());
    /// ```
    #[must_use]
    pub fn within_bounds(&self) -> bool {
        match self {
            Self::Feature(event) => {
                event.user_key.len() <= MAX_USER_KEY_BYTES
                    && [
                        &event.key,
                        &event.kind,
                        &event.context_kind,
                        &event.variation,
                        &event.version,
                        &event.source,
                    ]
                    .into_iter()
                    .all(|text| text.len() <= MAX_STRING_BYTES)
                    && event
                        .metadata
                        .as_deref()
                        .is_none_or(|entries| map_within(entries, MAX_NESTING))
                    && value_bytes(&event.value, MAX_VALUE_DEPTH)
                        .is_some_and(|bytes| bytes <= MAX_VALUE_BYTES)
            }
            Self::Tracking(event) => {
                event.user_key.len() <= MAX_USER_KEY_BYTES
                    && [&event.key, &event.kind, &event.context_kind]
                        .into_iter()
                        .all(|text| text.len() <= MAX_STRING_BYTES)
                    && [&event.evaluation_context, &event.details]
                        .into_iter()
                        .flatten()
                        .all(|entries| map_within(entries, MAX_NESTING))
            }
        }
    }
}

fn map_within(entries: &Map<String, Value>, depth: usize) -> bool {
    entries.len() <= MAX_ENTRIES
        && entries
            .iter()
            .all(|(name, value)| name.len() <= MAX_STRING_BYTES && value_within(value, depth))
}

fn value_within(value: &Value, depth: usize) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => true,
        Value::String(text) => text.len() <= MAX_STRING_BYTES,
        Value::Array(items) => depth.checked_sub(1).is_some_and(|left| {
            items.len() <= MAX_ENTRIES && items.iter().all(|item| value_within(item, left))
        }),
        Value::Object(entries) => depth
            .checked_sub(1)
            .is_some_and(|left| map_within(entries, left)),
    }
}

/// The size of a value as Go `EventSize` counts it; none when it is nested deeper than `depth`.
fn value_bytes(value: &Value, depth: usize) -> Option<usize> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Some(ENTRY_BYTES),
        Value::String(text) => Some(text.len()),
        Value::Array(items) => {
            let left = depth.checked_sub(1)?;
            items.iter().try_fold(0_usize, |sum, item| {
                Some(
                    sum.saturating_add(ENTRY_BYTES)
                        .saturating_add(value_bytes(item, left)?),
                )
            })
        }
        Value::Object(entries) => {
            let left = depth.checked_sub(1)?;
            entries.iter().try_fold(0_usize, |sum, (name, item)| {
                Some(
                    sum.saturating_add(ENTRY_BYTES)
                        .saturating_add(name.len())
                        .saturating_add(value_bytes(item, left)?),
                )
            })
        }
    }
}

/// Where the events of clients go: the exporters of feature and of tracking events (Go `events.Dispatcher`).
///
/// It is called on the path of a request, so it does not wait: a sink that writes to a store queues the event, in a
/// queue with a bound.
pub trait EventSink: Send + Sync {
    /// Whether an exporter takes events of this kind. An event of a kind that none takes is not kept in memory.
    fn takes(&self, kind: EventKind) -> bool;

    /// Hand one event over and say whether it was taken; a full queue refuses it.
    fn accept(&self, event: ClientEvent) -> bool;
}

/// What became of the events of the data collector since the start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EventCounts {
    /// Events of the requests that were answered with 200 (Go `collect_eval_data_total`).
    pub received: u64,
    /// Events that an exporter took.
    pub ingested: u64,
    /// Events with a member of the wrong type.
    pub invalid: u64,
    /// Feature events of a flag that the flag set of the caller does not hold (Go reason `not_public`).
    pub not_public: u64,
    /// Events over a bound of [`ClientEvent::within_bounds`] (Go reason `oversized`).
    pub oversized: u64,
}

/// What became of an event that was handed to [`EventIntake::hand`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Handed {
    /// An exporter took it.
    Taken,
    /// No exporter takes its kind, or the one that does had no room.
    Refused,
    /// It is over a bound.
    Oversized,
}

/// The way of the events of clients to the exporters, with its counts.
///
/// ```
/// use semaffore_core::events::{EventIntake, EventKind};
///
/// // no exporter of events: nothing is taken
/// assert!(!EventIntake::default().takes(EventKind::Feature));
/// ```
#[derive(Default)]
pub struct EventIntake {
    sink: Option<Arc<dyn EventSink>>,
    received: AtomicU64,
    ingested: AtomicU64,
    invalid: AtomicU64,
    not_public: AtomicU64,
    oversized: AtomicU64,
}

impl fmt::Debug for EventIntake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventIntake")
            .field("sink", &self.sink.is_some())
            .field("counts", &self.counts())
            .finish_non_exhaustive()
    }
}

impl EventIntake {
    /// An intake in front of the exporters of events.
    #[must_use]
    pub fn new(sink: Arc<dyn EventSink>) -> Self {
        Self {
            sink: Some(sink),
            ..Self::default()
        }
    }

    /// Whether an exporter takes events of this kind.
    #[must_use]
    pub fn takes(&self, kind: EventKind) -> bool {
        self.sink.as_ref().is_some_and(|sink| sink.takes(kind))
    }

    /// Hand one event to the exporters and say what became of it. An event over a bound is counted and dropped.
    #[must_use]
    pub fn hand(&self, event: ClientEvent) -> Handed {
        let Some(sink) = self.sink.as_ref().filter(|sink| sink.takes(event.kind())) else {
            return Handed::Refused;
        };
        if !event.within_bounds() {
            self.oversized.fetch_add(1, Ordering::Relaxed);
            return Handed::Oversized;
        }
        if sink.accept(event) {
            self.ingested.fetch_add(1, Ordering::Relaxed);
            Handed::Taken
        } else {
            Handed::Refused
        }
    }

    /// Count the events of one accepted request: all of them, the invalid ones and the ones of a foreign flag.
    pub fn count(&self, received: u64, invalid: u64, not_public: u64) {
        self.received.fetch_add(received, Ordering::Relaxed);
        self.invalid.fetch_add(invalid, Ordering::Relaxed);
        self.not_public.fetch_add(not_public, Ordering::Relaxed);
    }

    /// Count events of one accepted request that were over a bound before they could be handed over.
    pub fn count_oversized(&self, events: u64) {
        self.oversized.fetch_add(events, Ordering::Relaxed);
    }

    /// The counts since the start.
    #[must_use]
    pub fn counts(&self) -> EventCounts {
        EventCounts {
            received: self.received.load(Ordering::Relaxed),
            ingested: self.ingested.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
            not_public: self.not_public.load(Ordering::Relaxed),
            oversized: self.oversized.load(Ordering::Relaxed),
        }
    }
}
