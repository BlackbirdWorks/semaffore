//! `POST /v1/data/collector`: the evaluations and tracking events that the GO Feature Flag providers send.
//!
//! Port of semaphore `internal/relay/handler/semaphore/collect_eval_data.go` and `collect_events_limit.go`.
//!
//! The body is read up to its limit, then the events one at a time up to theirs: a list over the limit is refused at
//! its first event too many and nothing of it is handed over. An event with a member of the wrong type is counted and
//! left out; an element that is no object, or a number out of range, refuses the request. An event of a kind that no
//! exporter takes is checked and dropped at once, so a request keeps no list of events that go nowhere.

use std::cell::Cell;
use std::fmt;
use std::sync::Arc;

use axum::Extension;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use http_body_util::LengthLimitError;
use semaffore_core::events::{ClientEvent, EventIntake, EventKind, FeatureEvent, TrackingEvent};
use semaffore_core::state::FlagSetState;
use semaffore_core::trace::{Attr, SpanKind, Trace};
use serde::Deserializer as _;
use serde::Serialize;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

use crate::auth::{Admitted, Refusal, authenticate};
use crate::listen::is_late;
use crate::ofrep::{is_json, json_body, refused};
use crate::request::{Merge, mend_surrogates, utf8_lossy_per_byte};
use crate::server::AppState;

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

/// The limits of a request (`server.collector`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The largest body, in bytes (`maxBodySize`).
    pub body_bytes: u64,
    /// The most events (`maxEvents`).
    pub events: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            body_bytes: 16 * 1024 * 1024,
            events: 20_000,
        }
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

#[derive(Serialize)]
struct Message<'a> {
    message: &'a str,
}

impl IntoResponse for CollectError {
    fn into_response(self) -> Response {
        let say = |status, message: &str| json_body(status, &Message { message });
        match self {
            Self::Refused(refusal) => refused(refusal),
            Self::TooLarge => say(StatusCode::PAYLOAD_TOO_LARGE, "Request Entity Too Large"),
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

#[derive(Serialize)]
struct Answer {
    #[serde(rename = "ingestedContentCount")]
    ingested: u64,
}

/// The handler of [`COLLECT`].
///
/// # Errors
/// [`CollectError`] when the key opens no flag set, the body is over a limit, late or missing, or is no list of events.
pub async fn collect(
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
    Admitted::of(&mut extensions, &headers, &state.registry).map_err(CollectError::Refused)?;
    let limits = state.settings.collector;
    let body = read_body(&headers, body, limits.body_bytes).await?;
    let mut span = trace
        .map_or_else(Trace::off, |Extension(trace)| trace)
        .child("collectEventData", SpanKind::Internal);
    if !is_json(&headers) {
        return Err(CollectError::Invalid);
    }
    // looked up again after the body, which can take long to arrive: a reload may have taken the key away
    let set = authenticate(&state.registry.load(), &headers);
    let intake = Arc::clone(&state.settings.events);
    let taken = if body.len() <= INLINE_BYTES {
        take(&body, set, &intake, limits.events)?
    } else {
        match tokio::task::spawn_blocking(move || take(&body, set, &intake, limits.events)).await {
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

async fn read_body(headers: &HeaderMap, body: Body, limit: u64) -> Result<Bytes, CollectError> {
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|bytes| bytes > limit) {
        return Err(CollectError::TooLarge);
    }
    let bytes = to_bytes(body, usize::try_from(limit).unwrap_or(usize::MAX))
        .await
        .map_err(|error| {
            let first: &(dyn std::error::Error + 'static) = &error;
            let mut causes = std::iter::successors(Some(first), |inner| inner.source());
            if causes.any(<dyn std::error::Error>::is::<LengthLimitError>) {
                CollectError::TooLarge
            } else if is_late(&error) {
                CollectError::Late
            } else {
                CollectError::Unread
            }
        })?;
    if bytes.is_empty() {
        return Err(CollectError::Empty);
    }
    Ok(bytes)
}

/// What an accepted request held.
struct Taken {
    received: u64,
    features: u64,
    tracking: u64,
}

/// Decode a body and hand its events over. A body that is refused comes before a key that is, as in Go.
fn take(
    body: &[u8],
    set: Result<Option<Arc<FlagSetState>>, Refusal>,
    intake: &EventIntake,
    limit: u64,
) -> Result<Taken, CollectError> {
    let flags = set.as_ref().ok().and_then(Option::as_ref);
    let admission = Admission {
        limit,
        has_flag: &|key| flags.is_some_and(|set| set.flags.contains_key(key)),
        takes: &|kind| intake.takes(kind),
    };
    let batch = decode_events(body, &admission)?;
    set.map_err(CollectError::Refused)?;
    intake.count(batch.received, batch.invalid, batch.not_public);
    if batch.invalid > 0 || batch.millis > 0 {
        tracing::debug!(
            events = batch.received,
            invalid = batch.invalid,
            creation_date_in_milliseconds = batch.millis,
            "events of the collector that were not taken as they were"
        );
    }
    let mut taken = Taken {
        received: batch.received,
        features: 0,
        tracking: 0,
    };
    for event in batch.events {
        let count = match event.kind() {
            EventKind::Feature => &mut taken.features,
            EventKind::Tracking => &mut taken.tracking,
        };
        if intake.hand(event) {
            *count = count.saturating_add(1);
        }
    }
    Ok(taken)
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
/// use semaffore_http::collect::{Admission, CollectError, decode_events};
///
/// let admission = Admission { limit: 1, has_flag: &|key| key == "f", takes: &|_| true };
/// let batch = decode_events(br#"{"events":[{"kind":"feature","key":"f"}]}"#, &admission);
/// assert_eq!(batch.map(|batch| batch.events.len()), Ok(1));
/// let over = decode_events(br#"{"events":[{"key":"f"},{"key":"f"}]}"#, &admission);
/// assert_eq!(over, Err(CollectError::TooMany(1)));
/// ```
pub fn decode_events(body: &[u8], admission: &Admission<'_>) -> Result<Batch, CollectError> {
    let text = utf8_lossy_per_byte(body);
    let text = mend_surrogates(&text);
    let over = Cell::new(false);
    let mut deserializer = serde_json::Deserializer::from_str(&text);
    let batch = (&mut deserializer)
        .deserialize_any(Top {
            admission,
            over: &over,
        })
        .and_then(|batch| deserializer.end().map(|()| batch));
    match batch {
        _ if over.get() => Err(CollectError::TooMany(admission.limit)),
        Ok(Some(batch)) => Ok(batch),
        Ok(None) | Err(_) => Err(CollectError::Invalid),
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
}

impl<'de> Visitor<'de> for Top<'_> {
    type Value = Option<Batch>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut meta = Value::Null;
        let mut batch = None;
        while let Some(name) = access.next_key::<String>()? {
            if spells(&name, "meta") {
                access.next_value_seed(Merge(&mut meta))?;
                if !matches!(meta, Value::Null | Value::Object(_)) {
                    return Err(de::Error::custom("the metadata is not an object"));
                }
            } else if spells(&name, "events") {
                batch = access.next_value_seed(Events {
                    admission: self.admission,
                    over: self.over,
                })?;
            } else {
                access.next_value::<IgnoredAny>()?;
            }
        }
        if let (Value::Object(meta), Some(batch)) = (meta, batch.as_mut()) {
            // one map for all events: a copy for each would multiply the size of the body by their number
            let meta = Arc::new(meta);
            for event in &mut batch.events {
                if let ClientEvent::Feature(event) = event {
                    event.metadata = Some(Arc::clone(&meta));
                }
            }
        }
        Ok(batch)
    }
}

/// The list of events; none for `null`.
struct Events<'a> {
    admission: &'a Admission<'a>,
    over: &'a Cell<bool>,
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

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut batch = Batch::default();
        while access
            .next_element_seed(Element {
                events: &self,
                batch: &mut batch,
            })?
            .is_some()
        {}
        Ok(Some(batch))
    }
}

/// One element of the list, put into the batch.
struct Element<'a> {
    events: &'a Events<'a>,
    batch: &'a mut Batch,
}

impl<'de> DeserializeSeed<'de> for Element<'_> {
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

impl<'de> Visitor<'de> for Element<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an event")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.batch.add(Fields::default(), self.events.admission);
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let mut fields = Fields::default();
        while let Some(name) = access.next_key::<String>()? {
            fields.read(&name, &mut access)?;
        }
        self.batch.add(fields, self.events.admission);
        Ok(())
    }
}

impl Batch {
    fn add(&mut self, fields: Fields, admission: &Admission<'_>) {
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
            self.events.push(event);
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
    fn read<'de, A: MapAccess<'de>>(&mut self, name: &str, access: &mut A) -> Result<(), A::Error> {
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
            ("metadata", &mut self.metadata),
            ("evaluationContext", &mut self.evaluation_context),
            ("trackingEventDetails", &mut self.details),
        ]
        .into_iter()
        .find(|(member, _)| spells(name, member));
        if let Some((_, member)) = map {
            member.put(access.next_value_seed(Reader::Map)?, Read::map);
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
            access.next_value_seed(Merge(&mut self.value))?;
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
#[derive(Clone, Copy)]
enum Reader {
    /// A string, a number, a bool or `null` is kept.
    Scalar,
    /// An object is kept.
    Map,
    /// Nothing is kept.
    Skip,
}

impl<'de> DeserializeSeed<'de> for Reader {
    type Value = Read;

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<Read, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Reader {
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
            Self::Map | Self::Skip => Read::Skipped,
        })
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Read, A::Error> {
        while access.next_element_seed(Self::Skip)?.is_some() {}
        Ok(Read::Skipped)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Read, A::Error> {
        if matches!(self, Self::Map) {
            let mut object = Value::Null;
            Merge(&mut object).visit_map(access)?;
            return Ok(match object {
                Value::Object(map) => Read::Map(map),
                _ => Read::Skipped,
            });
        }
        while access.next_key::<IgnoredAny>()?.is_some() {
            access.next_value_seed(Self::Skip)?;
        }
        Ok(Read::Skipped)
    }
}
