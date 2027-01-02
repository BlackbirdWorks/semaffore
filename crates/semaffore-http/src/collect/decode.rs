//! The events of one body, decoded within its share of memory.

use super::{
    Admission, Batch, CollectError, ENTRY_COPY_BYTES, EXACT, INT64_END, ITEM_BYTES, MAX_SECONDS,
    OBJECT_BYTES, PROVIDER_CACHE, TRACKING, Tally,
};
use crate::request::BodyError;
use semaffore_core::ClientEvent;
use semaffore_core::ENTRY_BYTES;
use semaffore_core::EventKind;
use semaffore_core::FeatureEvent;
use semaffore_core::MAX_ENTRIES;
use semaffore_core::MAX_STRING_BYTES;
use semaffore_core::MAX_VALUE_BYTES;
use semaffore_core::MAX_VALUE_DEPTH;
use semaffore_core::TrackingEvent;
use serde::Deserialize;
use serde::Deserializer as _;
use serde::de;
use serde::de::DeserializeSeed;
use serde::de::IgnoredAny;
use serde::de::MapAccess;
use serde::de::SeqAccess;
use serde::de::Visitor;
use serde_json::Map;
use serde_json::Number;
use serde_json::Value;
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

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
pub(super) fn share_metadata(meta: Value, batch: Option<&mut Batch>) {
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
pub(super) fn spells(name: &str, member: &str) -> bool {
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
pub(super) struct Top<'a> {
    pub(super) admission: &'a Admission<'a>,
    pub(super) over: &'a Cell<bool>,
    pub(super) tally: &'a mut Tally,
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
        while let Some(Name(name)) = access.next_key::<Name<'de>>()? {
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
pub(super) struct Events<'a> {
    pub(super) admission: &'a Admission<'a>,
    pub(super) over: &'a Cell<bool>,
    pub(super) tally: &'a mut Tally,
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
pub(super) struct Element<'a, 'e> {
    pub(super) events: &'a mut Events<'e>,
    pub(super) batch: &'a mut Batch,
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
        while let Some(Name(name)) = access.next_key::<Name<'de>>()? {
            fields.read(&name, &mut access, self.events.admission, self.events.tally)?;
        }
        self.batch
            .add(fields, self.events.admission, self.events.tally);
        Ok(())
    }
}

impl Batch {
    /// Leave every feature event out as oversized.
    pub(super) fn drop_features(&mut self) {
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

    pub(super) fn add(&mut self, fields: Fields, admission: &Admission<'_>, tally: &mut Tally) {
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
pub(super) struct WrongType;

/// A member of an event: its last value of the right type, and whether the last value was of another type.
#[derive(Default)]
pub(super) struct Member<T> {
    pub(super) value: T,
    pub(super) wrong: bool,
}

impl<T: Default> Member<T> {
    /// `null` is the empty value.
    pub(super) fn put(&mut self, read: Read, pick: impl FnOnce(Read) -> Result<T, WrongType>) {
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
pub(super) struct Fields {
    pub(super) kind: Member<String>,
    pub(super) context_kind: Member<String>,
    pub(super) user_key: Member<String>,
    pub(super) key: Member<String>,
    pub(super) creation_date: Member<Option<Number>>,
    pub(super) variation: Member<String>,
    pub(super) version: Member<String>,
    pub(super) source: Member<String>,
    pub(super) default: Member<bool>,
    pub(super) metadata: Member<Option<Map<String, Value>>>,
    pub(super) value: Value,
    pub(super) evaluation_context: Member<Option<Map<String, Value>>>,
    pub(super) details: Member<Option<Map<String, Value>>>,
}

impl Fields {
    pub(super) fn read<'de, A: MapAccess<'de>>(
        &mut self,
        name: &str,
        access: &mut A,
        admission: &Admission<'_>,
        tally: &mut Tally,
    ) -> Result<(), A::Error> {
        // fast path exact canonical camelCase names before falling back to Unicode folding
        if let Some(member) = match name {
            "kind" => Some(&mut self.kind),
            "contextKind" => Some(&mut self.context_kind),
            "userKey" => Some(&mut self.user_key),
            "key" => Some(&mut self.key),
            "variation" => Some(&mut self.variation),
            "version" => Some(&mut self.version),
            "source" => Some(&mut self.source),
            _ => None,
        } {
            member.put(access.next_value_seed(Reader::Scalar)?, Read::text);
            return Ok(());
        }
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

    pub(super) const fn common_is_wrong(&self) -> bool {
        self.kind.wrong
            || self.context_kind.wrong
            || self.user_key.wrong
            || self.key.wrong
            || self.creation_date.wrong
    }

    /// The tracking event, and whether its date was not in seconds; none when a member is of the wrong type or the
    /// date is no whole number.
    pub(super) fn tracking(self) -> Option<(ClientEvent, bool)> {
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
    pub(super) fn feature(self) -> Option<(ClientEvent, bool)> {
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
pub(super) struct Date {
    pub(super) unix: i64,
    /// It was a whole number in range.
    pub(super) whole: bool,
}

impl Date {
    pub(super) fn of(number: Option<&Number>) -> Self {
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
    pub(super) const fn seconds(self) -> (i64, bool) {
        let mut unix = self.unix;
        while unix > MAX_SECONDS {
            unix /= 10;
        }
        (unix, unix != self.unix)
    }
}

/// A value as a member takes it.
pub(super) enum Read {
    Null,
    Bool(bool),
    Number(Number),
    Text(String),
    Map(Map<String, Value>),
    /// A value that was read over.
    Skipped,
}

impl Read {
    pub(super) fn text(self) -> Result<String, WrongType> {
        match self {
            Self::Text(text) => Ok(text),
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    pub(super) fn number(self) -> Result<Option<Number>, WrongType> {
        match self {
            Self::Number(number) => Ok(Some(number)),
            Self::Null | Self::Bool(_) | Self::Text(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    pub(super) fn bool(self) -> Result<bool, WrongType> {
        match self {
            Self::Bool(value) => Ok(value),
            Self::Null | Self::Number(_) | Self::Text(_) | Self::Map(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }

    pub(super) fn map(self) -> Result<Option<Map<String, Value>>, WrongType> {
        match self {
            Self::Map(map) => Ok(Some(map)),
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::Text(_) | Self::Skipped => {
                Err(WrongType)
            }
        }
    }
}

/// How a value is read; what is not kept is still checked.
pub(super) enum Reader<'t> {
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
pub(super) enum Kind {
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
pub(super) struct Members<'de> {
    pub(super) kinds: BTreeMap<(u32, Cow<'de, str>), (Kind, usize)>,
    pub(super) objects: u32,
}

/// A member name, borrowed from the body where it has no escape.
#[derive(Deserialize)]
pub(super) struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

/// The copy of a value for an exporter. It goes a little past each bound of
/// [`ClientEvent::within_bounds`] and no further, so what was cut is still found to be over.
pub(super) struct Keep<'k> {
    pub(super) slot: &'k mut Value,
    /// Levels of nesting that may still hold entries.
    pub(super) depth: usize,
    /// The entries of a map or a list.
    pub(super) entries: usize,
    /// The bytes of a string.
    pub(super) text: usize,
    /// The bytes left of the whole value, as `within_bounds` counts them.
    pub(super) room: &'k mut usize,
    /// The room that the value in `slot` took when it was kept, so that it is never gone over to size it.
    pub(super) taken: usize,
}

impl<'k> Keep<'k> {
    pub(super) const fn value(slot: &'k mut Value, room: &'k mut usize) -> Self {
        Self {
            slot,
            depth: MAX_VALUE_DEPTH,
            entries: usize::MAX,
            text: MAX_VALUE_BYTES,
            room,
            taken: 0,
        }
    }

    pub(super) const fn map(slot: &'k mut Value, room: &'k mut usize) -> Self {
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

    pub(super) const fn charge(&mut self, bytes: usize) {
        *self.room = self.room.saturating_sub(bytes);
    }

    /// Give back the room of what is written again. A used up room stays so: what did not fit was not copied.
    pub(super) const fn give_back(&mut self, bytes: usize) {
        if *self.room > 0 {
            *self.room = self.room.saturating_add(bytes);
        }
    }

    /// The copy of an entry of this value, in `slot`.
    pub(super) const fn entry<'a>(&'a mut self, slot: &'a mut Value) -> Keep<'a> {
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
    pub(super) fn make_object(&mut self) {
        if !self.slot.is_object() {
            *self.slot = Value::Object(Map::new());
        }
    }

    /// The name under which the member `name` of this object is copied, with its room taken; none when it is not.
    /// `taken` is the room of what stands under the name, which is left in `merged` when the two are merged.
    pub(super) fn entry_name(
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
    pub(super) fn named_entry(&mut self, name: String, taken: usize) -> Option<Keep<'_>> {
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
    pub(super) const fn has_room(&self, len: usize) -> bool {
        self.depth > 0 && len <= self.entries && *self.room > 0
    }
}

/// The number of the object that a value of kind `kind` is read into: its own, or a new one for `null`.
pub(super) fn object_number<E: de::Error>(
    kind: &mut Kind,
    members: &mut Members<'_>,
) -> Result<u32, E> {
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
pub(super) const fn taken_by(merged: usize, before: usize, after: usize) -> usize {
    merged
        .saturating_add(before.saturating_sub(after))
        .saturating_sub(after.saturating_sub(before))
}

/// Reads a JSON value over what was read before into the same place, with the answers of `Merge` of an evaluation
/// context: `null` takes any kind, otherwise the new value must be of the kind that is there.
pub(super) struct Check<'s, 'k, 'de> {
    pub(super) kind: &'s mut Kind,
    pub(super) members: &'s mut Members<'de>,
    pub(super) tally: &'s mut Tally,
    pub(super) keep: Option<Keep<'k>>,
}

impl Check<'_, '_, '_> {
    pub(super) fn put<E: de::Error>(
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

    pub(super) fn scalar<E: de::Error>(self, kind: Kind, value: Value) -> Result<(), E> {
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
