//! The body of an OFREP evaluation request and of a flag configuration request, read as semaphore reads it: `encoding/json` (v2) with `jsonkit.Unmarshal`
//! into `{ "context": map[string]any }`.
//!
//! What that decoder does, and this one with it:
//! - the body is an object, or `null` (an empty request); an array, a string or a number is refused;
//! - a member name that is `context` apart from case, `_` and `-` (`Context`, `CON-TEXT`) is the context;
//! - a repeated member is read into the value the first one made: objects merge member by member (to any depth), a
//!   scalar or a list is replaced, `null` empties it, and a value of another kind than the one already there is
//!   refused;
//! - invalid UTF-8 and a lone surrogate escape (`\ud800`) are read as U+FFFD, in strings and in names.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use semaffore_eval::Context;
use semaffore_rules::num::{float_to_int, is_integral};
use serde::Deserializer as _;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use smallvec::SmallVec;
use thiserror::Error;

const MAX_CONVERT_DEPTH: u8 = 16;

/// A request body that is not a request.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("the request body is not a JSON request")]
pub struct BodyError;

/// The flags a flag configuration request lists (`{"flags":["a"]}`); empty when the body is `null`, has no list or has
/// a `null` one, which asks for every flag. A repeated list replaces the one before.
///
/// # Errors
/// [`BodyError`] when the body is not JSON, is not an object or `null`, or has a list that is not a list of texts.
///
/// # Examples
///
/// ```
/// use semaffore_http::{BodyError, decode_flag_list};
///
/// assert_eq!(decode_flag_list(br#"{"flags":["b","a"]}"#), Ok(vec!["b".to_owned(), "a".to_owned()]));
/// assert_eq!(decode_flag_list(br#"{"flags":3}"#), Err(BodyError));
/// ```
pub fn decode_flag_list(body: &[u8]) -> Result<Vec<String>, BodyError> {
    decode(body, FlagList)
}

/// The evaluation context of a request body and the flags it lists, as the evaluation routes read them: `None` when the
/// body is `null`, has no context or has a `null` one.
///
/// `targetingKey` is the key of the context and is not among its attributes (the key is empty when it is no text).
/// Numbers are read as Go reads them: a whole one is an integer, down to 16 levels. The flags are the `flagList` of the
/// `semaphore` (or `gofeatureflag`) member and are read only with `read_flag_list`; without `allow_date` the
/// `currentDateTime` of that member is dropped. `enrichment` is what the relay adds to every context.
///
/// # Errors
/// [`BodyError`] when the body is not JSON, is not an object or `null`, has a context that is not an object or
/// `null`, or repeats a member with a value of another kind than the one before.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_http::{BodyError, decode_eval_context};
///
/// let body = br#"{"context":{"targetingKey":"user","age":3.0}}"#;
/// let (context, wanted) = decode_eval_context(body, false, false, &Arc::default())?.ok_or(BodyError)?;
/// assert_eq!(context.key, "user");
/// assert_eq!(context.attributes.get("age").and_then(serde_json::Value::as_i64), Some(3));
/// assert!(wanted.is_empty());
/// # Ok::<(), BodyError>(())
/// ```
pub fn decode_eval_context(
    body: &[u8],
    allow_date: bool,
    read_flag_list: bool,
    enrichment: &Arc<Map<String, Value>>,
) -> Result<Option<(Context, BTreeSet<String>)>, BodyError> {
    let slots = decode(body, Top)?;
    let Some(mut slots) = slots else {
        return Ok(None);
    };
    let wanted = if read_flag_list && slots.has_reserved {
        flag_list_of(&slots.attributes)
    } else {
        BTreeSet::new()
    };
    if !allow_date && slots.has_reserved {
        strip_reserved_date(&mut slots.attributes);
    }
    let key = match slots.targeting_key {
        Value::String(key) => key,
        _ => String::new(),
    };
    let anonymous = enrichment
        .get("anonymous")
        .or_else(|| slots.attributes.get("anonymous"))
        == Some(&Value::Bool(true));
    Ok(Some((
        Context {
            key,
            anonymous,
            attributes: slots.attributes,
            enrichment: Arc::clone(enrichment),
        },
        wanted,
    )))
}

/// Fast single-flag variant of [`decode_eval_context`] that allocates only the needed attributes.
///
/// Allocates `targetingKey`, `anonymous`, and the top-level attributes listed in `needed`, while still validating the
/// rest of the JSON body identically. Falls back to [`decode_eval_context`] for repeated, escaped, deeply nested, or
/// wide objects.
///
/// # Errors
/// [`BodyError`] for the exact same invalid inputs as [`decode_eval_context`].
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_http::{BodyError, decode_eval_context_for};
///
/// let body = br#"{"context":{"targetingKey":"user","plan":"pro","unused":{"a":1}}}"#;
/// let needed = [Box::from("plan")];
/// let context = decode_eval_context_for(body, false, &Arc::default(), &needed)?.ok_or(BodyError)?;
/// assert_eq!(context.key, "user");
/// assert_eq!(context.attributes.len(), 1);
/// # Ok::<(), BodyError>(())
/// ```
pub fn decode_eval_context_for(
    body: &[u8],
    allow_date: bool,
    enrichment: &Arc<Map<String, Value>>,
    needed: &[Box<str>],
) -> Result<Option<Context>, BodyError> {
    let text = BodyError::utf8_lossy_per_byte(body);
    let text = BodyError::mend_surrogates(&text);
    let mut fallback = false;
    let mut deserializer = serde_json::Deserializer::from_str(&text);
    let result = (&mut deserializer).deserialize_any(SelectiveTop {
        needed,
        fallback: &mut fallback,
    });
    if fallback {
        return decode_eval_context(body, allow_date, false, enrichment)
            .map(|opt| opt.map(|(ctx, _)| ctx));
    }
    let slots = result.map_err(|_| BodyError)?;
    deserializer.end().map_err(|_| BodyError)?;
    let Some(mut slots) = slots else {
        return Ok(None);
    };
    if !allow_date && slots.has_reserved {
        strip_reserved_date(&mut slots.attributes);
    }
    let key = match slots.targeting_key {
        Value::String(key) => key,
        _ => String::new(),
    };
    let req_anon = if slots.anonymous_value.is_null() {
        slots.attributes.get("anonymous")
    } else {
        Some(&slots.anonymous_value)
    };
    let anonymous = enrichment.get("anonymous").or(req_anon) == Some(&Value::Bool(true));
    Ok(Some(Context {
        key,
        anonymous,
        attributes: slots.attributes,
        enrichment: Arc::clone(enrichment),
    }))
}

#[derive(Default)]
struct SelectiveSlots {
    present: bool,
    has_reserved: bool,
    targeting_key: Value,
    anonymous_value: Value,
    attributes: Map<String, Value>,
}

impl SelectiveSlots {
    fn clear(&mut self) {
        self.present = false;
        self.has_reserved = false;
        self.targeting_key = Value::Null;
        self.anonymous_value = Value::Null;
        self.attributes.clear();
    }
}

fn strip_reserved_date(attributes: &mut Map<String, Value>) {
    for name in ["semaphore", "gofeatureflag"] {
        if let Some(Value::Object(reserved)) = attributes.get_mut(name) {
            reserved.remove("currentDateTime");
        }
    }
}

struct SelectiveTop<'a> {
    needed: &'a [Box<str>],
    fallback: &'a mut bool,
}

impl<'de> Visitor<'de> for SelectiveTop<'_> {
    type Value = Option<SelectiveSlots>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut slots = SelectiveSlots::default();
        let mut saw_context = false;
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            if !is_member(&name, "context") {
                access.next_value::<IgnoredAny>()?;
                continue;
            }
            if saw_context {
                *self.fallback = true;
                return Err(de::Error::custom(""));
            }
            saw_context = true;
            access.next_value_seed(SelectiveContext {
                slots: &mut slots,
                needed: self.needed,
                fallback: self.fallback,
            })?;
        }
        Ok(slots.present.then_some(slots))
    }
}

struct SelectiveContext<'a> {
    slots: &'a mut SelectiveSlots,
    needed: &'a [Box<str>],
    fallback: &'a mut bool,
}

impl<'de> DeserializeSeed<'de> for SelectiveContext<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SelectiveContext<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.slots.clear();
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut access: A) -> Result<(), A::Error> {
        self.slots.present = true;
        let wants_anon = self.needed.iter().any(|want| want.as_ref() == "anonymous");
        let mut seen: SmallVec<[&'de str; 16]> = SmallVec::new();
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            let Cow::Borrowed(borrowed) = name else {
                *self.fallback = true;
                return Err(de::Error::custom(""));
            };
            if seen.len() == 16 || seen.contains(&borrowed) {
                *self.fallback = true;
                return Err(de::Error::custom(""));
            }
            seen.push(borrowed);
            self.read_member(&mut access, borrowed, wants_anon)?;
        }
        Ok(())
    }
}

impl SelectiveContext<'_> {
    fn read_member<'de, A: MapAccess<'de>>(
        &mut self,
        access: &mut A,
        name: &str,
        wants_anon: bool,
    ) -> Result<(), A::Error> {
        if name == "targetingKey" {
            return access.next_value_seed(Merge::new(&mut self.slots.targeting_key, 0));
        }
        if name == "anonymous" && !wants_anon {
            return access.next_value_seed(Merge::new(&mut self.slots.anonymous_value, 0));
        }
        if self.needed.iter().any(|want| want.as_ref() == name) {
            if matches!(name, "semaphore" | "gofeatureflag") {
                self.slots.has_reserved = true;
            }
            let slot = self
                .slots
                .attributes
                .entry(name.to_owned())
                .or_insert(Value::Null);
            return access.next_value_seed(Merge::new(slot, 0));
        }
        access.next_value_seed(ValidateSkip {
            depth: 0,
            fallback: self.fallback,
        })
    }
}

/// Validates a skipped JSON value identically to [`Merge`] without allocating strings or maps.
struct ValidateSkip<'a> {
    depth: u8,
    fallback: &'a mut bool,
}

impl<'de> DeserializeSeed<'de> for ValidateSkip<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl ValidateSkip<'_> {
    fn check_number<E: de::Error>(self, read: &Number) -> Result<(), E> {
        read.as_f64()
            .and_then(|float| normalize_f64(float, self.depth))
            .ok_or_else(|| E::custom("number out of range"))?;
        Ok(())
    }
}

impl<'de> Visitor<'de> for ValidateSkip<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.check_number(&Number::from(v))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.check_number(&Number::from(v))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        normalize_f64(v, self.depth).ok_or_else(|| E::custom("number out of range"))?;
        Ok(())
    }

    fn visit_borrowed_str<E: de::Error>(self, _: &'de str) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_string<E: de::Error>(self, _: String) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let next_depth = self.depth.saturating_add(1);
        while access
            .next_element_seed(ValidateSkip {
                depth: next_depth,
                fallback: self.fallback,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        if self.depth >= MAX_CONVERT_DEPTH {
            *self.fallback = true;
            return Err(de::Error::custom(""));
        }
        let next_depth = self.depth.saturating_add(1);
        let mut seen: SmallVec<[&'de str; 8]> = SmallVec::new();
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            let Cow::Borrowed(borrowed) = name else {
                *self.fallback = true;
                return Err(de::Error::custom(""));
            };
            if seen.len() == 8 || seen.contains(&borrowed) {
                *self.fallback = true;
                return Err(de::Error::custom(""));
            }
            seen.push(borrowed);
            access.next_value_seed(ValidateSkip {
                depth: next_depth,
                fallback: self.fallback,
            })?;
        }
        Ok(())
    }
}

fn flag_list_of(context: &Map<String, Value>) -> BTreeSet<String> {
    let list = |name: &str| {
        context
            .get(name)
            .and_then(|v| v.get("flagList"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>()
            })
    };
    list("semaphore")
        .or_else(|| list("gofeatureflag"))
        .unwrap_or_default()
}

/// Borrows unescaped JSON object keys directly from the input slice; falls back to owned when escaped.
struct BorrowedKey<'de>(Cow<'de, str>);

impl<'de> serde::Deserialize<'de> for BorrowedKey<'de> {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;

        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = BorrowedKey<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string key")
            }

            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(BorrowedKey(Cow::Borrowed(v)))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(BorrowedKey(Cow::Owned(v.to_owned())))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(BorrowedKey(Cow::Owned(v)))
            }
        }

        deserializer.deserialize_str(KeyVisitor)
    }
}

/// Go reads every request number as a float64, at any depth, so an integer beyond 2^53 is rounded; a whole number
/// becomes an integer down to [`MAX_CONVERT_DEPTH`] levels (`convertWholeNumbers`).
fn normalize_f64(v: f64, depth: u8) -> Option<Number> {
    let whole = float_to_int(v).filter(|_| depth <= MAX_CONVERT_DEPTH && is_integral(v));
    whole.map(Number::from).or_else(|| Number::from_f64(v))
}

/// Decoded slots of an evaluation context object.
#[derive(Default)]
struct ContextSlots {
    present: bool,
    targeting_key: Value,
    attributes: Map<String, Value>,
    has_reserved: bool,
}

impl ContextSlots {
    fn clear(&mut self) {
        self.present = false;
        self.targeting_key = Value::Null;
        self.attributes.clear();
        self.has_reserved = false;
    }
}

/// The body: an object or `null`. Reads `{"context": ...}` directly into [`ContextSlots`].
struct Top;

impl<'de> Visitor<'de> for Top {
    type Value = Option<ContextSlots>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut slots = ContextSlots::default();
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            if !is_member(&name, "context") {
                access.next_value::<IgnoredAny>()?;
                continue;
            }
            access.next_value_seed(MergeContext(&mut slots))?;
        }
        Ok(slots.present.then_some(slots))
    }
}

struct MergeContext<'a>(&'a mut ContextSlots);

impl<'de> DeserializeSeed<'de> for MergeContext<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MergeContext<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.0.clear();
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        self.0.present = true;
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            if name == "targetingKey" {
                access.next_value_seed(Merge::new(&mut self.0.targeting_key, 0))?;
            } else {
                if matches!(name.as_ref(), "semaphore" | "gofeatureflag") {
                    self.0.has_reserved = true;
                }
                let slot = self
                    .0
                    .attributes
                    .entry(name.into_owned())
                    .or_insert(Value::Null);
                access.next_value_seed(Merge::new(slot, 0))?;
            }
        }
        Ok(())
    }
}

/// Reads a JSON value into a slot that may hold one already, as v2 reads into the `any` of a map that has the member,
/// normalizing numbers at `depth` in the same pass.
struct Merge<'a> {
    slot: &'a mut Value,
    depth: u8,
}

impl<'a> Merge<'a> {
    const fn new(slot: &'a mut Value, depth: u8) -> Self {
        Self { slot, depth }
    }

    /// `null` takes any kind, otherwise the new value must be of the kind that is there.
    fn put<E: de::Error>(self, value: Value) -> Result<(), E> {
        if self.slot.is_null()
            || std::mem::discriminant(self.slot) == std::mem::discriminant(&value)
        {
            *self.slot = value;
            return Ok(());
        }
        Err(E::custom("a repeated member has another kind of value"))
    }
}

impl<'de> DeserializeSeed<'de> for Merge<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl Merge<'_> {
    /// An integer goes through float64 first, as every number does in Go.
    fn put_whole_or_float<E: de::Error>(self, read: &Number) -> Result<(), E> {
        let number = read
            .as_f64()
            .and_then(|float| normalize_f64(float, self.depth))
            .ok_or_else(|| E::custom("number out of range"))?;
        self.put(Value::Number(number))
    }
}

impl<'de> Visitor<'de> for Merge<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        *self.slot = Value::Null;
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.put(Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.put_whole_or_float(&Number::from(v))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.put_whole_or_float(&Number::from(v))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        let number =
            normalize_f64(v, self.depth).ok_or_else(|| E::custom("number out of range"))?;
        self.put(Value::Number(number))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.put(Value::String(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<(), E> {
        self.put(Value::String(v))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let next_depth = self.depth.saturating_add(1);
        let mut items = Vec::new();
        loop {
            let mut item = Value::Null;
            if access
                .next_element_seed(Merge::new(&mut item, next_depth))?
                .is_none()
            {
                break;
            }
            items.push(item);
        }
        self.put(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        if self.slot.is_null() {
            *self.slot = Value::Object(Map::new());
        }
        let Value::Object(members) = self.slot else {
            return Err(de::Error::custom(
                "a repeated member has another kind of value",
            ));
        };
        let next_depth = self.depth.saturating_add(1);
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            let slot = members.entry(name.into_owned()).or_insert(Value::Null);
            access.next_value_seed(Merge::new(slot, next_depth))?;
        }
        Ok(())
    }
}

fn decode<T>(body: &[u8], shape: impl for<'de> Visitor<'de, Value = T>) -> Result<T, BodyError> {
    let text = BodyError::utf8_lossy_per_byte(body);
    let text = BodyError::mend_surrogates(&text);
    let mut deserializer = serde_json::Deserializer::from_str(&text);
    let request = (&mut deserializer)
        .deserialize_any(shape)
        .map_err(|_| BodyError)?;
    deserializer.end().map_err(|_| BodyError)?;
    Ok(request)
}

/// The code of a `\uXXXX` escape at the start of `text`.
fn unicode_escape(text: &[u8]) -> Option<u32> {
    let digits = text.strip_prefix(b"\\u")?.get(..4)?;
    digits.iter().try_fold(0_u32, |code, digit| {
        let value = char::from(*digit).to_digit(16)?;
        code.checked_mul(16)?.checked_add(value)
    })
}

/// The shape of the body of an OFREP evaluation request, for the `OpenAPI` document.
///
/// The relay reads the body with [`decode_eval_context`], which also takes what this type does not say (other spellings of
/// a name, `null`); a test holds the two together.
///
/// # Examples
///
/// ```
/// use semaffore_http::EvaluationRequest;
/// use utoipa::ToSchema as _;
///
/// assert_eq!(EvaluationRequest::name(), "evaluationRequest");
/// ```
#[derive(utoipa::ToSchema)]
#[schema(as = evaluationRequest, description = "The body of an evaluation request")]
pub struct EvaluationRequest {
    /// The evaluation context of the request.
    pub context: EvaluationContext,
}

/// The evaluation context of a request: the targeting key and any other member.
///
/// # Examples
///
/// ```
/// use semaffore_http::EvaluationContext;
///
/// let context = EvaluationContext { targeting_key: Some("user".to_owned()) };
/// assert_eq!(context.targeting_key.as_deref(), Some("user"));
/// ```
#[derive(utoipa::ToSchema)]
#[schema(description = "The targeting key and any other member")]
pub struct EvaluationContext {
    /// Who the flags are evaluated for.
    #[schema(rename = "targetingKey", nullable = false)]
    pub targeting_key: Option<String>,
}

/// The shape of the body of a flag configuration request, for the `OpenAPI` document.
///
/// The relay reads it with [`decode_flag_list`].
///
/// # Examples
///
/// ```
/// use semaffore_http::{FlagConfigurationRequest, decode_flag_list};
///
/// let request = FlagConfigurationRequest { flags: Some(vec![Some("a".to_owned())]) };
/// assert_eq!(decode_flag_list(br#"{"flags":["a"]}"#).ok(), request.flags.map(|flags| flags.into_iter().flatten().collect()));
/// ```
#[derive(utoipa::ToSchema)]
#[schema(as = flagConfigurationRequest, description = "The flags that are asked for")]
pub struct FlagConfigurationRequest {
    /// The flags to give; every flag when empty.
    pub flags: Option<Vec<Option<String>>>,
}

/// The body of a flag configuration request: an object or `null`.
struct FlagList;

impl<'de> Visitor<'de> for FlagList {
    type Value = Vec<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Vec::new())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut flags = Vec::new();
        while let Some(BorrowedKey(name)) = access.next_key::<BorrowedKey<'de>>()? {
            if is_member(&name, "flags") {
                // a `null` in the list is an empty text, as Go reads it
                flags = access
                    .next_value::<Option<Vec<Option<String>>>>()?
                    .unwrap_or_default()
                    .into_iter()
                    .map(Option::unwrap_or_default)
                    .collect();
            } else {
                access.next_value::<IgnoredAny>()?;
            }
        }
        Ok(flags)
    }
}

/// `encoding/json` v2 with `MatchCaseInsensitiveNames`: case is ignored (including `ſ` -> `s` and `K` -> `k` as Go
/// `strings.EqualFold` does), and so are `_` and `-`.
fn is_member(name: &str, member: &str) -> bool {
    if name.is_ascii() {
        return name
            .bytes()
            .filter(|b| !matches!(b, b'_' | b'-'))
            .map(|b| b.to_ascii_lowercase())
            .eq(member.bytes());
    }
    let folded = name
        .chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .map(|c| match c {
            '\u{017F}' => 's',
            '\u{212A}' => 'k',
            other => other.to_ascii_lowercase(),
        });
    folded.eq(member.chars())
}

impl BodyError {
    /// Every invalid byte is one U+FFFD, as Go decodes a string (`utf8.DecodeRune` gives width 1 for an invalid byte),
    /// where `String::from_utf8_lossy` replaces a cut sequence by one.
    pub(crate) fn utf8_lossy_per_byte(bytes: &[u8]) -> Cow<'_, str> {
        // checked once: a body that is text is borrowed as it is
        let first = match semaffore_core::utf8(bytes) {
            Ok(text) => return Cow::Borrowed(text),
            Err(first) => first,
        };
        let mut out = String::with_capacity(bytes.len());
        let mut rest = bytes;
        let mut error = Some(first);
        while let Some(err) = error.take() {
            let (valid, after) = rest
                .split_at_checked(err.valid_up_to())
                .unwrap_or((rest, &[]));
            out.push_str(&String::from_utf8_lossy(valid));
            let bad = err.error_len().unwrap_or(after.len());
            out.extend(std::iter::repeat_n('\u{FFFD}', bad));
            rest = after.get(bad..).unwrap_or(&[]);
            error = std::str::from_utf8(rest).err();
        }
        out.push_str(&String::from_utf8_lossy(rest));
        Cow::Owned(out)
    }

    /// A surrogate escape that has no partner becomes `�`, as Go reads it; a pair stays. Only strings are looked at.
    pub(crate) fn mend_surrogates(text: &str) -> Cow<'_, str> {
        let bytes = text.as_bytes();
        if memchr::memchr(b'\\', bytes).is_none() || memchr::memmem::find(bytes, b"\\u").is_none() {
            return Cow::Borrowed(text);
        }
        let mut out = String::new();
        let mut copied = 0;
        let (mut i, mut in_string) = (0, false);
        while let Some(rest) = bytes.get(i..) {
            let Some(offset) = memchr::memchr2(b'"', b'\\', rest) else {
                break;
            };
            i = i.saturating_add(offset);
            match bytes.get(i) {
                Some(b'"') => {
                    in_string = !in_string;
                    i = i.saturating_add(1);
                }
                Some(b'\\') if in_string => {
                    let step = mend_surrogate_escape(text, bytes, i, &mut copied, &mut out);
                    i = i.saturating_add(step);
                }
                _ => i = i.saturating_add(1),
            }
        }
        if out.is_empty() {
            return Cow::Borrowed(text);
        }
        out.push_str(text.get(copied..).unwrap_or(""));
        Cow::Owned(out)
    }
}

fn mend_surrogate_escape(
    text: &str,
    bytes: &[u8],
    i: usize,
    copied: &mut usize,
    out: &mut String,
) -> usize {
    let escape = bytes.get(i..).and_then(unicode_escape);
    let is_high = matches!(escape, Some(0xD800..=0xDBFF));
    let has_low_pair = is_high
        && matches!(
            bytes.get(i.saturating_add(6)..).and_then(unicode_escape),
            Some(0xDC00..=0xDFFF)
        );
    let lone = (is_high && !has_low_pair) || matches!(escape, Some(0xDC00..=0xDFFF));
    if lone {
        out.push_str(text.get(*copied..i).unwrap_or(""));
        out.push_str("\\ufffd");
        *copied = i.saturating_add(6);
        return 6;
    }
    // a pair keeps both escapes; any other escape keeps the character it escapes
    if is_high { 12 } else { 2 }
}
