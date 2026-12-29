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
use std::fmt;

use serde::Deserializer as _;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use thiserror::Error;

/// A request body that is not a request.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("the request body is not a JSON request")]
pub struct BodyError;

/// The evaluation context of a request body: `None` when the body is `null`, has no context or has a `null` one.
///
/// # Errors
/// [`BodyError`] when the body is not JSON, is not an object or `null`, has a context that is not an object or
/// `null`, or repeats a member with a value of another kind than the one before.
pub fn decode_context(body: &[u8]) -> Result<Option<Map<String, Value>>, BodyError> {
    decode(body, Top)
}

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
/// The relay reads the body with [`decode_context`], which also takes what this type does not say (other spellings of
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

/// The body: an object or `null`.
struct Top;

impl<'de> Visitor<'de> for Top {
    type Value = Option<Map<String, Value>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut context = Value::Null;
        while let Some(name) = access.next_key::<String>()? {
            if !is_member(&name, "context") {
                access.next_value::<IgnoredAny>()?;
                continue;
            }
            access.next_value_seed(Merge(&mut context))?;
            if !matches!(context, Value::Null | Value::Object(_)) {
                return Err(de::Error::custom("the context is not an object"));
            }
        }
        Ok(match context {
            Value::Object(map) => Some(map),
            _ => None,
        })
    }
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
        while let Some(name) = access.next_key::<String>()? {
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

/// `encoding/json` v2 with `MatchCaseInsensitiveNames`: case is ignored, and so are `_` and `-`.
fn is_member(name: &str, member: &str) -> bool {
    name.bytes()
        .filter(|b| !matches!(b, b'_' | b'-'))
        .map(|b| b.to_ascii_lowercase())
        .eq(member.bytes())
}

/// Reads a JSON value into a slot that may hold one already, as v2 reads into the `any` of a map that has the member.
struct Merge<'a>(&'a mut Value);

impl Merge<'_> {
    /// `null` takes any kind, otherwise the new value must be of the kind that is there.
    fn put<E: de::Error>(self, value: Value) -> Result<(), E> {
        if self.0.is_null() || std::mem::discriminant(self.0) == std::mem::discriminant(&value) {
            *self.0 = value;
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

impl<'de> Visitor<'de> for Merge<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        *self.0 = Value::Null;
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.put(Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.put(Value::Number(Number::from(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.put(Value::Number(Number::from(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        let number = Number::from_f64(v).ok_or_else(|| E::custom("number out of range"))?;
        self.put(Value::Number(number))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.put(Value::String(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<(), E> {
        self.put(Value::String(v))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        let mut items = Vec::new();
        loop {
            let mut item = Value::Null;
            if access.next_element_seed(Merge(&mut item))?.is_none() {
                break;
            }
            items.push(item);
        }
        self.put(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<(), A::Error> {
        if self.0.is_null() {
            *self.0 = Value::Object(Map::new());
        }
        let Value::Object(members) = self.0 else {
            return Err(de::Error::custom(
                "a repeated member has another kind of value",
            ));
        };
        while let Some(name) = access.next_key::<String>()? {
            let slot = members.entry(name).or_insert(Value::Null);
            access.next_value_seed(Merge(slot))?;
        }
        Ok(())
    }
}

impl BodyError {
    /// Every invalid byte is one U+FFFD, as Go decodes a string (`utf8.DecodeRune` gives width 1 for an invalid byte),
    /// where `String::from_utf8_lossy` replaces a cut sequence by one.
    pub(crate) fn utf8_lossy_per_byte(bytes: &[u8]) -> Cow<'_, str> {
        // checked once: a body that is text is borrowed as it is
        let first = match std::str::from_utf8(bytes) {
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
        if !text.contains("\\u") {
            return Cow::Borrowed(text);
        }
        let bytes = text.as_bytes();
        let mut out = String::new();
        let mut copied = 0;
        let (mut i, mut in_string) = (0, false);
        while let Some(&byte) = bytes.get(i) {
            match byte {
                b'"' => in_string = !in_string,
                b'\\' if in_string => {
                    let escape = bytes.get(i..).and_then(unicode_escape);
                    let lone = match escape {
                        Some(0xD800..=0xDBFF) => !matches!(
                            bytes.get(i.saturating_add(6)..).and_then(unicode_escape),
                            Some(0xDC00..=0xDFFF)
                        ),
                        Some(0xDC00..=0xDFFF) => true,
                        _ => false,
                    };
                    if lone {
                        out.push_str(text.get(copied..i).unwrap_or(""));
                        out.push_str("\\ufffd");
                        i = i.saturating_add(6);
                        copied = i;
                        continue;
                    }
                    // a pair keeps both escapes; any other escape keeps the character it escapes
                    i = i.saturating_add(if matches!(escape, Some(0xD800..=0xDBFF)) {
                        12
                    } else {
                        2
                    });
                    continue;
                }
                _ => {}
            }
            i = i.saturating_add(1);
        }
        if out.is_empty() {
            return Cow::Borrowed(text);
        }
        out.push_str(text.get(copied..).unwrap_or(""));
        Cow::Owned(out)
    }
}
