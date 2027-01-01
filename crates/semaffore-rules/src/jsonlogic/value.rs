//! The values of an evaluation and how they are compared.

use serde_json::Value;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Deref;
use std::rc::Rc;

use super::budget::{Budget, add, json_weight};
use super::compile::format_number;
use super::{Cmp, SLOT_BYTES};
use crate::eval::EvalError;
use crate::num::{float_to_int, go_parse_float};

/// A text: borrowed from the document or the context, or made while evaluating (shared, so a copy costs nothing).
#[derive(Debug, Clone)]
pub(super) enum Text<'a> {
    Borrowed(&'a str),
    Made(Rc<str>),
}

impl Text<'_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Made(text) => text,
        }
    }
}

impl Deref for Text<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for Text<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

/// An array or an object: borrowed from the document or the context, or made while evaluating (`set`).
#[derive(Debug, Clone)]
pub(super) enum Doc<'a> {
    Borrowed(&'a Value),
    Made(Rc<Value>),
}

impl<'a> Doc<'a> {
    /// The value, when it is borrowed from the document or the context.
    const fn borrowed(&self) -> Option<&'a Value> {
        match self {
            Self::Borrowed(value) => Some(value),
            Self::Made(_) => None,
        }
    }
}

impl Deref for Doc<'_> {
    type Target = Value;

    fn deref(&self) -> &Value {
        match self {
            Self::Borrowed(value) => value,
            Self::Made(value) => value,
        }
    }
}

/// A value while evaluating: scalars by value, texts and containers borrowed from the document or the context, or
/// shared when made here. A copy of a value never copies its content.
#[derive(Debug, Clone)]
pub(super) enum Val<'a> {
    Null,
    Bool(bool),
    Num(f64),
    Str(Text<'a>),
    /// An array or an object.
    Json(Doc<'a>),
    /// An array made while evaluating.
    List(Rc<[Self]>),
    /// The whole context (`{"var": ""}`).
    Data,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Null,
    Bool,
    Num,
    Str,
    Obj,
    Arr,
}

/// The elements of an array, in place.
#[derive(Clone, Copy)]
pub(super) enum Elems<'x> {
    Raw(&'x [Value]),
    Vals(&'x [Val<'x>]),
}

impl<'x> Elems<'x> {
    pub(super) const fn len(&self) -> usize {
        match self {
            Self::Raw(list) => list.len(),
            Self::Vals(list) => list.len(),
        }
    }

    fn get(&self, index: usize) -> Option<Cow<'x, Val<'x>>> {
        match self {
            Self::Raw(list) => list.get(index).map(|v| Cow::Owned(Val::from_json(v))),
            Self::Vals(list) => list.get(index).map(Cow::Borrowed),
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = Cow<'x, Val<'x>>> {
        let this = *self;
        (0..this.len()).filter_map(move |index| this.get(index))
    }
}

fn float_eq(left: f64, right: f64) -> bool {
    left.partial_cmp(&right) == Some(Ordering::Equal)
}

/// Go `strconv.ParseFloat` as the library uses it: a text that is not a number is `None`.
fn parse_float(text: &str) -> Option<f64> {
    go_parse_float(text)
}

fn child_of<'v>(container: &'v Value, part: &str) -> Option<&'v Value> {
    match container {
        Value::Object(map) => map.get(part),
        Value::Array(list) => {
            let position = float_to_int(parse_float(part)?.trunc())?;
            list.get(usize::try_from(position).ok()?)
        }
        _ => None,
    }
}

impl<'a> Val<'a> {
    /// A value of the document or the context, borrowed.
    pub(super) fn from_json(value: &'a Value) -> Self {
        match value {
            Value::Array(_) | Value::Object(_) => Self::Json(Doc::Borrowed(value)),
            Value::String(s) => Self::Str(Text::Borrowed(s)),
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
        }
    }

    /// A value copied out of a document made while evaluating.
    fn from_made(value: &Value, budget: &Budget) -> Self {
        match value {
            Value::Array(_) | Value::Object(_) => Self::made_doc(value.clone(), budget),
            Value::String(s) => Self::made_text(s, budget),
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
        }
    }

    pub(super) fn made_text(text: &str, budget: &Budget) -> Self {
        budget.made::<u8>(text.len());
        Self::Str(Text::Made(Rc::from(text)))
    }

    pub(super) fn made_doc(value: Value, budget: &Budget) -> Self {
        // only for `Usage::built`: a request does not pay for the walk
        if cfg!(debug_assertions) {
            add(&budget.built, json_weight(&value, usize::MAX));
        }
        Self::Json(Doc::Made(Rc::new(value)))
    }

    pub(super) fn list(items: Vec<Self>, budget: &Budget) -> Self {
        budget.made::<Self>(items.len());
        Self::List(Rc::from(items))
    }

    /// What a copy of this value in a document costs, in bytes (stops growing past `cap`).
    pub(super) fn weight(&self, cap: usize) -> usize {
        match self {
            Self::Str(text) => SLOT_BYTES.saturating_add(text.len()),
            Self::Json(doc) => json_weight(doc, cap),
            Self::List(list) => {
                let mut total = SLOT_BYTES;
                for item in list.iter() {
                    total = total.saturating_add(item.weight(cap));
                    if total > cap {
                        break;
                    }
                }
                total
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Data => SLOT_BYTES,
        }
    }

    /// As JSON, for building an object; a number that is not finite becomes `null`.
    pub(super) fn to_json(&self) -> Value {
        match self {
            Self::Null | Self::Data => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Num(n) => serde_json::Number::from_f64(*n).map_or(Value::Null, Value::Number),
            Self::Str(s) => Value::String(s.to_string()),
            Self::Json(value) => (**value).clone(),
            Self::List(list) => Value::Array(list.iter().map(Self::to_json).collect()),
        }
    }

    /// The element or member `part` of an array or an object.
    pub(super) fn child(&self, part: &str, budget: &Budget) -> Result<Option<Self>, EvalError> {
        match self {
            Self::Json(doc @ Doc::Borrowed(_)) => Ok(doc
                .borrowed()
                .and_then(|container| child_of(container, part))
                .map(Self::from_json)),
            Self::Json(Doc::Made(container)) => match child_of(container, part) {
                Some(found) => {
                    budget.copy(found)?;
                    Ok(Some(Self::from_made(found, budget)))
                }
                None => Ok(None),
            },
            Self::List(list) => {
                let Some(position) = parse_float(part)
                    .and_then(|n| float_to_int(n.trunc()))
                    .and_then(|n| usize::try_from(n).ok())
                else {
                    return Ok(None);
                };
                Ok(list.get(position).cloned())
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => Ok(None),
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::Null => Kind::Null,
            Self::Bool(_) => Kind::Bool,
            Self::Num(_) => Kind::Num,
            Self::Str(_) => Kind::Str,
            Self::Json(_) | Self::List(_) => {
                if self.is_array() {
                    Kind::Arr
                } else {
                    Kind::Obj
                }
            }
            Self::Data => Kind::Obj,
        }
    }

    fn is_array(&self) -> bool {
        match self {
            Self::Json(doc) => matches!(**doc, Value::Array(_)),
            Self::List(_) => true,
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => false,
        }
    }

    /// The elements, in place, when this is an array.
    pub(super) fn elems(&self) -> Option<Elems<'_>> {
        match self {
            Self::Json(doc) => match &**doc {
                Value::Array(list) => Some(Elems::Raw(list)),
                _ => None,
            },
            Self::List(list) => Some(Elems::Vals(list)),
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => None,
        }
    }

    /// The elements as a list of values, when this is an array; the list costs `budget`.
    pub(super) fn items(&self, budget: &Budget) -> Result<Option<Vec<Self>>, EvalError> {
        let items = match self {
            Self::Json(doc @ Doc::Borrowed(_)) => match doc.borrowed() {
                Some(Value::Array(list)) => {
                    budget.slots(list.len())?;
                    Some(list.iter().map(Self::from_json).collect())
                }
                _ => None,
            },
            Self::Json(Doc::Made(container)) => match &**container {
                Value::Array(list) => {
                    budget.copy(container)?;
                    Some(
                        list.iter()
                            .map(|item| Self::from_made(item, budget))
                            .collect(),
                    )
                }
                _ => None,
            },
            Self::List(list) => {
                budget.slots(list.len())?;
                Some(list.to_vec())
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => None,
        };
        budget.made::<Self>(items.as_ref().map_or(0, Vec::len));
        Ok(items)
    }

    /// `javascript.IsTrue`.
    pub(super) fn is_true(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            Self::Num(n) => !n.is_nan() && !float_eq(*n, 0.0),
            Self::Str(s) => !s.is_empty(),
            Self::Json(json) => match &**json {
                Value::Array(list) => !list.is_empty(),
                Value::Object(map) => !map.is_empty(),
                _ => false,
            },
            Self::Null => false,
            Self::List(list) => !list.is_empty(),
            Self::Data => true,
        }
    }

    /// `javascript.ToNumber`.
    pub(super) fn number(&self) -> f64 {
        match self {
            Self::Null => 0.0,
            Self::Bool(b) => f64::from(u8::from(*b)),
            Self::Num(n) => *n,
            Self::Str(s) => {
                if s.trim().is_empty() {
                    0.0
                } else {
                    parse_float(s).unwrap_or(f64::NAN)
                }
            }
            Self::Json(_) | Self::List(_) | Self::Data => f64::NAN,
        }
    }

    /// The library's `toString`: a number or a string; a failure for the rest.
    pub(super) fn text(&self) -> Result<Cow<'_, str>, EvalError> {
        match self {
            Self::Num(n) => Ok(Cow::Owned(format_number(*n))),
            Self::Null => Ok(Cow::Borrowed("")),
            Self::Str(s) => Ok(Cow::Borrowed(s.as_str())),
            Self::Bool(_) | Self::Json(_) | Self::List(_) | Self::Data => Err(EvalError::JsonLogic),
        }
    }

    /// The library's `toText`, for `cat` and `substr`: `toJSString`, but `null` is the empty text.
    pub(super) fn to_text(&self, budget: &Budget) -> Result<Cow<'_, str>, EvalError> {
        match self {
            Self::Null => Ok(Cow::Borrowed("")),
            Self::Str(s) => Ok(Cow::Borrowed(s.as_str())),
            Self::Bool(_) | Self::Num(_) | Self::Json(_) | Self::List(_) | Self::Data => {
                self.js_string(budget).map(Cow::Owned)
            }
        }
    }

    /// The library's `toJSString`.
    fn js_string(&self, budget: &Budget) -> Result<String, EvalError> {
        match self {
            Self::Null => Ok("null".to_owned()),
            Self::Bool(b) => Ok(b.to_string()),
            Self::Num(n) => {
                let text = format_number(*n);
                budget.produce(text.len())?;
                budget.made::<u8>(text.len());
                Ok(text)
            }
            Self::Str(s) => {
                budget.produce(s.len())?;
                budget.made::<u8>(s.len());
                Ok(s.to_string())
            }
            Self::Data => Ok("[object Object]".to_owned()),
            Self::Json(_) | Self::List(_) => {
                let Some(elems) = self.elems() else {
                    return Ok("[object Object]".to_owned());
                };
                budget.touch(elems.len())?;
                let mut parts = Vec::new();
                for item in elems.iter() {
                    parts.push(if matches!(*item, Val::Null) {
                        String::new()
                    } else {
                        item.js_string(budget)?
                    });
                }
                // the whole text is copied again at every level of nesting: charged before it is built
                let commas = parts.len().saturating_sub(1);
                budget.produce(
                    parts
                        .iter()
                        .map(String::len)
                        .fold(commas, usize::saturating_add),
                )?;
                let text = parts.join(",");
                budget.made::<String>(parts.len());
                budget.made::<u8>(text.len());
                Ok(text)
            }
        }
    }
}

/// The bytes of a text value, 0 for the others.
pub(super) fn text_len(value: &Val<'_>) -> usize {
    match value {
        Val::Str(text) => text.len(),
        Val::Null | Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data => 0,
    }
}

/// `equals` of the library.
fn equals(a: &Val<'_>, b: &Val<'_>) -> bool {
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Null, _) | (_, Val::Null) => false,
        (Val::Str(x), Val::Str(y)) => x == y,
        // a pair match: the library compares every other combination as numbers, whatever a new variant is
        _ => float_eq(a.number(), b.number()),
    }
}

/// `less` of the library.
fn less(a: &Val<'_>, b: &Val<'_>) -> bool {
    if let (Val::Str(x), Val::Str(y)) = (a, b) {
        return y.as_bytes() > x.as_bytes();
    }
    b.number().partial_cmp(&a.number()) == Some(Ordering::Greater)
}

/// `lessOrEqual` of the library: not `less || equals`, so `null <= 0` holds while `null == 0` does not.
fn less_or_equal(a: &Val<'_>, b: &Val<'_>) -> bool {
    if let (Val::Str(x), Val::Str(y)) = (a, b) {
        return x.as_str() <= y.as_str();
    }
    a.number() <= b.number()
}

/// `hardEquals` of the library (`===`).
fn hard_equals(a: &Val<'_>, b: &Val<'_>) -> bool {
    if matches!(a, Val::Null) || matches!(b, Val::Null) {
        return matches!((a, b), (Val::Null, Val::Null));
    }
    a.kind() == b.kind() && equals(a, b)
}

/// Go's `a == b` on two interface values: an array or an object on both sides panics.
pub(super) fn same_value(a: &Val<'_>, b: &Val<'_>) -> Result<bool, EvalError> {
    Ok(match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Bool(x), Val::Bool(y)) => x == y,
        (Val::Num(x), Val::Num(y)) => float_eq(*x, *y),
        (Val::Str(x), Val::Str(y)) => x == y,
        // a pair match: `kind` is exhaustive over the variants, so a new one is classed there first
        _ if a.kind() == b.kind() && matches!(a.kind(), Kind::Arr | Kind::Obj) => {
            return Err(EvalError::JsonLogic);
        }
        _ => false,
    })
}

/// `in`: a text contains, or a list holds (a nested pair is a range). Works on the list in place.
pub(super) fn contained(a: &Val<'_>, b: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    if let Val::Str(haystack) = b {
        return in_text(a, haystack.as_str(), budget);
    }
    let Some(list) = b.elems() else {
        return Ok(false);
    };
    budget.touch(list.len())?;
    if let (Val::Str(needle), Elems::Raw(raw)) = (a, list) {
        return str_in_raw(needle.as_str(), raw, budget);
    }
    for element in list.iter() {
        budget.work(text_len(&element).saturating_add(text_len(a)))?;
        if holds_or_spans(&element, a, budget)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Fast path for `needle in [...]` against a raw JSON literal array without `Cow<Val>` wrapping.
fn str_in_raw(needle: &str, raw: &[Value], budget: &Budget) -> Result<bool, EvalError> {
    let needle_val = Val::Str(Text::Borrowed(needle));
    for item in raw {
        if let Value::String(text) = item {
            budget.work(text.len().saturating_add(needle.len()))?;
            if text == needle {
                return Ok(true);
            }
            continue;
        }
        let element = Val::from_json(item);
        budget.work(text_len(&element).saturating_add(needle.len()))?;
        if holds_or_spans(&element, &needle_val, budget)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A text holds the value as text.
fn in_text(a: &Val<'_>, haystack: &str, budget: &Budget) -> Result<bool, EvalError> {
    budget.work(haystack.len())?;
    let needle = match a {
        Val::Str(text) => Cow::Borrowed(text.as_str()),
        Val::Null | Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data => {
            Cow::Owned(a.js_string(budget)?)
        }
    };
    Ok(haystack.contains(needle.as_ref()))
}

/// Whether one element of a list is the value, or is a range that holds it.
fn holds_or_spans(element: &Val<'_>, a: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    if let Some(range) = element.elems() {
        let (Some(low), Some(high)) = (range.get(0), range.get(1)) else {
            return Err(EvalError::JsonLogic);
        };
        budget.skim(text_len(&low).saturating_add(text_len(&high)))?;
        let value = a.number();
        return Ok(value >= low.number() && high.number() >= value);
    }
    if let Val::Num(n) = a {
        return Ok(float_eq(element.number(), *n));
    }
    same_value(element, a)
}

/// The result of the whole document as semaphore reads it (`isJSONLogicTruthy`): false, null, "", 0 and [] are false,
/// and so is a number that is not finite.
pub(super) fn truthy_result(value: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    Ok(match value {
        Val::Null => false,
        Val::Bool(b) => *b,
        Val::Str(s) => !s.is_empty(),
        Val::Num(n) => n.is_finite() && !(float_eq(*n, 0.0) && n.is_sign_positive()),
        Val::Json(json) => match &**json {
            Value::Array(list) => !list.is_empty(),
            _ => true,
        },
        Val::Data => true,
        Val::List(list) => {
            if list.is_empty() {
                return Ok(false);
            }
            for item in list.iter() {
                if !encodable(item, budget)? {
                    return Ok(false);
                }
            }
            true
        }
    })
}

/// Can the value be written as JSON (a number that is not finite cannot).
fn encodable(value: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    budget.touch(1)?;
    Ok(match value {
        Val::Num(n) => n.is_finite(),
        Val::List(list) => {
            for item in list.iter() {
                if !encodable(item, budget)? {
                    return Ok(false);
                }
            }
            true
        }
        Val::Null | Val::Bool(_) | Val::Str(_) | Val::Json(_) | Val::Data => true,
    })
}

pub(super) fn compare(
    op: Cmp,
    left: &Val<'_>,
    right: &Val<'_>,
    budget: &Budget,
) -> Result<bool, EvalError> {
    // both texts are read (compared, or parsed as numbers): charged before the work
    budget.work(text_len(left).saturating_add(text_len(right)))?;
    Ok(match op {
        Cmp::Eq => equals(left, right),
        Cmp::Ne => !equals(left, right),
        Cmp::StrictEq => hard_equals(left, right),
        Cmp::StrictNe => !hard_equals(left, right),
        Cmp::Lt => less(left, right),
        Cmp::Le => less_or_equal(left, right),
        Cmp::Gt => less(right, left),
        Cmp::Ge => less_or_equal(right, left),
        Cmp::In => contained(left, right, budget)?,
    })
}
