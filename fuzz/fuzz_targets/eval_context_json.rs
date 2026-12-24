#![no_main]

//! Fuzz target for `semaffore_http::request::decode_context`, held to `serde_json` where Go reads a body as it does:
//! UTF-8, no lone surrogate escape, no repeated name.

use libfuzzer_sys::fuzz_target;
use semaffore_http::request::decode_context;
use serde::de::IgnoredAny;
use serde_json::{Map, Value};

/// How many names the objects of `value` have.
fn names(value: &Value) -> usize {
    match value {
        Value::Object(map) => map.len() + map.values().map(names).sum::<usize>(),
        Value::Array(items) => items.iter().map(names).sum(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 0,
    }
}

/// How many names a JSON text writes: the colons outside its texts.
fn written_names(text: &str) -> usize {
    let (mut inside, mut escaped, mut count) = (false, false, 0);
    for byte in text.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = inside,
            b'"' => inside = !inside,
            b':' if !inside => count += 1,
            _ => {}
        }
    }
    count
}

fn is_context(name: &str) -> bool {
    name.replace(['_', '-'], "").eq_ignore_ascii_case("context")
}

/// What the body holds, by `serde_json`: `Err` for a body to refuse. `None` where Go has a rule of its own.
fn reference(text: &str) -> Option<Result<Option<Map<String, Value>>, ()>> {
    if serde_json::from_str::<IgnoredAny>(text).is_err() {
        // an escape of half a pair is an error to `serde_json` and U+FFFD to Go
        return (!text.contains("\\u")).then_some(Err(()));
    }
    // a member that is not read may hold a number or a depth that `serde_json` does not take as a value
    let body: Value = serde_json::from_str(text).ok()?;
    if names(&body) != written_names(text) {
        return None;
    }
    let mut members = match body {
        Value::Null => return Some(Ok(None)),
        Value::Object(members) => members
            .into_iter()
            .filter(|(name, _)| is_context(name))
            .map(|(_, value)| value),
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            return Some(Err(()));
        }
    };
    let context = members.next();
    if members.next().is_some() {
        return None;
    }
    Some(match context {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(context)) => Ok(Some(context)),
        Some(Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_)) => Err(()),
    })
}

fuzz_target!(|data: &[u8]| {
    let first = decode_context(data);
    let second = decode_context(data);
    assert_eq!(first, second);
    if let Ok(text) = std::str::from_utf8(data)
        && let Some(want) = reference(text)
    {
        assert_eq!(first.map_err(|_| ()), want);
    }
});
