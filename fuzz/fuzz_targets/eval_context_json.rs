#![no_main]

//! Fuzz target for `semaffore_http::decode_eval_context`, held to `serde_json` where Go reads a body as it does:
//! UTF-8, no lone surrogate escape, no repeated name.

use std::sync::Arc;

use libfuzzer_sys::fuzz_target;
use semaffore_http::{decode_eval_context, decode_eval_context_for};
use semaffore_rules::num::{float_to_int, is_integral};
use serde::de::IgnoredAny;
use serde_json::{Map, Number, Value};

/// The targeting key and the other members of a context.
type Read = Option<(String, Map<String, Value>)>;

/// Go `convertWholeNumbers` over numbers read as `float64`: a whole one is an integer down to 16 levels.
fn whole(value: &mut Value, depth: u8) {
    match value {
        Value::Number(number) => {
            let Some(float) = number.as_f64() else {
                return;
            };
            let integer = float_to_int(float).filter(|_| depth <= 16 && is_integral(float));
            if let Some(read) = integer
                .map(Number::from)
                .or_else(|| Number::from_f64(float))
            {
                *number = read;
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| whole(item, depth + 1)),
        Value::Object(map) => map.values_mut().for_each(|item| whole(item, depth + 1)),
        Value::Null | Value::Bool(_) | Value::String(_) => {}
    }
}

/// The targeting key apart, and the numbers as Go reads them.
fn split(mut context: Map<String, Value>) -> (String, Map<String, Value>) {
    let key = match context.remove("targetingKey") {
        Some(Value::String(key)) => key,
        _ => String::new(),
    };
    context.values_mut().for_each(|value| whole(value, 0));
    (key, context)
}

fn read(body: &[u8]) -> Result<Read, ()> {
    let read = decode_eval_context(body, true, false, &Arc::default()).map_err(|_| ())?;
    Ok(read.map(|(context, _)| (context.key, context.attributes)))
}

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
fn reference(text: &str) -> Option<Result<Read, ()>> {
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
        Some(Value::Object(context)) => Ok(Some(split(context))),
        Some(Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_)) => Err(()),
    })
}

fuzz_target!(|data: &[u8]| {
    let first = read(data);
    let second = read(data);
    assert_eq!(first, second);
    if let Ok(text) = std::str::from_utf8(data)
        && let Some(want) = reference(text)
    {
        assert_eq!(first, want);
    }
    let needed = [
        Box::from("plan"),
        Box::from("anonymous"),
        Box::from("semaphore"),
        Box::from("gofeatureflag"),
    ];
    let enrichment = Arc::default();
    for allow_date in [false, true] {
        let full = decode_eval_context(data, allow_date, false, &enrichment)
            .map(|opt| opt.map(|(context, _)| context));
        let fast = decode_eval_context_for(data, allow_date, &enrichment, &needed);
        match (full, fast) {
            (Err(_), Err(_)) | (Ok(None), Ok(None)) => {}
            (Ok(Some(want)), Ok(Some(got))) => {
                assert_eq!(got.key, want.key);
                assert_eq!(got.anonymous, want.anonymous);
                for name in &needed {
                    assert_eq!(
                        got.attributes.get(name.as_ref()),
                        want.attributes.get(name.as_ref())
                    );
                }
            }
            (want, got) => {
                panic!("selective mismatch allow_date={allow_date}: want={want:?}, got={got:?}");
            }
        }
    }
});
