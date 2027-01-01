//! One document in two spellings: compact JSON, and block YAML with quoted texts.

use std::fmt::Write as _;

use serde_json::Value;

/// The longest key YAML reads without a `?` in front of it is 1024 characters.
const MAX_KEY: usize = 1000;

/// `text` as JSON and as block YAML. `None` for a text that is not one map JSON can carry, or that has aliases (copying
/// what they stand for can be very large).
pub(crate) fn json_and_yaml(text: &str) -> Option<(String, String)> {
    if text.contains('*') && text.contains('&') {
        return None;
    }
    let document: Value = semaffore_config::yaml::from_str(text).ok()?;
    document.as_object()?;
    let (mut json, mut yaml) = (String::new(), String::new());
    write_json(&document, &mut json)?;
    write_yaml(&document, 0, &mut yaml)?;
    Some((json, yaml))
}

/// A double-quoted text that JSON and YAML both read as `text`: what YAML does not take as it is, or folds, is escaped.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for char in text.chars() {
        match char {
            '"' | '\\' => out.extend(['\\', char]),
            '\0'..='\u{1f}'
            | '\u{7f}'..='\u{a0}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{feff}'
            | '\u{fffe}'
            | '\u{ffff}' => {
                let _ = write!(out, "\\u{:04x}", u32::from(char));
            }
            _ => out.push(char),
        }
    }
    out.push('"');
    out
}

fn key(name: &str) -> Option<String> {
    let key = quoted(name);
    (key.len() <= MAX_KEY).then_some(key)
}

fn write_json(value: &Value, out: &mut String) -> Option<()> {
    match value {
        Value::Array(items) => write_json_list(items, out)?,
        Value::Object(map) => write_json_map(map, out)?,
        Value::String(text) => out.push_str(&quoted(text)),
        Value::Null | Value::Bool(_) | Value::Number(_) => out.push_str(&value.to_string()),
    }
    Some(())
}

fn write_json_list(items: &[Value], out: &mut String) -> Option<()> {
    for (index, item) in items.iter().enumerate() {
        out.push(if index == 0 { '[' } else { ',' });
        write_json(item, out)?;
    }
    out.push_str(if items.is_empty() { "[]" } else { "]" });
    Some(())
}

fn write_json_map(map: &serde_json::Map<String, Value>, out: &mut String) -> Option<()> {
    for (index, (name, item)) in map.iter().enumerate() {
        out.push(if index == 0 { '{' } else { ',' });
        out.push_str(&key(name)?);
        out.push(':');
        write_json(item, out)?;
    }
    out.push_str(if map.is_empty() { "{}" } else { "}" });
    Some(())
}

/// The value behind a `:` or a `-`: a scalar on the same line, a list or a map on the lines below.
fn write_yaml(value: &Value, depth: usize, out: &mut String) -> Option<()> {
    let line = format!("\n{}", " ".repeat(depth));
    match value {
        Value::Array(items) if !items.is_empty() => {
            for item in items {
                out.push_str(&line);
                out.push('-');
                write_yaml(item, depth + 1, out)?;
            }
        }
        Value::Object(map) if !map.is_empty() => {
            for (name, item) in map {
                out.push_str(&line);
                out.push_str(&key(name)?);
                out.push(':');
                write_yaml(item, depth + 1, out)?;
            }
        }
        scalar => {
            out.push(' ');
            write_json(scalar, out)?;
        }
    }
    Some(())
}
