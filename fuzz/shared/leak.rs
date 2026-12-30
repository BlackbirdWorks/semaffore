//! Whether an answer holds a word that it must not: an API key, in the `evaluation_request` target.

use serde_json::Value;

/// Whether `body` holds `word`: in a name or a text of its JSON, else in its bytes.
///
/// The bytes of a JSON body do not tell: a control character is written `\u001f` or `\f`, whose last letter with the
/// text behind it can spell a word.
#[must_use]
pub(crate) fn answer_holds(body: &[u8], word: &str) -> bool {
    serde_json::from_slice(body).map_or_else(
        |_| body.windows(word.len()).any(|part| part == word.as_bytes()),
        |answer| holds(&answer, word),
    )
}

fn holds(answer: &Value, word: &str) -> bool {
    match answer {
        Value::String(text) => text.contains(word),
        Value::Array(items) => items.iter().any(|item| holds(item, word)),
        Value::Object(fields) => fields
            .iter()
            .any(|(name, value)| name.contains(word) || holds(value, word)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}
