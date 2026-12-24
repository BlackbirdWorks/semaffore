//! A marker word in the place of one value of a document: what the readers tell about the document must not hold it.

use semaffore_config::ConfigError;
use yaml_serde::Value;

pub const MARKER: &str = "zqmarkerqz";
/// Lists whose items are secrets: nothing the relay prints may hold one, a refusal by the validation included.
const SECRETS: [&str; 2] = ["apiKeys", "adminKeys"];

/// A document with the marker in the place of one of its values.
pub struct Marked {
    /// The YAML text.
    pub text: String,
    /// The marker stands where a secret goes.
    pub secret: bool,
}

impl Marked {
    /// `text` with one scalar value, chosen by the bytes of the text, replaced. `None` for a text that is not one YAML
    /// document with a value in it. A text with aliases is left alone: copying what they stand for can be very large.
    pub fn of(text: &str) -> Option<Self> {
        if text.contains('*') && text.contains('&') {
            return None;
        }
        let mut document: Value = yaml_serde::from_str(text).ok()?;
        let count = values(&mut document, false, &mut |_, _| {});
        let sum: usize = text.bytes().map(usize::from).sum();
        let wanted = sum.checked_rem(count)?;
        let word = match sum / count % 3 {
            0 => MARKER.to_owned(),
            1 => format!("x, expected {MARKER}"),
            _ => format!("invalid type: {MARKER}, expected {MARKER}, expected x"),
        };
        let (mut at, mut secret) = (0, false);
        values(&mut document, false, &mut |value, is_secret| {
            if at == wanted {
                *value = Value::String(word.clone());
                secret = is_secret;
            }
            at += 1;
        });
        let text = yaml_serde::to_string(&document).ok()?;
        Some(Self { text, secret })
    }

    /// A reading error shows no value of the document. The validation may name a value (a connection, a variation), but
    /// never a secret, and what was read prints no secret.
    pub fn check<T: std::fmt::Debug>(&self, read: &Result<T, ConfigError>) {
        let hidden =
            self.secret || matches!(read, Err(ConfigError::Yaml(_) | ConfigError::Read(_)));
        if !hidden {
            return;
        }
        let error = read.as_ref().err().map(ToString::to_string);
        for told in [error.unwrap_or_default(), format!("{read:?}")] {
            assert!(
                !told.contains(MARKER),
                "a value of the document is shown: {told}"
            );
        }
    }
}

/// Visit every scalar that is a value, not a key, in the order of the document; how many there are.
fn values(value: &mut Value, secret: bool, visit: &mut impl FnMut(&mut Value, bool)) -> usize {
    match value {
        Value::Sequence(items) => items
            .iter_mut()
            .map(|item| values(item, secret, visit))
            .sum(),
        Value::Mapping(map) => map
            .iter_mut()
            .map(|(key, item)| {
                let named = key.as_str().is_some_and(|key| SECRETS.contains(&key));
                // a reference below names where the secret is, it does not hold it
                values(item, named, visit)
            })
            .sum(),
        Value::Tagged(tagged) => values(&mut tagged.value, secret, visit),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            visit(value, secret);
            1
        }
    }
}
