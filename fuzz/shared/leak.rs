//! Whether an answer holds a word that it must not: an API key, in the `evaluation_request` target.

use std::fmt;

use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

/// Whether `body` holds `word`: in a name or a text of its JSON, else in its bytes.
///
/// The bytes of a JSON body do not tell: a control character is written `\u001f` or `\f`, whose last letter with the
/// text behind it can spell a word.
#[must_use]
pub(crate) fn answer_holds(body: &[u8], word: &str) -> bool {
    let mut reader = serde_json::Deserializer::from_slice(body);
    Holds(word)
        .deserialize(&mut reader)
        .and_then(|held| reader.end().map(|()| held))
        .unwrap_or_else(|_| body.windows(word.len()).any(|part| part == word.as_bytes()))
}

/// Read every name and value as it comes: a `Value` would keep only the last of repeated names.
#[derive(Clone, Copy)]
struct Holds<'w>(&'w str);

impl<'de> DeserializeSeed<'de> for Holds<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, reader: D) -> Result<bool, D::Error> {
        reader.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Holds<'_> {
    type Value = bool;

    fn expecting(&self, told: &mut fmt::Formatter<'_>) -> fmt::Result {
        told.write_str("JSON")
    }

    fn visit_str<E>(self, text: &str) -> Result<bool, E> {
        Ok(text.contains(self.0))
    }

    fn visit_bool<E>(self, _: bool) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_i64<E>(self, _: i64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_u64<E>(self, _: u64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_f64<E>(self, _: f64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_unit<E>(self) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<bool, A::Error> {
        let mut held = false;
        while let Some(item) = items.next_element_seed(self)? {
            held |= item;
        }
        Ok(held)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<bool, A::Error> {
        let mut held = false;
        while let Some(name) = fields.next_key_seed(self)? {
            held |= name | fields.next_value_seed(self)?;
        }
        Ok(held)
    }
}
