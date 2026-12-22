//! A JSON text into the tree the YAML events build, as semaphore's `jsonTree` does (`flagspec`): semaphore reads a
//! document that is one JSON value with its JSON reader whatever the file is called, and that reader takes control
//! characters and lone surrogates in strings and keeps the written text of a number. Reading and checking the text is
//! the work of `serde_json`.

use std::fmt;

use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::{Id, Node, Scalar, ScalarStyle, TOO_BIG, Tree};
use crate::error::{ConfigError, ReadFault};

/// `maxDepth` of `flagspec`: the root is at depth 0.
const MAX_DEPTH: usize = 200;

/// Whether `text` is one JSON value (`validJSON`).
pub(in crate::flags) fn is_json(text: &str) -> bool {
    serde_json::from_str::<IgnoredAny>(text).is_ok()
}

/// A JSON string. A surrogate without its pair becomes one U+FFFD, as in Go.
struct Text(String);

impl<'de> Deserialize<'de> for Text {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;
        impl Visitor<'_> for Bytes {
            type Value = Text;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }

            fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Text, E> {
                let mut text = String::with_capacity(bytes.len());
                for chunk in bytes.utf8_chunks() {
                    text.push_str(chunk.valid());
                    // `serde_json` writes a lone surrogate as the three bytes `ED xx xx`: the first byte stands for it
                    if chunk.invalid().first() == Some(&0xed) {
                        text.push(char::REPLACEMENT_CHARACTER);
                    }
                }
                Ok(Text(text))
            }
        }
        deserializer.deserialize_bytes(Bytes)
    }
}

/// The members of an object in the order written, a repeated name included: the tree reader refuses it, as Go does.
struct Members<'a>(Vec<(Text, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Members<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct All<'a>(std::marker::PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for All<'a> {
            type Value = Members<'a>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Members<'a>, A::Error> {
                let mut all = Vec::new();
                while let Some(member) = map.next_entry()? {
                    all.push(member);
                }
                Ok(Members(all))
            }
        }
        deserializer.deserialize_map(All(std::marker::PhantomData))
    }
}

const fn refused() -> ConfigError {
    ConfigError::Read(ReadFault::Decode { line: None })
}

impl Tree {
    /// Read a text that [`is_json`] accepted.
    ///
    /// # Errors
    /// A number out of the range of a float, or a value nested deeper than semaphore walks.
    pub(in crate::flags) fn parse_json(text: &str) -> Result<Self, ConfigError> {
        let mut tree = Self::empty();
        let root = serde_json::from_str(text).map_err(|_| refused())?;
        tree.root = Some(tree.add_json(root, 0)?);
        Ok(tree)
    }

    fn add_json(&mut self, value: &RawValue, depth: usize) -> Result<Id, ConfigError> {
        if depth > MAX_DEPTH {
            return Err(ConfigError::invalid("variations", TOO_BIG));
        }
        let written = value.get();
        let deeper = depth.saturating_add(1);
        let node = match written.as_bytes().first() {
            Some(b'{') => {
                let Members(members) = serde_json::from_str(written).map_err(|_| refused())?;
                let mut pairs = Vec::with_capacity(members.len());
                for (Text(name), member) in members {
                    let key = self.add(scalar("!!str", name, ScalarStyle::DoubleQuoted), (0, 0));
                    pairs.push((key, self.add_json(member, deeper)?));
                }
                Node::Map(pairs, None)
            }
            Some(b'[') => {
                let items: Vec<&RawValue> = serde_json::from_str(written).map_err(|_| refused())?;
                let mut ids = Vec::with_capacity(items.len());
                for item in items {
                    ids.push(self.add_json(item, deeper)?);
                }
                Node::Seq(ids, None)
            }
            Some(b'"') => {
                let Text(text) = serde_json::from_str(written).map_err(|_| refused())?;
                scalar("!!str", text, ScalarStyle::DoubleQuoted)
            }
            Some(b't' | b'f') => scalar("!!bool", written.to_owned(), ScalarStyle::Plain),
            Some(b'n') => scalar("!!null", written.to_owned(), ScalarStyle::Plain),
            _ => number(written)?,
        };
        Ok(self.add(node, (0, 0)))
    }
}

fn scalar(tag: &str, text: String, style: ScalarStyle) -> Node {
    Node::Scalar(Scalar {
        text,
        style,
        tag: Some(tag.to_owned()),
    })
}

/// `jsonNumber`: without a fraction or an exponent an integer while it fits 64 bits, else a float, which must be finite.
fn number(written: &str) -> Result<Node, ConfigError> {
    let whole = !written.contains(['.', 'e', 'E'])
        && (written.parse::<i64>().is_ok() || written.parse::<u64>().is_ok());
    if whole {
        return Ok(scalar("!!int", written.to_owned(), ScalarStyle::Plain));
    }
    if !written.parse::<f64>().is_ok_and(f64::is_finite) {
        return Err(refused());
    }
    Ok(scalar("!!float", written.to_owned(), ScalarStyle::Plain))
}
