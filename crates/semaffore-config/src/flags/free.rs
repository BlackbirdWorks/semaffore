//! Variation values and metadata as a flag file gives them.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Error, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

/// Entries of user data by name.
pub(super) struct Entries(pub(super) BTreeMap<String, Value>);

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let entries = BTreeMap::<String, Free>::deserialize(deserializer)?;
        Ok(Self(
            entries
                .into_iter()
                .map(|(name, value)| (name, value.0))
                .collect(),
        ))
    }
}

/// A [`Value`] that takes a whole number past 64 bits as the nearest float, as the reader of the Go relay does. The
/// reader of `Value` itself refuses one, and with it the whole file.
struct Free(Value);

impl<'de> Deserialize<'de> for Free {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(FreeVisitor).map(Self)
    }
}

struct FreeVisitor;

impl<'de> Visitor<'de> for FreeVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any value")
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i128<E: Error>(self, value: i128) -> Result<Value, E> {
        nearest_float(value)
    }

    fn visit_u128<E: Error>(self, value: u128) -> Result<Value, E> {
        nearest_float(value)
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Value, A::Error> {
        let mut read = Vec::new();
        while let Some(Free(item)) = items.next_element()? {
            read.push(item);
        }
        Ok(Value::Array(read))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Value, A::Error> {
        let mut read = Map::new();
        while let Some((name, Free(value))) = entries.next_entry::<String, Free>()? {
            read.insert(name, value);
        }
        Ok(Value::Object(read))
    }
}

/// Through the decimal text, which rounds to the nearest float as the Go relay's parse of the number does.
fn nearest_float<E: Error>(whole: impl fmt::Display) -> Result<Value, E> {
    let float: f64 = whole.to_string().parse().map_err(E::custom)?;
    Ok(float.into())
}
