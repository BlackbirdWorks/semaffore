//! How the parts of a flag that are not typed structs are written as JSON: free values in Go's key order and dates in
//! the form of Go's `time.Time`.

use std::collections::BTreeMap;

use jiff::SignedDuration;
use jiff::civil;
use serde::ser::{Error, SerializeMap};
use serde::{Serialize, Serializer};
use yaml_serde::Value;

use super::Variations;
use crate::date::UtcTime;

/// A value of the user. Go writes the keys of a map in the order of their texts, whatever the order of the file.
struct Sorted<'a>(&'a Value);

impl Serialize for Sorted<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(flag) => serializer.serialize_bool(*flag),
            Value::Number(number) => number.serialize(serializer),
            Value::String(text) => serializer.serialize_str(text),
            Value::Sequence(items) => serializer.collect_seq(items.iter().map(Sorted)),
            Value::Mapping(entries) => {
                let mut sorted = BTreeMap::new();
                for (key, value) in entries {
                    let key = match key {
                        Value::String(text) => text.clone(),
                        Value::Number(number) => number.to_string(),
                        Value::Null
                        | Value::Bool(_)
                        | Value::Sequence(_)
                        | Value::Mapping(_)
                        | Value::Tagged(_) => {
                            return Err(S::Error::custom("a map key that JSON cannot carry"));
                        }
                    };
                    sorted.insert(key, Sorted(value));
                }
                serializer.collect_map(sorted)
            }
            // the reader tags a date of the metadata, whose text is already the one Go writes
            Value::Tagged(tagged) => Sorted(&tagged.value).serialize(serializer),
        }
    }
}

impl Serialize for Variations {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (name, value) in self.iter() {
            map.serialize_entry(name, &Sorted(value))?;
        }
        map.end()
    }
}

/// The `metadata` of a flag or a step.
#[expect(clippy::ref_option, reason = "serde hands a field over by reference")]
pub(super) fn metadata<S: Serializer>(
    held: &Option<BTreeMap<String, Value>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let entries = held.iter().flatten();
    serializer.collect_map(entries.map(|(name, value)| (name, Sorted(value))))
}

impl Serialize for UtcTime {
    /// RFC 3339 in UTC, the fraction without its trailing zeros, as Go's `RFC3339Nano`.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let nanos = self.unix_nanos();
        let since_epoch = i64::try_from(nanos.div_euclid(1_000_000_000))
            .ok()
            .zip(i32::try_from(nanos.rem_euclid(1_000_000_000)).ok())
            .map(|(secs, fraction)| SignedDuration::new(secs, fraction));
        let date = since_epoch
            .and_then(|since| {
                civil::date(1970, 1, 1)
                    .at(0, 0, 0, 0)
                    .checked_add(since)
                    .ok()
            })
            .ok_or_else(|| S::Error::custom("a date out of range"))?;
        serializer.collect_str(&format_args!("{date}Z"))
    }
}
