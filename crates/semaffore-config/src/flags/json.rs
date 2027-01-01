//! How the parts of a flag that are not typed structs are written as JSON: free values and dates in
//! the form of Go's `time.Time`.

use jiff::SignedDuration;
use jiff::civil;
use serde::ser::Error;
use serde::{Serialize, Serializer};

use super::{Metadata, Variations};
use crate::date::UtcTime;

// a `serde_json` map is held in the order of its keys, which is the order Go writes
impl Serialize for Variations {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl Serialize for Metadata {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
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
