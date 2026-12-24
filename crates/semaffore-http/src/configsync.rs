//! The configuration a bulk evaluation names: port of semaphore `internal/relay/configsync` (`Target`, `FromRequest`,
//! `parseLastModified`, `Target.Behind`).
//!
//! The parameters travel in the query of the bulk call, `flagConfigEtag` and `flagConfigLastModified`; the single
//! evaluation ignores them. A value that cannot be read is as if it was not sent: a request is never refused for it.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::parse_current_date_time;
use semaffore_core::state::{FlagSetState, Snapshot};

const QUERY_ETAG: &str = "flagConfigEtag";
const QUERY_LAST_MODIFIED: &str = "flagConfigLastModified";

/// The configuration a request names. The tag is bytes, as a Go string is: a percent escape that is not UTF-8 is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    etag: Vec<u8>,
    /// Unix seconds of `flagConfigLastModified`.
    modified: Option<i64>,
}

impl Target {
    /// The parameters of a raw query; none when it carries neither of them. The text is searched before it is parsed,
    /// so a query of another kind costs no allocation.
    #[must_use]
    pub fn from_query(raw: &str) -> Option<Self> {
        // a name can be escaped (`%66lagConfigEtag`), so a query with an escape is read too
        if !raw.contains("flagConfig") && !raw.contains('%') {
            return None;
        }
        let mut etag: Option<Vec<u8>> = None;
        let mut modified: Option<Vec<u8>> = None;
        for pair in raw.split('&') {
            // `url.ParseQuery` refuses a pair with a semicolon
            if pair.contains(';') {
                continue;
            }
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            // as `url.ParseQuery`: a pair that does not decode is dropped, the first value of a name is the one read
            let (Some(name), Some(value)) = (decode(name), decode(value)) else {
                continue;
            };
            if name == QUERY_ETAG.as_bytes() {
                etag.get_or_insert(value);
            } else if name == QUERY_LAST_MODIFIED.as_bytes() {
                modified.get_or_insert(value);
            }
        }
        let target = Self {
            etag: etag.unwrap_or_default(),
            modified: modified.as_deref().and_then(parse_last_modified),
        };
        (!target.etag.is_empty() || target.modified.is_some()).then_some(target)
    }

    /// `Target.Behind`: the flag set serves another configuration than the one named. The tag decides when it is sent;
    /// otherwise the configuration is behind when it was built before the named date (whole seconds). A configuration
    /// with no date cannot be compared.
    #[must_use]
    pub fn behind(&self, version: &str, date: Option<Timestamp>) -> bool {
        if !self.etag.is_empty() {
            return self.etag != version.as_bytes();
        }
        matches!((self.modified, date), (Some(named), Some(date)) if named > date.as_second())
    }
}

/// Unix seconds or an RFC 3339 date-time; anything else is as if it was not sent (`parseLastModified`).
fn parse_last_modified(value: &[u8]) -> Option<i64> {
    if value.is_empty() {
        return None;
    }
    // `strconv.ParseInt`: an optional sign and decimal digits
    if let Ok(text) = std::str::from_utf8(value)
        && let Ok(seconds) = text.parse::<i64>()
    {
        return (seconds >= 0).then_some(seconds);
    }
    // the reader of `currentDateTime`, so a parity fix reaches both; `Unix()` drops the fraction
    let nanos = parse_current_date_time(std::str::from_utf8(value).ok()?)?;
    i64::try_from(nanos.div_euclid(1_000_000_000)).ok()
}

/// Percent decoding of a query part, `+` as a space; none for a bad escape. The bytes are kept as they decode.
pub(crate) fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'%' => {
                let high = hex(bytes.next()?)?;
                let low = hex(bytes.next()?)?;
                out.push((high << 4) | low);
            }
            b'+' => out.push(b' '),
            other => out.push(other),
        }
    }
    Some(out)
}

fn hex(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// When the flag set was last changed, as the relay saw it. The merged public flag set has the newest of the keyless
/// flag sets it merges.
pub(crate) fn modified_of(snapshot: &Snapshot, set: &Arc<FlagSetState>) -> Option<Timestamp> {
    let modified = snapshot.modified();
    if snapshot
        .public()
        .is_some_and(|public| Arc::ptr_eq(&public, set))
    {
        return snapshot
            .sets()
            .filter(|keyless| keyless.api_keys.is_empty())
            .filter_map(|keyless| modified.get(&keyless.name))
            .max()
            .copied();
    }
    modified.get(&set.name).copied()
}

/// `behind` of the bulk handler: the flag set serves another configuration than the request names. A request with no
/// flag set is not behind.
#[must_use]
pub fn behind(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>, target: &Target) -> bool {
    set.is_some_and(|set| target.behind(&set.version, modified_of(snapshot, set)))
}

/// The slot of a check and the flag sets it looks at.
///
/// The flag set itself (slot: its name), and for the merged public flag set every keyless flag set it merges (slot
/// `""`, which does not change with the members; semaphore `RefreshFlagSet("")`).
#[must_use]
pub fn names_of(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>) -> (String, Vec<String>) {
    let Some(set) = set else {
        return (String::new(), Vec::new());
    };
    if snapshot
        .public()
        .is_some_and(|public| Arc::ptr_eq(&public, set))
    {
        let keyless = snapshot
            .sets()
            .filter(|keyless| keyless.api_keys.is_empty())
            .map(|keyless| keyless.name.clone())
            .collect();
        return (String::new(), keyless);
    }
    (set.name.clone(), vec![set.name.clone()])
}
