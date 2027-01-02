//! The configuration a bulk evaluation names: port of semaphore `internal/relay/configsync` (`Target`, `FromRequest`,
//! `parseLastModified`, `Target.Behind`).
//!
//! The parameters travel in the query of the bulk call, `flagConfigEtag` and `flagConfigLastModified`; the single
//! evaluation ignores them. A value that cannot be read is as if it was not sent: a request is never refused for it.

use std::borrow::Cow;
use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::parse_current_date_time;
use semaffore_core::{FlagSetState, Snapshot};

const QUERY_ETAG: &str = "flagConfigEtag";
const QUERY_LAST_MODIFIED: &str = "flagConfigLastModified";
/// Matches Go's `url.ParseQuery` `defaultMaxParams` and `streams.rs`.
const MAX_QUERY_PARAMETERS: usize = 10_000;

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
        if raw.split('&').nth(MAX_QUERY_PARAMETERS).is_some() {
            return None;
        }
        let mut etag: Option<Vec<u8>> = None;
        let mut modified: Option<Vec<u8>> = None;
        for pair in raw.split('&') {
            parse_pair(pair, &mut etag, &mut modified);
            if etag.is_some() && modified.is_some() {
                break;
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
    pub fn behind(&self, tag: &str, date: Option<Timestamp>) -> bool {
        if self.names_tag() {
            return self.etag != tag.as_bytes();
        }
        matches!((self.modified, date), (Some(named), Some(date)) if named > date.as_second())
    }

    const fn names_tag(&self) -> bool {
        !self.etag.is_empty()
    }
}

fn parse_pair(pair: &str, etag: &mut Option<Vec<u8>>, modified: &mut Option<Vec<u8>>) {
    // `url.ParseQuery` refuses a pair with a semicolon
    if pair.contains(';') {
        return;
    }
    let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
    // as `url.ParseQuery`: a pair that does not decode is dropped, the first value of a name is the one read
    let Some(name) = Target::decode_cow(name) else {
        return;
    };
    let target = if name.as_ref() == QUERY_ETAG.as_bytes() && etag.is_none() {
        etag
    } else if name.as_ref() == QUERY_LAST_MODIFIED.as_bytes() && modified.is_none() {
        modified
    } else {
        return;
    };
    if let Some(decoded) = Target::decode_cow(value) {
        *target = Some(decoded.into_owned());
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

fn hex(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// `behind` of the bulk handler: the flag set serves another configuration than the request names. A request with no
/// flag set is not behind.
#[must_use]
pub fn behind(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>, target: &Target) -> bool {
    set.is_some_and(|set| {
        // the first tag of a configuration hashes its flags, so it is made only to be compared
        if target.names_tag() {
            return target.behind(&snapshot.identity(set).tag.to_string(), None);
        }
        target.behind("", snapshot.modified_of(set))
    })
}

impl Target {
    /// Percent decoding of a query part, borrowing when there is no `%` or `+`; none for a bad escape.
    fn decode_cow(text: &str) -> Option<Cow<'_, [u8]>> {
        if memchr::memchr2(b'%', b'+', text.as_bytes()).is_none() {
            return Some(Cow::Borrowed(text.as_bytes()));
        }
        Self::decode(text).map(Cow::Owned)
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
}
