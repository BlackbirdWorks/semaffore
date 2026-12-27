//! The values that are taken out of the message of a panic before it is logged.
//!
//! The registry is process-wide and in memory only. It has no `Debug` and nothing of it is ever written.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

/// A shorter value is not held: it would take ordinary words out of a message.
const MIN_BYTES: usize = 6;
/// The bound of each of the two sets of values; the one registered longest ago goes first.
const MAX_VALUES: usize = 10_000;
const REDACTED: &str = "[redacted]";
/// Everything but the unreserved characters of a URL.
const ENCODED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Default)]
struct Held {
    order: BTreeMap<u64, String>,
    seen: HashMap<String, u64>,
    next: u64,
}

impl Held {
    /// A value that is registered again counts as new.
    fn hold(&mut self, value: &str) {
        if value.len() < MIN_BYTES {
            return;
        }
        let at = self.next;
        self.next = at.saturating_add(1);
        if let Some(before) = self.seen.insert(value.to_owned(), at) {
            self.order.remove(&before);
        }
        self.order.insert(at, value.to_owned());
        if self.seen.len() > MAX_VALUES
            && let Some((_, oldest)) = self.order.pop_first()
        {
            self.seen.remove(&oldest);
        }
    }
}

/// The credentials of the connections and the API keys are bounded apart: keys that come and go with the flag files
/// never push a password out.
#[derive(Default)]
struct Registered {
    credentials: Held,
    api_keys: Held,
}

static REGISTERED: LazyLock<Mutex<Registered>> = LazyLock::new(Mutex::default);

fn registered() -> MutexGuard<'static, Registered> {
    REGISTERED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps a credential out of every later panic message.
///
/// The value, its trimmed form and, for a value of several lines such as a PEM key, each line are held.
///
/// ```
/// semaffore_core::redact_in_panics("example-word");
/// let said = "example-word was refused".to_owned();
/// assert_eq!(semaffore_core::panic_message(&said), "[redacted] was refused");
/// ```
pub fn redact_in_panics(value: &str) {
    let mut held = registered();
    held.credentials.hold(value);
    held.credentials.hold(value.trim());
    if value.trim().contains('\n') {
        for line in value.lines().filter(|line| !line.starts_with("-----")) {
            held.credentials.hold(line.trim());
        }
    }
}

/// [`redact_in_panics`] for the password of a URL or an address (`user:password@host`), as written and decoded. A
/// text without one registers nothing.
pub fn redact_url_password_in_panics(url: &str) {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let Some((user, _)) = rest.rsplit_once('@') else {
        return;
    };
    let password = user.split_once(':').map_or(user, |(_, password)| password);
    redact_in_panics(password);
    redact_in_panics(&percent_decode_str(password).decode_utf8_lossy());
}

#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub on an item of a private module that is not exported"
)]
pub(crate) fn redact_api_keys<'a>(keys: impl Iterator<Item = &'a str>) {
    let mut held = registered();
    for key in keys {
        held.api_keys.hold(key);
    }
}

/// The forms in which a message can carry a value.
fn forms(value: &str) -> [String; 8] {
    let quoted = format!("{value:?}");
    let escaped = quoted
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(value)
        .to_owned();
    let encoded = utf8_percent_encode(value, ENCODED).to_string();
    let mut parts = encoded.split('%');
    let mut lower = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (hex, rest) = part.split_at_checked(2).unwrap_or((part, ""));
        lower.push('%');
        lower.push_str(&hex.to_ascii_lowercase());
        lower.push_str(rest);
    }
    [
        value.to_owned(),
        escaped,
        encoded,
        lower,
        STANDARD.encode(value),
        STANDARD_NO_PAD.encode(value),
        URL_SAFE.encode(value),
        URL_SAFE_NO_PAD.encode(value),
    ]
}

/// Where `needle` stands in `text`, occurrences that overlap included.
fn find_all(text: &str, needle: &str, found: &mut Vec<(usize, usize)>) {
    let step = needle.chars().next().map_or(1, char::len_utf8);
    let mut from = 0_usize;
    while let Some(at) = text.get(from..).and_then(|rest| rest.find(needle)) {
        let start = from.saturating_add(at);
        found.push((start, start.saturating_add(needle.len())));
        from = start.saturating_add(step);
    }
}

/// `text` with every registered value replaced; occurrences that overlap are replaced as one.
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub on an item of a private module that is not exported"
)]
pub(crate) fn scrubbed(text: &str) -> Cow<'_, str> {
    let mut found = Vec::new();
    {
        let held = registered();
        let values = held.credentials.seen.keys();
        for value in values.chain(held.api_keys.seen.keys()) {
            for form in forms(value) {
                find_all(text, &form, &mut found);
            }
        }
    }
    if found.is_empty() {
        return Cow::Borrowed(text);
    }
    found.sort_unstable();
    let mut out = String::new();
    let (mut told, mut covered) = (0_usize, 0_usize);
    for (start, end) in found {
        if start >= covered {
            out.push_str(text.get(told..start).unwrap_or_default());
            out.push_str(REDACTED);
        }
        covered = covered.max(end);
        told = covered;
    }
    out.push_str(text.get(told..).unwrap_or_default());
    Cow::Owned(out)
}
