//! The secret values that the log takes out of the line of a panic.
//!
//! The set is built at the start and handed to whoever reads a secret and to the writer of the log. It is in memory
//! only, and its `Debug` tells nothing of it.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aho_corasick::AhoCorasick;
use arc_swap::ArcSwap;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use semaffore_config::Secret;

use crate::secret::{Unresolved, resolve_secret_with};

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

#[derive(Clone, Default)]
struct Held {
    order: BTreeMap<u64, String>,
    seen: HashMap<String, u64>,
    next: u64,
}

impl Held {
    /// A value that is registered again counts as new. Returns whether the value was not held before.
    fn hold(&mut self, value: &str) -> bool {
        if value.len() < MIN_BYTES {
            return false;
        }
        let at = self.next;
        self.next = at.saturating_add(1);
        if let Some(before) = self.seen.insert(value.to_owned(), at) {
            self.order.remove(&before);
            self.order.insert(at, value.to_owned());
            return false;
        }
        self.order.insert(at, value.to_owned());
        if self.seen.len() > MAX_VALUES
            && let Some((_, oldest)) = self.order.pop_first()
        {
            self.seen.remove(&oldest);
        }
        true
    }
}

impl Held {
    /// The value, its trimmed form and, for a value of several lines such as a PEM key, each line.
    fn hold_whole_and_lines(&mut self, value: &str) -> bool {
        let mut added = self.hold(value);
        added |= self.hold(value.trim());
        if value.trim().contains('\n') {
            for line in value.lines().filter(|line| !line.starts_with("-----")) {
                added |= self.hold(line.trim());
            }
        }
        added
    }
}

/// The search for every form of the values of one set, built when the set got a new value.
#[derive(Default)]
enum Search {
    #[default]
    Nothing,
    Forms(AhoCorasick),
    /// The forms did not fit in one search: no text can be told apart from a secret.
    TooMany,
}

impl Search {
    fn of(held: &Held) -> Self {
        let patterns: Vec<String> = held.seen.keys().flat_map(|value| forms(value)).collect();
        if patterns.is_empty() {
            return Self::Nothing;
        }
        // the standard match kind, which alone reports the matches that overlap
        AhoCorasick::new(patterns).map_or(Self::TooMany, Self::Forms)
    }

    /// Where the forms stand in `text`, those that overlap included.
    fn find(&self, text: &str, found: &mut Vec<(usize, usize)>) {
        match self {
            Self::Nothing => {}
            Self::Forms(forms) => found.extend(
                forms
                    .find_overlapping_iter(text)
                    .map(|at| (at.start(), at.end())),
            ),
            Self::TooMany => found.push((0, text.len())),
        }
    }
}

/// One set of values and its search.
#[derive(Clone, Default)]
struct Set {
    held: Held,
    search: Arc<Search>,
}

impl Set {
    /// Registers with `hold`, and builds the search again only when that added a value.
    fn register(&mut self, hold: impl FnOnce(&mut Held) -> bool) {
        if hold(&mut self.held) {
            self.search = Arc::new(Search::of(&self.held));
        }
    }
}

/// Three sets with a bound each, so that what is renewed while the relay runs (issued tokens, TLS key files, the keys
/// of the flag files) never pushes a configured password out.
#[derive(Clone, Default)]
struct Registered {
    credentials: Set,
    renewed: Set,
    api_keys: Set,
}

/// The secret values that no logged panic message may carry. A clone shares them.
///
/// ```
/// let scrubber = semaffore_core::Scrubber::default();
/// scrubber.add("example-word");
/// assert_eq!(scrubber.scrub("example-word was refused"), "[redacted] was refused");
/// assert_eq!(format!("{scrubber:?}"), "Scrubber(..)");
/// ```
#[derive(Clone, Default)]
pub struct Scrubber(Arc<ArcSwap<Registered>>);

impl std::fmt::Debug for Scrubber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Scrubber(..)")
    }
}

impl Scrubber {
    /// Puts a new set of values in place of the current one: a reader takes no lock and sees one or the other.
    fn register(&self, change: impl Fn(&mut Registered)) {
        self.0.rcu(|current| {
            let mut next = Registered::clone(current);
            change(&mut next);
            next
        });
    }

    /// Holds a configured credential: the value, its trimmed form and, for a value of several lines such as a PEM key,
    /// each line.
    pub fn add(&self, value: &str) {
        self.register(|sets| {
            sets.credentials
                .register(|held| held.hold_whole_and_lines(value));
        });
    }

    /// [`Scrubber::add`] for a credential that is replaced while the relay runs, such as an issued token or a TLS key
    /// file.
    pub fn add_renewed(&self, value: &str) {
        self.register(|sets| {
            sets.renewed
                .register(|held| held.hold_whole_and_lines(value));
        });
    }

    /// [`Scrubber::add`] for the password of a URL or an address (`user:password@host`), as written and decoded. A text
    /// without one adds nothing.
    pub fn add_url_password(&self, url: &str) {
        let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
        let Some((user, _)) = rest.rsplit_once('@') else {
            return;
        };
        let password = user.split_once(':').map_or(user, |(_, password)| password);
        self.add(password);
        self.add(&percent_decode_str(password).decode_utf8_lossy());
    }

    /// Holds the API keys of flag sets, bounded apart from the credentials.
    pub fn add_api_keys<'a>(&self, keys: impl Iterator<Item = &'a str>) {
        let keys: Vec<&str> = keys.collect();
        self.register(|sets| {
            sets.api_keys
                .register(|held| keys.iter().fold(false, |added, key| held.hold(key) | added));
        });
    }

    /// [`resolve_secret_with`] that holds what it reads.
    ///
    /// # Errors
    /// [`Unresolved`] as [`resolve_secret_with`] gives it.
    pub async fn resolve(
        &self,
        secret: Option<&Secret>,
        var: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<String>, Unresolved> {
        // the base64 text as written too: it may be wrapped, which is not a form made here
        if let Some(name) = secret.and_then(|secret| secret.from_env_b64.as_deref())
            && let Some(text) = var(name)
        {
            self.add(&text);
        }
        let value = resolve_secret_with(secret, var).await?;
        if let Some(value) = &value {
            self.add(value);
        }
        Ok(value)
    }

    /// `text` with every held value replaced by `[redacted]`; occurrences that overlap are replaced as one.
    #[must_use]
    pub fn scrub<'a>(&self, text: &'a str) -> Cow<'a, str> {
        let sets = self.0.load();
        let mut found = Vec::new();
        for set in [&sets.credentials, &sets.renewed, &sets.api_keys] {
            set.search.find(text, &mut found);
        }
        replace(text, found)
    }
}

/// A text between the quotes that a writer puts around it.
fn unquoted(quoted: &str) -> &str {
    quoted
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(quoted)
}

/// `text` as `Debug` escapes it, which is how the text format writes a field.
fn escaped(text: &str) -> String {
    unquoted(&format!("{text:?}")).to_owned()
}

/// The forms in which a log line can carry a value: those of a message, each as it is and as the two formats of the
/// log escape it.
fn forms(value: &str) -> Vec<String> {
    let mut forms = Vec::new();
    for form in message_forms(value) {
        if let Ok(json) = serde_json::to_string(&form) {
            forms.push(unquoted(&json).to_owned());
        }
        forms.push(escaped(&form));
        forms.push(form);
    }
    forms.sort_unstable();
    forms.dedup();
    forms
}

/// The forms in which a message can carry a value.
fn message_forms(value: &str) -> [String; 8] {
    let debug = escaped(value);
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
        debug,
        encoded,
        lower,
        STANDARD.encode(value),
        STANDARD_NO_PAD.encode(value),
        URL_SAFE.encode(value),
        URL_SAFE_NO_PAD.encode(value),
    ]
}

fn replace(text: &str, mut found: Vec<(usize, usize)>) -> Cow<'_, str> {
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
