//! Whether a key name of a document or a header list looks like a secret: an API key, a password or a URL
//! with credentials can be written where a name stands. semaphore tells every name; hiding wins over that here.

use crate::{is_fixed, plain};

/// The most characters of a name that is still taken for a setting written wrongly.
const PLAIN: usize = 32;
/// A name this short is told without a letter.
const SHORT: usize = 4;

/// Whether an unknown or refused key `name` looks like a secret, and so must be told by its place and length only.
///
/// A name is told when it is a plain identifier: at most 32 characters of ASCII letters, digits, `_` and `-`, with at
/// least one letter (unless it has at most 4 characters), and with neither a run of 16 or more hex digits nor the shape
/// of a UUID. The empty name and the merge key `<<` are told too. Every other name looks like a secret. Each setting the
/// relay knows is a plain identifier, so a known key is always named.
///
/// ```
/// use semaffore_config::looks_like_secret;
///
/// assert!(!looks_like_secret("timeoutt"));
/// assert!(looks_like_secret("a name"));
/// ```
#[must_use]
pub fn looks_like_secret(name: &str) -> bool {
    !is_fixed(name)
        && !(plain(name, PLAIN)
            && (name.chars().count() <= SHORT || name.chars().any(|c| c.is_ascii_alphabetic())))
}
