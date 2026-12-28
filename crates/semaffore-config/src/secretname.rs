//! A key name of a document or a header list that looks like a secret is never told: an API key, a password or a URL
//! with credentials can be written where a name stands. semaphore tells every name; hiding wins over that here.

use crate::{hidden, is_fixed, is_hidden, plain, shown_name};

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
        && !(plain(name, PLAIN, "_-")
            && (name.chars().count() <= SHORT || name.chars().any(|c| c.is_ascii_alphabetic())))
}

/// An unknown or refused key as it may be told: its name as [`shown_name`], or for one that
/// [`looks_like_secret`] its `position` in its mapping (from 1, when known) and its length.
///
/// ```
/// use semaffore_config::shown_key;
///
/// assert_eq!(shown_key("timeoutt", Some(3)), "timeoutt");
/// assert_eq!(shown_key("a name", Some(3)), "key 3 of the block (6 characters)");
/// ```
#[must_use]
pub fn shown_key(name: &str, position: Option<usize>) -> String {
    if is_hidden(name) || !looks_like_secret(name) {
        shown_name(name)
    } else {
        hidden("key", position, name)
    }
}

/// A header name as it may be told, the `position` of its entry in the list from 1.
#[must_use]
pub fn shown_header_name(name: &str, position: Option<usize>) -> String {
    if looks_like_secret(name) {
        position.map_or_else(
            || hidden("header", None, name),
            |at| format!("header {at} ({} characters)", name.chars().count()),
        )
    } else {
        name.to_owned()
    }
}
