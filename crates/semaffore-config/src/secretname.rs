//! A key name of a document or a header list that looks like a secret is never told: an API key, a password or a URL
//! with credentials can be written where a name stands. semaphore tells every name; hiding wins over that here.

use yaml_serde::Value;

use crate::{UNWRITTEN, shown_name};

/// The most characters of a name that is still taken for a setting written wrongly.
const PLAIN: usize = 32;
/// The same for a name the owner chooses (a connection, an exporter, a flag set).
const CHOSEN: usize = 40;
/// A run of hex digits this long is taken for key material.
const HEX_RUN: usize = 16;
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

/// As [`looks_like_secret`] for a name the owner chooses: dots and up to 40 characters are told.
pub(crate) fn chosen_name_looks_like_secret(name: &str) -> bool {
    !is_fixed(name) && !plain(name, CHOSEN, "_.-")
}

fn is_fixed(name: &str) -> bool {
    name.is_empty() || name == "<<" || name == UNWRITTEN
}

fn plain(name: &str, most: usize, marks: &str) -> bool {
    name.chars().count() <= most
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || marks.contains(c))
        && !name
            .split(|c: char| !c.is_ascii_hexdigit())
            .any(|run| run.len() >= HEX_RUN)
        && !has_uuid(name)
}

/// Whether five groups of 8, 4, 4, 4 and 12 hex digits follow each other, joined by `-`.
fn has_uuid(name: &str) -> bool {
    let groups: Vec<&str> = name.split('-').collect();
    let hex = |group: &str| group.bytes().all(|b| b.is_ascii_hexdigit());
    groups.windows(5).any(|five| {
        matches!(five, [a, b, c, d, e]
            if a.len() >= 8
                && a.bytes().rev().take(8).all(|x| x.is_ascii_hexdigit())
                && [b, c, d].iter().all(|g| g.len() == 4 && hex(g))
                && e.len() >= 12
                && e.bytes().take(12).all(|x| x.is_ascii_hexdigit()))
    })
}

/// What stands for a name that is not told: `key 3 of the block (41 characters)`.
fn hidden(what: &str, position: Option<usize>, name: &str) -> String {
    let length = name.chars().count();
    position.map_or_else(
        || format!("a {what} ({length} characters)"),
        |at| format!("{what} {at} of the block ({length} characters)"),
    )
}

/// Whether `name` is already what [`hidden`] says of a key.
fn is_hidden(name: &str) -> bool {
    (name.starts_with("key ") || name.starts_with("a key ("))
        && name.ends_with(" characters)")
        && name.split([' ', '(', ')']).all(|word| {
            ["", "a", "key", "of", "the", "block", "characters"].contains(&word)
                || word.bytes().all(|b| b.is_ascii_digit())
        })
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

/// As [`shown_key`] for a name the owner chooses.
pub(crate) fn shown_chosen(name: &str, position: Option<usize>) -> String {
    if is_hidden(name) || !chosen_name_looks_like_secret(name) {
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

/// The names of the connections and exporters in the order the file writes them: one that is not told is named by its
/// place. No part of what a bootstrap file says: two files that differ only in the order are equal.
#[derive(Debug, Clone, Default)]
pub(crate) struct Names {
    connections: Vec<String>,
    exporters: Vec<String>,
}

impl PartialEq for Names {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Names {
    pub(crate) fn of(root: &Value) -> Self {
        let keys = |block: &str| {
            root.get(block)
                .and_then(Value::as_mapping)
                .into_iter()
                .flatten()
                .filter_map(|(name, _)| name.as_str().map(str::to_owned))
                .collect()
        };
        Self {
            connections: keys("connections"),
            exporters: keys("exporters"),
        }
    }

    pub(crate) fn connection(&self, name: &str) -> String {
        shown_chosen(name, place(&self.connections, name))
    }

    pub(crate) fn exporter(&self, name: &str) -> String {
        shown_chosen(name, place(&self.exporters, name))
    }
}

fn place(names: &[String], name: &str) -> Option<usize> {
    let at = names.iter().position(|one| one == name)?;
    Some(at.saturating_add(1))
}
