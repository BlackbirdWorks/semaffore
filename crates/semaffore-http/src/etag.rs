//! `If-None-Match` as semaphore reads it: port of `etag.Matches`, `etag.MatchesAny` and `nextItem` of
//! `huma-middleware` (`middleware/etag/etag.go`).
//!
//! The work is on bytes: a header value may hold any byte of 0x80 and above, and Go compares it as it is.

const WEAK: &[u8] = b"W/";

/// Whether the lines of the `If-None-Match` header of a request hold the entity tag: several lines are one comma
/// separated list (RFC 9110 section 5.3).
///
/// ```
/// use semaffore_http::etag_matches_any;
///
/// assert!(etag_matches_any([b"\"a\"".as_slice(), b"W/\"b\""], b"\"b\""));
/// assert!(!etag_matches_any([b"\"a,b\"".as_slice()], b"b\""));
/// ```
#[must_use]
pub fn etag_matches_any<'a>(lines: impl IntoIterator<Item = &'a [u8]>, tag: &[u8]) -> bool {
    lines.into_iter().any(|line| etag_matches(line, tag))
}

/// Whether one `If-None-Match` value holds the entity tag (weak comparison, RFC 9110 section 13.1.2).
///
/// The value is `*` or a comma separated list of entity tags. It is split at the commas outside the quotes of a tag,
/// and a tag with no closing quote ends the list without a match.
///
/// ```
/// use semaffore_http::etag_matches;
///
/// assert!(etag_matches(b"\"x\", W/\"abc\"", b"\"abc\""));
/// assert!(!etag_matches(b"\"open, *", b"\"abc\""));
/// ```
#[must_use]
pub fn etag_matches(if_none_match: &[u8], tag: &[u8]) -> bool {
    let tag = tag.strip_prefix(WEAK).unwrap_or(tag);
    let mut rest = if_none_match;
    while !rest.is_empty() {
        // white space and the commas between items (the empty items of RFC 9110 section 5.6.1.2)
        rest = trim_start(rest, b" \t,");
        rest = rest.strip_prefix(WEAK).unwrap_or(rest);
        let Some((item, next)) = next_item(rest) else {
            return false;
        };
        if item == b"*" || item == tag {
            return true;
        }
        rest = next;
    }
    false
}

fn trim_start<'a>(value: &'a [u8], set: &[u8]) -> &'a [u8] {
    let start = value.iter().position(|b| !set.contains(b));
    start.and_then(|at| value.get(at..)).unwrap_or_default()
}

/// The item the list starts with and what follows it: a quoted tag ends at its closing quote, anything else at the
/// next comma. Junk after a closing quote makes an empty item, which matches nothing. `None` for a quote that is never
/// closed.
fn next_item(list: &[u8]) -> Option<(&[u8], &[u8])> {
    let Some(quoted) = list.strip_prefix(b"\"") else {
        let end = list.iter().position(|&b| b == b',').unwrap_or(list.len());
        let (mut item, next) = list.split_at_checked(end)?;
        while let [head @ .., b' ' | b'\t'] = item {
            item = head;
        }
        return Some((item, next));
    };
    // the two quotes and what is between them
    let end = quoted.iter().position(|&b| b == b'"')?.checked_add(2)?;
    let (item, after) = list.split_at_checked(end)?;
    let after = trim_start(after, b" \t");
    if after.first().is_some_and(|&b| b != b',') {
        let comma = after.iter().position(|&b| b == b',').unwrap_or(after.len());
        return Some((b"", after.get(comma..)?));
    }
    Some((item, after))
}
