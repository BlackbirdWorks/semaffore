//! The one-line form of a rule text, a port of semaphore `evalcore.StrTrim`.

use std::borrow::Cow;

/// A rules-format query as one line, as semaphore's flag loader hands it to the parser.
///
/// The leading spaces of every line, the line ends (LF or CRLF) and the blank lines are removed. Two lines are joined with a space unless the
/// text already has a separator there (the previous line ends with a space) or the join cannot merge two tokens (after an
/// opening bracket, before a closing bracket or a comma). A line break inside a quoted value becomes exactly one space
/// (a space that already ends the line is reused). A query on one line only loses its leading spaces.
///
/// Not for a JSON Logic query: that is read as written (see [`Query::parse_rule`](crate::Query::parse_rule)).
///
/// # Examples
///
/// ```
/// use semaffore_rules::str_trim;
///
/// assert_eq!(str_trim("key eq\n  \"a\""), r#"key eq "a""#);
/// ```
#[must_use]
pub fn str_trim(query: &str) -> Cow<'_, str> {
    if memchr::memchr(b'\n', query.as_bytes()).is_none() {
        return Cow::Borrowed(query.trim_start_matches(' '));
    }
    let mut joined = String::with_capacity(query.len());
    let mut in_quote = false;
    for raw in query.split('\n') {
        let line = raw
            .strip_suffix('\r')
            .unwrap_or(raw)
            .trim_start_matches(' ');
        if in_quote {
            if !joined.ends_with(' ') {
                joined.push(' ');
            }
        } else if line.is_empty() {
            continue;
        } else if let (Some(last), Some(first)) = (joined.bytes().last(), line.bytes().next())
            && needs_separator(last, first)
        {
            joined.push(' ');
        }
        joined.push_str(line);
        in_quote = ends_in_quote(line, in_quote);
    }
    Cow::Owned(joined)
}

/// Whether a quoted value is still open at the end of `line`, given that one was open at its start.
fn ends_in_quote(line: &str, mut in_quote: bool) -> bool {
    let mut bytes = line.bytes();
    while let Some(byte) = bytes.next() {
        if in_quote && byte == b'\\' {
            bytes.next();
        } else if byte == b'"' {
            in_quote = !in_quote;
        }
    }
    in_quote
}

/// True when the lines would merge their tokens, or change the text, if joined as they are.
const fn needs_separator(last: u8, first: u8) -> bool {
    !(matches!(last, b' ' | b'(' | b'[') || matches!(first, b')' | b']' | b','))
}
