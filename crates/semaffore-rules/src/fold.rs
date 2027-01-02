//! Case folding of the string operators and segment ids: semaphore lower-cases rune by rune (`strings.ToLower`).
//!
//! That differs from `str::to_lowercase` for U+0130 and for a capital sigma at the end of a word.

use std::borrow::Cow;

/// The simple lower case of one character: a character whose full lower case is several characters keeps its simple
/// mapping, which is `i` for U+0130.
///
/// ```
/// use semaffore_rules::fold::lower_char;
///
/// assert_eq!(lower_char('A'), 'a');
/// assert_eq!(lower_char('\u{130}'), 'i');
/// ```
#[must_use]
pub fn lower_char(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    // the toolchain's Unicode tables are newer than those semaphore is built with (17.0): these have no lower case
    // there, and an id that was changed here would not be the one a Go writer stored
    if matches!(
        c,
        '\u{a7dd}' | '\u{a7e2}' | '\u{ab6c}' | '\u{ab6d}' | '\u{1df40}'..='\u{1df7e}'
    ) {
        return c;
    }
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some(one), None) => one,
        _ => c,
    }
}

/// [`lower`] for one comparison: ASCII that is already in lower case, the usual attribute, is not copied.
pub(crate) fn lowered(text: &str) -> Cow<'_, str> {
    let mut upper = false;
    for byte in text.bytes() {
        if !byte.is_ascii() {
            return Cow::Owned(lower(text));
        }
        upper |= byte.is_ascii_uppercase();
    }
    if upper {
        Cow::Owned(text.to_ascii_lowercase())
    } else {
        Cow::Borrowed(text)
    }
}

/// Lower-case a string as Go's `strings.ToLower` does.
#[must_use]
pub fn lower(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    out.extend(text.chars().map(lower_char));
    out
}
