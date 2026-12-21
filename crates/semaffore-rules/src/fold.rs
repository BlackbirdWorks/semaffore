//! Case folding of the string operators: semaphore lower-cases rune by rune (`strings.ToLower`).
//!
//! That differs from `str::to_lowercase` for U+0130 and for a capital sigma at the end of a word.

/// The simple lower case of one character: a character whose full lower case is several characters keeps its simple
/// mapping, which is `i` for U+0130.
fn lower_char(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    let mut lower = c.to_lowercase();
    match (lower.next(), lower.next()) {
        (Some(one), None) => one,
        _ => c,
    }
}

/// Lower-case a string as Go's `strings.ToLower` does.
#[must_use]
pub fn lower(text: &str) -> String {
    text.chars().map(lower_char).collect()
}
