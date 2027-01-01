//! The characters that Go prints as they are (`unicode.IsPrint`), by their Unicode category.

use icu_properties::CodePointMapData;
use icu_properties::props::{GeneralCategory, GeneralCategoryGroup};

/// The categories of `unicode.IsPrint`.
const PRINTED: GeneralCategoryGroup = GeneralCategoryGroup::Letter
    .union(GeneralCategoryGroup::Mark)
    .union(GeneralCategoryGroup::Number)
    .union(GeneralCategoryGroup::Punctuation)
    .union(GeneralCategoryGroup::Symbol);

fn category(c: char) -> GeneralCategory {
    CodePointMapData::<GeneralCategory>::new().get(c)
}

/// Go `unicode.IsPrint`: a letter, mark, number, punctuation or symbol, or the ASCII space.
///
/// # Examples
///
/// ```
/// use semaffore_rules::is_printed;
///
/// assert!(is_printed(' ') && is_printed('\u{301}'));
/// assert!(!is_printed('\u{a0}') && !is_printed('\u{200b}'));
/// ```
#[must_use]
pub fn is_printed(c: char) -> bool {
    c == ' ' || PRINTED.contains(category(c))
}

/// A format character or a line or paragraph separator: one that changes a line of text and shows nothing itself.
///
/// # Examples
///
/// ```
/// use semaffore_rules::is_unseen_format;
///
/// assert!(is_unseen_format('\u{202e}') && is_unseen_format('\u{2028}'));
/// assert!(!is_unseen_format('\u{301}') && !is_unseen_format('\u{a0}'));
/// ```
#[must_use]
pub fn is_unseen_format(c: char) -> bool {
    matches!(
        category(c),
        GeneralCategory::Format
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
    )
}

/// The text between double quotes with the escapes of Go's `%q`.
///
/// ```
/// assert_eq!(semaffore_rules::go_quoted("a\u{1}\u{a0}"), r#""a\x01\u00a0""#);
/// ```
#[must_use]
pub fn go_quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len().saturating_add(2));
    out.push('"');
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{b}' => out.push_str("\\v"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0'..='\u{1f}' | '\u{7f}' => out.extend(format!("\\x{:02x}", u32::from(c)).chars()),
            _ if is_printed(c) => out.push(c),
            '\u{80}'..='\u{ffff}' => out.extend(format!("\\u{:04x}", u32::from(c)).chars()),
            _ => out.extend(format!("\\U{:08x}", u32::from(c)).chars()),
        }
    }
    out.push('"');
    out
}
