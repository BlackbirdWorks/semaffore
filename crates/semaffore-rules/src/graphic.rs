//! The characters that Go prints as they are (`unicode.IsPrint` and `unicode.IsGraphic`), by their Unicode category.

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

/// Go `unicode.IsGraphic`: as [`is_printed`], and every other space.
///
/// # Examples
///
/// ```
/// use semaffore_rules::is_graphic;
///
/// assert!(is_graphic('\u{a0}') && !is_graphic('\u{2028}'));
/// ```
#[must_use]
pub fn is_graphic(c: char) -> bool {
    is_printed(c) || category(c) == GeneralCategory::SpaceSeparator
}
