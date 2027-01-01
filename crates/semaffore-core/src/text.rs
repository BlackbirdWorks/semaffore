//! Small text helpers.

use std::borrow::Cow;

/// Lower-case hex of bytes.
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::hex(&[0x0a, 0xff]), "0aff");
/// ```
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        out.extend(char::from_digit(u32::from(byte >> 4), 16));
        out.extend(char::from_digit(u32::from(byte & 0x0f), 16));
    }
    out
}

/// The text of a document as semaphore's YAML reader takes it.
///
/// UTF-16 behind its byte order mark, else UTF-8. The mark stays in the text, as the mark of a UTF-8 file does, so the
/// readers see it. `None` for a body that is neither, and for a text that starts with two marks, which `yaml.v3`
/// refuses.
///
/// ```
/// assert_eq!(semaffore_core::document(b"a").as_deref(), Some("a"));
/// assert_eq!(semaffore_core::document("\u{feff}\u{feff}a".as_bytes()), None);
/// ```
#[must_use]
pub fn document(body: &[u8]) -> Option<Cow<'_, str>> {
    decoded(body).filter(|text| !text.starts_with("\u{feff}\u{feff}"))
}

fn decoded(body: &[u8]) -> Option<Cow<'_, str>> {
    let unit = match body {
        [0xff, 0xfe, ..] => u16::from_le_bytes,
        [0xfe, 0xff, ..] => u16::from_be_bytes,
        _ => return std::str::from_utf8(body).ok().map(Cow::Borrowed),
    };
    let (pairs, cut) = body.as_chunks::<2>();
    if !cut.is_empty() {
        return None;
    }
    char::decode_utf16(pairs.iter().map(|pair| unit(*pair)))
        .collect::<Result<String, _>>()
        .ok()
        .map(Cow::Owned)
}
