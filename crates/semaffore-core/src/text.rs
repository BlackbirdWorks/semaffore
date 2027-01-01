//! Small text helpers.

use std::borrow::Cow;

const HEX: [u8; 16] = *b"0123456789abcdef";

/// Lower-case hex of bytes.
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::hex(&[0x0a, 0xff]), "0aff");
/// ```
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len().saturating_mul(2));
    for &byte in bytes {
        if let Some(&hi) = HEX.get(usize::from(byte >> 4)) {
            out.push(hi);
        }
        if let Some(&lo) = HEX.get(usize::from(byte & 0x0f)) {
            out.push(lo);
        }
    }
    String::from_utf8(out).unwrap_or_default()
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
