//! Small text helpers.

use std::borrow::Cow;
use std::str::Utf8Error;

/// Lower-case hex of bytes.
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::hex(&[0x0a, 0xff]), "0aff");
/// ```
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    const_hex::encode(bytes)
}

/// The shortest text that the SIMD check of UTF-8 is faster for than that of `std`.
const SIMD_UTF8_BYTES: usize = 128;

/// [`std::str::from_utf8`], with the vector check of the processor for a long text.
///
/// # Errors
///
/// The error of `std`, which says where the first byte that is not UTF-8 is.
///
/// ```
/// assert_eq!(semaffore_core::utf8(b"a"), Ok("a"));
/// assert_eq!(semaffore_core::utf8(b"a\xff").map_err(|e| e.valid_up_to()), Err(1));
/// ```
pub fn utf8(bytes: &[u8]) -> Result<&str, Utf8Error> {
    // a long text takes several times as long to check without SIMD, a short one of ASCII takes longer with it
    if bytes.len() >= SIMD_UTF8_BYTES
        && let Ok(text) = simdutf8::basic::from_utf8(bytes)
    {
        return Ok(text);
    }
    // the SIMD check does not say where it failed
    std::str::from_utf8(bytes)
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
        _ => return utf8(body).ok().map(Cow::Borrowed),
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
