//! The bytes of a document file as text.

use std::borrow::Cow;

/// The text of a document as semaphore's YAML reader takes it: UTF-16 behind its byte order mark, else UTF-8. The mark
/// stays in the text, as the mark of a UTF-8 file does, so the readers count a second one. `None` for a body that is
/// neither.
pub(super) fn of(body: &[u8]) -> Option<Cow<'_, str>> {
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
