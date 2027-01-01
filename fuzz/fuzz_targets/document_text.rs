#![no_main]

//! Fuzz target for `semaffore_core::document` on raw bytes: the text it gives is the one the standard library decodes,
//! and there is none for a text that starts with two byte order marks.

use libfuzzer_sys::fuzz_target;
use semaffore_core::document;

/// The text of a document, read with the UTF-16 decoder of the standard library.
fn reference(body: &[u8]) -> Option<String> {
    let units = |read: fn([u8; 2]) -> u16| {
        let pairs: Vec<u16> = body
            .chunks(2)
            .map(|pair| pair.try_into().ok().map(read))
            .collect::<Option<_>>()?;
        String::from_utf16(&pairs).ok()
    };
    if body.starts_with(&[0xff, 0xfe]) {
        units(u16::from_le_bytes)
    } else if body.starts_with(&[0xfe, 0xff]) {
        units(u16::from_be_bytes)
    } else {
        String::from_utf8(body.to_vec()).ok()
    }
}

fuzz_target!(|data: &[u8]| {
    let text = document(data);
    // The Go relay's YAML reader refuses a second byte order mark, so `document` gives no text for two.
    let want = reference(data).filter(|text| !text.starts_with("\u{feff}\u{feff}"));
    assert_eq!(text.as_deref(), want.as_deref());

    let Some(text) = text else {
        return;
    };
    if text.starts_with('\u{feff}') {
        return;
    }
    let marked = format!("\u{feff}{text}");
    for bytes in [u16::to_le_bytes, u16::to_be_bytes] {
        let wide: Vec<u8> = marked.encode_utf16().flat_map(bytes).collect();
        assert_eq!(document(&wide).as_deref(), Some(marked.as_str()));
    }
});
