#![no_main]

//! Fuzz target for `semaffore_config::SegmentsDocument::from_yaml_noting`.

#[path = "../shared/marker.rs"]
mod marker;

use libfuzzer_sys::fuzz_target;
use semaffore_config::SegmentsDocument;
use semaffore_core::source::MAX_OBJECT_BYTES;

fuzz_target!(|data: &[u8]| {
    // the relay refuses a segments document over this size before it reads it
    if data.len() as u64 > MAX_OBJECT_BYTES {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let first = SegmentsDocument::from_yaml_noting(text);
    let second = SegmentsDocument::from_yaml_noting(text);
    assert_eq!(first.is_ok(), second.is_ok());
    if let Some(marked) = marker::Marked::of(text) {
        marked.check(&SegmentsDocument::from_yaml_noting(&marked.text));
    }
});
