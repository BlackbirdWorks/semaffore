#![no_main]

//! Fuzz target for `semaffore_config::SetFile::from_yaml` and `FlagSetDocument::from_yaml`.

#[path = "../shared/marker.rs"]
mod marker;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{FlagSetDocument, SetFile};
use semaffore_core::source::MAX_SET_FILE_BYTES;

fuzz_target!(|data: &[u8]| {
    // the relay refuses a set file over this size before it reads it
    if data.len() as u64 > MAX_SET_FILE_BYTES {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    assert_eq!(SetFile::from_yaml(text).ok(), SetFile::from_yaml(text).ok());
    assert_eq!(
        FlagSetDocument::from_yaml(text).ok(),
        FlagSetDocument::from_yaml(text).ok()
    );
    if let Some(marked) = marker::Marked::of(text) {
        marked.check(&SetFile::from_yaml(&marked.text));
        marked.check(&FlagSetDocument::from_yaml(&marked.text));
    }
});
