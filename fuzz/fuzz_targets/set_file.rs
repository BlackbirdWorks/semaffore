#![no_main]

//! Fuzz target for `semaffore_config::SetFile::from_yaml` and `FlagSetDocument::from_yaml`.

#[path = "../shared/marker.rs"]
mod marker;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{FlagSetDocument, SetFile};
use semaffore_core::MAX_SET_FILE_BYTES;

fuzz_target!(|data: &[u8]| {
    // the relay refuses a set file over this size before it reads it
    if u64::try_from(data.len()).map_or(true, |len| len > MAX_SET_FILE_BYTES) {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    assert_eq!(SetFile::from_yaml(text).ok(), SetFile::from_yaml(text).ok());
    // what `check` reads of the same text
    let entries = SetFile::sound_entries(text);
    let lines = SetFile::lines_of(text, ["flags[0]", "apiKeys"].into_iter());
    assert_eq!((entries.len(), lines.len()), (2, 2));
    let _ = (SetFile::read_faults(text), SetFile::partial(text));
    assert_eq!(
        FlagSetDocument::from_yaml(text).ok(),
        FlagSetDocument::from_yaml(text).ok()
    );
    if let Some(marked) = marker::Marked::of(text) {
        marked.check("input", &SetFile::from_yaml(&marked.text));
        marked.check("input", &FlagSetDocument::from_yaml(&marked.text));
    }
});
