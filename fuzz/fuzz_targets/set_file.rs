#![no_main]

//! Fuzz target for `semaffore_config::SetFile::from_yaml` and `FlagSetDocument::from_yaml`.

use libfuzzer_sys::fuzz_target;
use semaffore_config::{FlagSetDocument, SetFile};

// Cap input length because unclosed YAML flow nesting is quadratic in the scanner (issue #91).
const MAX_INPUT_LEN: usize = 4096;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_INPUT_LEN {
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
});
