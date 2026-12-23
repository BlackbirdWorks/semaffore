#![no_main]

//! Fuzz target for `semaffore_config::Bootstrap::from_yaml_with`.

use libfuzzer_sys::fuzz_target;
use semaffore_config::{Bootstrap, Overrides};

// Cap input length because unclosed YAML flow nesting is quadratic in the scanner (issue #91).
const MAX_INPUT_LEN: usize = 4096;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_INPUT_LEN {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let first = Bootstrap::from_yaml_with(text, &Overrides::default());
    let second = Bootstrap::from_yaml_with(text, &Overrides::default());
    assert_eq!(first.is_ok(), second.is_ok());
    if let (Err(a), Err(b)) = (&first, &second) {
        assert_eq!(a.to_string(), b.to_string());
    }
});
