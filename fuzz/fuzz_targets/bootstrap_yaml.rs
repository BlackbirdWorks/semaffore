#![no_main]

//! Fuzz target for `semaffore_config::Bootstrap::from_yaml_with`: no panic, one answer, and no error or `Debug` that shows a
//! value it must not.

#[path = "../shared/marker.rs"]
mod marker;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{Bootstrap, Overrides};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let first = Bootstrap::from_yaml_with(text, &Overrides::default());
    let second = Bootstrap::from_yaml_with(text, &Overrides::default());
    assert_eq!(first.is_ok(), second.is_ok());
    if let (Err(a), Err(b)) = (&first, &second) {
        assert_eq!(a.to_string(), b.to_string());
    }
    if let Some(marked) = marker::Marked::of(text) {
        marked.check(&Bootstrap::from_yaml_with(
            &marked.text,
            &Overrides::default(),
        ));
    }
});
