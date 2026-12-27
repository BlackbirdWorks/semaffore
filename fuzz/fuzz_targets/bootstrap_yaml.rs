#![no_main]

//! Fuzz target for `semaffore_config::Bootstrap::from_yaml_with`: no panic, one answer, and no error or `Debug` that shows a
//! value it must not.

#[path = "../shared/marker.rs"]
mod marker;
#[path = "../shared/secrets.rs"]
mod secrets;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{Bootstrap, Overrides};

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    // what `check` reads of a file the start refuses
    let checked = Bootstrap::check_rules(text, &Overrides::default());
    let _ = (
        checked.written("flagSets.sources[0]"),
        Bootstrap::read_faults(text),
    );
    let first = Bootstrap::from_yaml_with(text, &Overrides::default());
    let second = Bootstrap::from_yaml_with(text, &Overrides::default());
    assert_eq!(first.is_ok(), second.is_ok());
    if let (Err(a), Err(b)) = (&first, &second) {
        assert_eq!(a.to_string(), b.to_string());
    }
    secrets::check_markers("input", text);
});
