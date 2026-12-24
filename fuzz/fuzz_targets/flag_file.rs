#![no_main]

//! Fuzz target for `semaffore_config::Flags::from_yaml_noting`.

use libfuzzer_sys::fuzz_target;
use semaffore_config::Flags;
use semaffore_core::source::MAX_OBJECT_BYTES;

fuzz_target!(|data: &[u8]| {
    // the relay refuses a flag file over this size before it reads it
    if data.len() as u64 > MAX_OBJECT_BYTES {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let first = Flags::from_yaml_noting(text);
    let second = Flags::from_yaml_noting(text);
    assert_eq!(first.is_ok(), second.is_ok());
});
