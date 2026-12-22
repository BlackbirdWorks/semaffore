#![no_main]

//! Fuzz target for `semaffore_http::request::decode_context`.

use libfuzzer_sys::fuzz_target;
use semaffore_http::request::decode_context;

fuzz_target!(|data: &[u8]| {
    let first = decode_context(data);
    let second = decode_context(data);
    assert_eq!(first.is_ok(), second.is_ok());
    if let (Ok(a), Ok(b)) = (first, second) {
        assert_eq!(a, b);
    }
});
