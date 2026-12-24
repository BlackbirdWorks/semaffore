#![no_main]

//! Fuzz target for `semaffore_http::request::decode_flag_list`.

use libfuzzer_sys::fuzz_target;
use semaffore_http::request::decode_flag_list;

fuzz_target!(|data: &[u8]| {
    let Ok(flags) = decode_flag_list(data) else {
        return;
    };
    // what was read is read again from its plain form
    let plain = serde_json::json!({ "flags": flags }).to_string();
    assert_eq!(decode_flag_list(plain.as_bytes()), Ok(flags));
});
