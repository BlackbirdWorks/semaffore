#![no_main]

//! Fuzz target for `semaffore_http::configsync::Target::from_query`.

use libfuzzer_sys::fuzz_target;
use semaffore_http::configsync::Target;

fuzz_target!(|data: &[u8]| {
    let Ok(raw) = std::str::from_utf8(data) else {
        return;
    };
    let first = Target::from_query(raw);
    let second = Target::from_query(raw);
    assert_eq!(first, second);
    if let Some(target) = first {
        let _ = target.behind("v1", None);
        let _ = target.behind("", Some(jiff::Timestamp::UNIX_EPOCH));
    }
});
