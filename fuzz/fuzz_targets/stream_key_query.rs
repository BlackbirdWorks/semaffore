#![no_main]

//! Fuzz target for `semaffore_http::query_value`, the key of a stream in its query (semaphore `FuzzQueryValue`).

use libfuzzer_sys::fuzz_target;
use semaffore_http::query_value;

/// The parameter that holds the key of a stream.
const KEY: &str = "apiKey";

fuzz_target!(|data: &[u8]| {
    let Ok(raw) = std::str::from_utf8(data) else {
        return;
    };
    let got = query_value(raw, "apiKey");
    if let Some(value) = &got {
        // a decoded value is never longer than the text it came from
        assert!(value.len() <= raw.len());
        // a pair that does not parse is not the key, so one before it changes nothing
        if raw.matches('&').count() < 9_998 {
            let after = format!("{KEY}=%zz&{KEY}=a;b&{raw}");
            assert_eq!(
                query_value(&after, "apiKey").as_deref(),
                Some(value.as_ref())
            );
        }
    }
    // the first value wins
    let first = format!("apiKey=first&{raw}");
    if raw.matches('&').count() < 9_999 {
        assert_eq!(
            query_value(&first, "apiKey").as_deref(),
            Some(&b"first"[..])
        );
    }
});
