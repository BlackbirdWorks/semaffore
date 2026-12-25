//! An `Origin` and a `Host` of any text: no panic, a request without an origin passes, and an origin passes on a TLS
//! connection to its own relay only as `https`.

#![no_main]

use libfuzzer_sys::fuzz_target;
use semaffore_http::ws::origin_allowed;

fuzz_target!(|input: (&str, &str, bool)| {
    let (origin, host, tls) = input;
    let allowed = origin_allowed(Some(origin), Some(host), tls, &[]);
    assert!(origin_allowed(None, Some(host), tls, &[]));
    assert!(origin_allowed(
        Some(origin),
        Some(host),
        tls,
        &["*".to_owned()]
    ));
    if allowed && tls && !origin.is_empty() {
        assert!(
            origin
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("https:"),
            "{origin:?}"
        );
    }
});
