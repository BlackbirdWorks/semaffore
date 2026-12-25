//! A `Last-Event-ID` of any text: no panic, and at most the one event that catches the client up.

#![no_main]

use std::sync::Arc;

use libfuzzer_sys::fuzz_target;
use semaffore_stream::hub::{Config, Hub, MAX_LAST_EVENT_ID};

fuzz_target!(|input: (&str, &str)| {
    let (etag, last) = input;
    let config = Config {
        etag: etag.to_owned(),
        stamp: None,
        modified: None,
        snapshot: 1,
    };
    let mut client = Arc::new(Hub::default()).subscribe("set", false);
    let caught_up = client.begin(&config, Some(last)).is_some();
    let held = last.len() <= MAX_LAST_EVENT_ID && !last.contains('\0') && last == config.id();
    assert_eq!(caught_up, !last.is_empty() && !held);
});
