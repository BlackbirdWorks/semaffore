#![no_main]

//! Fuzz target for `semaffore_http::collect::decode_events`: every event is accounted for, the limit holds, and what
//! is kept is the same whether or not the exporters are there.

use libfuzzer_sys::fuzz_target;
use semaffore_http::collect::{Admission, decode_events};

const LIMIT: u64 = 8;

fuzz_target!(|data: &[u8]| {
    let kept = Admission {
        limit: LIMIT,
        has_flag: &|key| key == "pub",
        takes: &|_| true,
    };
    let dropped = Admission {
        takes: &|_| false,
        ..kept
    };
    match (decode_events(data, &kept), decode_events(data, &dropped)) {
        (Ok(batch), Ok(none)) => {
            let events = u64::try_from(batch.events.len()).unwrap();
            assert!(batch.received <= LIMIT);
            let dropped = batch.invalid + batch.not_public + batch.oversized;
            assert_eq!(events + dropped, batch.received);
            assert!(batch.millis <= events + batch.oversized);
            for event in &batch.events {
                let _ = event.within_bounds();
            }
            assert!(none.events.is_empty());
            let bytes = u64::try_from(data.len()).unwrap();
            assert!(none.held <= 80 * bytes);
            assert!(batch.held <= 130 * bytes + (65 << 10));
            assert_eq!(
                (none.received, none.invalid, none.not_public, none.millis),
                (
                    batch.received,
                    batch.invalid,
                    batch.not_public,
                    batch.millis
                )
            );
        }
        (Err(a), Err(b)) => assert_eq!(a, b),
        (a, b) => panic!("one is refused: {} {}", a.is_ok(), b.is_ok()),
    }
});
