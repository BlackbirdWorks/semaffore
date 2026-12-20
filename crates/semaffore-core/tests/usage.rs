//! Rows of the usage ledger (semaphore `internal/relay/service/usage/ledger_test.go`: counts, last use, drain).

use std::sync::Arc;

use semaffore_core::usage::{UsageLedger, UsageRecord};

fn record(set: &str, flag: &str, count: i64, last: i64) -> UsageRecord {
    UsageRecord {
        flag_set: set.to_owned(),
        flag: flag.to_owned(),
        count,
        last_used: last,
    }
}

#[test]
fn a_drain_hands_over_each_used_flag_and_starts_again() {
    let ledger = UsageLedger::new();
    ledger.count("a", "f", 100);
    ledger.count("a", "f", 90);
    ledger.count("a", "g", 95);
    ledger.count("b", "f", 80);
    assert_eq!(
        ledger.drain(),
        [
            record("a", "f", 2, 100),
            record("a", "g", 1, 95),
            record("b", "f", 1, 80)
        ]
    );
    assert_eq!(ledger.drain(), [], "counters start again from zero");
    ledger.count("a", "f", 200);
    assert_eq!(ledger.drain(), [record("a", "f", 1, 200)]);
}

#[test]
fn counts_from_many_threads_add_up() {
    let ledger = Arc::new(UsageLedger::new());
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let ledger = Arc::clone(&ledger);
            std::thread::spawn(move || {
                for _ in 0..1000 {
                    ledger.count("s", "f", 7);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(ledger.drain(), [record("s", "f", 4000, 7)]);
}
