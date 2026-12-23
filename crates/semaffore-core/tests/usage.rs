//! Rows of the usage ledger (semaphore `internal/relay/service/usage/ledger_test.go`: counts, last use, drain).

use std::sync::Arc;

use semaffore_core::usage::{UsageLedger, UsageRecord};
use std::collections::BTreeSet;

/// One answer of one flag, counted as a published flag set counts it.
fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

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
    count(&ledger, "a", "f", 100);
    count(&ledger, "a", "f", 90);
    count(&ledger, "a", "g", 95);
    count(&ledger, "b", "f", 80);
    assert_eq!(
        ledger.drain(),
        [
            record("a", "f", 2, 100),
            record("a", "g", 1, 95),
            record("b", "f", 1, 80)
        ]
    );
    assert_eq!(ledger.drain(), [], "counters start again from zero");
    count(&ledger, "a", "f", 200);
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
                    count(&ledger, "s", "f", 7);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(ledger.drain(), [record("s", "f", 4000, 7)]);
}

#[test]
fn a_count_of_the_whole_set_reaches_every_flag_and_a_list_only_the_flags_held() {
    let ledger = UsageLedger::new();
    let set = ledger.retain("s", ["a", "b", "c"].into_iter());
    set.count_all(10);
    set.count_list(&BTreeSet::from(["a".to_owned(), "ghost".to_owned()]), 20);
    set.count_list(&BTreeSet::new(), 15);
    set.count("ghost", 30);
    assert_eq!(
        ledger.drain(),
        [
            record("s", "a", 3, 20),
            record("s", "b", 2, 15),
            record("s", "c", 2, 15)
        ]
    );
}

/// semaphore `retire`: generations share the counter of a flag, and the counter of a flag no generation holds stays
/// for one whole drain without use.
#[test]
fn a_counter_is_dropped_only_when_no_generation_holds_it_and_a_drain_found_it_unused() {
    let ledger = UsageLedger::new();
    let old = ledger.retain("s", ["a", "b"].into_iter());
    old.count_all(1);
    let new = ledger.retain("s", std::iter::once("a"));
    drop(old);
    assert_eq!(
        ledger.drain(),
        [record("s", "a", 1, 1), record("s", "b", 1, 1)],
        "the last counts of the old generation"
    );
    assert_eq!(ledger.drain(), []);
    assert_eq!(ledger.counters(), 2, "the window of grace");
    assert_eq!(ledger.drain(), []);
    assert_eq!(ledger.counters(), 1, "b is gone, a is held");
    drop(new);
    for _ in 0..2 {
        assert_eq!(ledger.drain(), []);
    }
    assert_eq!(ledger.counters(), 0);
}

#[test]
fn reloads_with_no_drain_hold_no_more_counter_sets_and_lose_no_count() {
    let ledger = UsageLedger::new();
    let mut held = ledger.retain("s", ["a", "b"].into_iter());
    for _ in 0..100 {
        held.count_all(1);
        held = ledger.retain("s", ["a", "b"].into_iter());
    }
    // the published set and the one it replaced, which was still held when it was published
    assert_eq!(ledger.sets(), 2);
    assert_eq!(
        ledger.drain(),
        [record("s", "a", 100, 1), record("s", "b", 100, 1)]
    );
    assert_eq!(ledger.sets(), 1);
}

/// A drain that takes a count also sees its time, also for the first count of a counter.
#[test]
fn a_drain_beside_a_first_count_never_reads_a_zero_time() {
    let ledger = UsageLedger::new();
    let flags: Vec<String> = (0..2000).map(|at| format!("f{at:04}")).collect();
    let set = ledger.retain("s", flags.iter().map(String::as_str));
    let records = std::thread::scope(|scope| {
        let counting = scope.spawn(|| flags.iter().for_each(|flag| set.count(flag, 7)));
        let mut records = Vec::new();
        while !counting.is_finished() {
            records.extend(ledger.drain());
        }
        records.extend(ledger.drain());
        records
    });
    assert_eq!(records.len(), flags.len());
    assert!(
        records
            .iter()
            .all(|one| (one.count, one.last_used) == (1, 7))
    );
}
