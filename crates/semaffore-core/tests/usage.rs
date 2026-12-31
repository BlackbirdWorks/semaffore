//! Rows of the usage ledger (semaphore `internal/relay/service/usage/ledger_test.go`: counts, last use, drain).

use semaffore_testhelpers::count;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{UsageLedger, UsageRecord};
use std::collections::BTreeSet;

fn record(set: &str, flag: &str, count: i64, last: i64) -> UsageRecord {
    UsageRecord {
        flag_set: set.to_owned(),
        flag: flag.to_owned(),
        count,
        last_used: last,
    }
}

#[rstest]
fn a_drain_hands_over_each_used_flag_and_starts_again() {
    let ledger = UsageLedger::new();
    count(&ledger, "a", "f", 100);
    count(&ledger, "a", "f", 90);
    count(&ledger, "a", "g", 95);
    count(&ledger, "b", "f", 80);
    assert_eq!(
        ledger.drain_at(i64::MAX),
        [
            record("a", "f", 2, 100),
            record("a", "g", 1, 95),
            record("b", "f", 1, 80)
        ]
    );
    assert_eq!(
        ledger.drain_at(i64::MAX),
        [],
        "counters start again from zero"
    );
    count(&ledger, "a", "f", 200);
    assert_eq!(ledger.drain_at(i64::MAX), [record("a", "f", 1, 200)]);
}

#[rstest]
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
    assert_eq!(ledger.drain_at(i64::MAX), [record("s", "f", 4000, 7)]);
}

#[rstest]
fn a_count_of_the_whole_set_reaches_every_flag_and_a_list_only_the_flags_held() {
    let ledger = UsageLedger::new();
    let set = ledger.retain("s", ["a", "b", "c"].into_iter());
    set.count_all(10);
    set.count_list(&BTreeSet::from(["a".to_owned(), "ghost".to_owned()]), 20);
    set.count_list(&BTreeSet::new(), 15);
    set.count("ghost", 30);
    assert_eq!(
        ledger.drain_at(i64::MAX),
        [
            record("s", "a", 3, 20),
            record("s", "b", 2, 15),
            record("s", "c", 2, 15)
        ]
    );
}

/// semaphore `retire`: generations share the counter of a flag, and the counter of a flag no generation holds stays
/// for one whole drain without use.
#[rstest]
fn a_counter_is_dropped_only_when_no_generation_holds_it_and_a_drain_found_it_unused() {
    let ledger = UsageLedger::new();
    let old = ledger.retain("s", ["a", "b"].into_iter());
    old.count_all(1);
    let new = ledger.retain("s", std::iter::once("a"));
    drop(old);
    assert_eq!(
        ledger.drain_at(i64::MAX),
        [record("s", "a", 1, 1), record("s", "b", 1, 1)],
        "the last counts of the old generation"
    );
    assert_eq!(ledger.drain_at(i64::MAX), []);
    assert_eq!(ledger.counters(), 2, "the window of grace");
    assert_eq!(ledger.drain_at(i64::MAX), []);
    assert_eq!(ledger.counters(), 1, "b is gone, a is held");
    drop(new);
    for _ in 0..2 {
        assert_eq!(ledger.drain_at(i64::MAX), []);
    }
    assert_eq!(ledger.counters(), 0);
}

#[rstest]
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
        ledger.drain_at(i64::MAX),
        [record("s", "a", 100, 1), record("s", "b", 100, 1)]
    );
    assert_eq!(ledger.sets(), 1);
}

/// A drain that takes a count also sees its time, also for the first count of a counter.
#[rstest]
fn a_drain_beside_a_first_count_never_reads_a_zero_time() {
    let ledger = UsageLedger::new();
    let flags: Vec<String> = (0..2000).map(|at| format!("f{at:04}")).collect();
    let set = ledger.retain("s", flags.iter().map(String::as_str));
    let records = std::thread::scope(|scope| {
        let counting = scope.spawn(|| flags.iter().for_each(|flag| set.count(flag, 7)));
        let mut records = Vec::new();
        while !counting.is_finished() {
            records.extend(ledger.drain_at(i64::MAX));
        }
        records.extend(ledger.drain_at(i64::MAX));
        records
    });
    assert_eq!(records.len(), flags.len());
    assert!(
        records
            .iter()
            .all(|one| (one.count, one.last_used) == (1, 7))
    );
}

/// A day, the step of a clock that was ahead.
const AHEAD: i64 = 86_400 + 1_000;

#[rstest]
// one request of a clock a day ahead, then the clock is right again: the window of that request ends at its real time
#[case::inside_a_window(&[(&[AHEAD, 1_010][..], 1_060, 1_060), (&[1_070][..], 1_120, 1_070), (&[1_130][..], 1_180, 1_130)])]
// a drain ran while the clock was ahead: it can only say what the clock said, and the next one starts again
#[case::over_a_whole_drain(&[(&[AHEAD][..], AHEAD, AHEAD), (&[1_070][..], 1_120, 1_070), (&[1_130][..], 1_180, 1_130)])]
#[case::a_step_back_between_drains(&[(&[500][..], 600, 500), (&[400][..], 450, 400)])]
fn a_clock_that_was_ahead_does_not_date_the_later_windows(
    #[values(false, true)] whole_set: bool,
    #[case] windows: &[(&[i64], i64, i64)],
) {
    let ledger = UsageLedger::new();
    let set = ledger.retain("s", std::iter::once("f"));
    for &(requests, now, last) in windows {
        for &at in requests {
            if whole_set {
                set.count_all(at);
            } else {
                set.count("f", at);
            }
        }
        let count = i64::try_from(requests.len()).unwrap();
        assert_eq!(ledger.drain_at(now), [record("s", "f", count, last)]);
    }
}

/// A request that counts while a drain takes its time and its count keeps a date: the one it was made at.
#[rstest]
#[case::one_flag(false)]
#[case::whole_set(true)]
fn a_request_that_counts_while_a_drain_runs_keeps_its_own_time(#[case] whole_set: bool) {
    let ledger = UsageLedger::new();
    let set = ledger.retain("s", std::iter::once("f"));
    let records = std::thread::scope(|scope| {
        let requests = scope.spawn(|| {
            for _ in 0..20_000 {
                if whole_set {
                    set.count_all(7);
                } else {
                    set.count("f", 7);
                }
            }
        });
        let mut records = Vec::new();
        while !requests.is_finished() {
            records.extend(ledger.drain_at(100));
        }
        records.extend(ledger.drain_at(100));
        records
    });
    assert_eq!(records.iter().map(|r| r.count).sum::<i64>(), 20_000);
    assert_eq!(records.iter().find(|r| r.last_used != 7), None);
}
