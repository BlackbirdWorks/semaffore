//! Rows of the usage ledger (semaphore `internal/relay/service/usage/ledger_test.go`: counts, last use, drain).

use semaffore_testhelpers::count;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::UsageRecord;
use semaffore_usage::UsageLedger;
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
        assert_eq!(
            ledger.drain_at(now),
            [record("s", "f", count, last)],
            "the window drained at {now}"
        );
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

#[rstest]
#[case::an_empty_ledger(UsageLedger::new())]
#[case::as_the_default(UsageLedger::default())]
fn new(#[case] ledger: UsageLedger) {
    let got = (ledger.counters(), ledger.sets(), ledger.registrations());
    assert_eq!(got, (0, 0, 0));
}

#[rstest]
#[case::no_flag(&[], 0)]
#[case::each_flag(&["a", "b"], 2)]
#[case::a_name_twice(&["a", "a"], 1)]
fn retain(#[case] flags: &[&str], #[case] want: usize) {
    let ledger = UsageLedger::new();
    let held = ledger.retain("s", flags.iter().copied());
    held.count_all(1);
    assert_eq!(ledger.drain_at(i64::MAX).len(), want);
}

#[rstest]
#[case::of_one_set(&["s"], 2)]
#[case::of_two_sets_with_the_same_flags(&["s", "t"], 4)]
#[case::of_two_generations_of_one_set(&["s", "s"], 2)]
fn counters(#[case] sets: &[&str], #[case] want: usize) {
    let ledger = UsageLedger::new();
    let _held: Vec<_> = sets
        .iter()
        .map(|set| ledger.retain(set, ["a", "b"].into_iter()))
        .collect();
    assert_eq!(ledger.counters(), want);
}

#[rstest]
#[case::none(0)]
#[case::each_held_set(3)]
fn sets(#[case] retained: usize) {
    let ledger = UsageLedger::new();
    let _held: Vec<_> = (0..retained)
        .map(|_| ledger.retain("s", std::iter::once("a")))
        .collect();
    assert_eq!(ledger.sets(), retained);
}

#[rstest]
#[case::none(0)]
#[case::every_one_that_was_made(3)]
fn registrations(#[case] retained: u64) {
    let ledger = UsageLedger::new();
    for _ in 0..retained {
        drop(ledger.retain("s", std::iter::once("a")));
    }
    assert_eq!(ledger.registrations(), retained);
}

#[rstest]
#[case::the_time_of_the_use(100, 200, 100)]
#[case::no_use_is_after_the_drain(100, 90, 90)]
fn drain_at(#[case] used: i64, #[case] drained: i64, #[case] want: i64) {
    let ledger = UsageLedger::new();
    count(&ledger, "s", "f", used);
    assert_eq!(ledger.drain_at(drained), [record("s", "f", 1, want)]);
}

#[rstest]
#[case::a_flag_of_the_set("a", vec![record("s", "a", 1, 5)])]
#[case::a_flag_it_does_not_hold("z", vec![])]
fn set_counters_count(#[case] flag: &str, #[case] want: Vec<UsageRecord>) {
    let ledger = UsageLedger::new();
    let held = ledger.retain("s", ["a", "b"].into_iter());
    held.count(flag, 5);
    assert_eq!(ledger.drain_at(i64::MAX), want);
}

#[rstest]
#[case::the_listed_flags(&["b"], vec![record("s", "b", 1, 5)])]
#[case::an_empty_list_is_the_whole_set(&[], vec![record("s", "a", 1, 5), record("s", "b", 1, 5)])]
#[case::unknown_names_only(&["z"], vec![])]
fn count_list(#[case] listed: &[&str], #[case] want: Vec<UsageRecord>) {
    let ledger = UsageLedger::new();
    let held = ledger.retain("s", ["a", "b"].into_iter());
    let listed: BTreeSet<String> = listed.iter().map(|&flag| flag.to_owned()).collect();
    held.count_list(&listed, 5);
    assert_eq!(ledger.drain_at(i64::MAX), want);
}

#[rstest]
#[case::once(&[5], 1, 5)]
#[case::the_latest_time_stays(&[9, 5], 2, 9)]
fn count_all(#[case] times: &[i64], #[case] counted: i64, #[case] last: i64) {
    let ledger = UsageLedger::new();
    let held = ledger.retain("s", std::iter::once("a"));
    for &now in times {
        held.count_all(now);
    }
    assert_eq!(ledger.drain_at(i64::MAX), [record("s", "a", counted, last)]);
}

/// Two generations of one flag set, and the ledger itself, hold one copy of a flag key.
#[rstest]
#[case::while_the_first_generation_is_held(true)]
#[case::after_the_first_generation_is_dropped(false)]
fn retain_shares_the_flag_keys(#[case] first_held: bool) {
    let ledger = UsageLedger::new();
    let first = ledger.retain("default", std::iter::once("feature-a"));
    let key = first.flags().next().map(str::as_ptr);
    let first = first_held.then_some(first);
    let second = ledger.retain("default", std::iter::once("feature-a"));
    assert_eq!(second.flags().next().map(str::as_ptr), key);
    drop(first);
}
