//! The flusher on a recording sink and injected ticks: no timer, no sleep.

#![cfg(test)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use semaffore_core::flush::{FLAGS_PER_CHUNK, FlushSettings, Flusher, OnExhausted, RetrySettings};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::{
    Attr, Component, Parent, ServerStart, Span, SpanEnd, SpanKind, SpanLink, Trace, Tracer,
};
use semaffore_core::usage::{
    AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink,
};
use semaffore_testhelpers::{ManualWaiter, MemoryUsageSink, capture_logs};
use tokio::sync::watch;

/// One answer of one flag, counted as a published flag set counts it.
fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

fn flusher(
    ledger: &Arc<UsageLedger>,
    sink: &Arc<MemoryUsageSink>,
    settings: FlushSettings,
) -> Flusher {
    Flusher::new(
        "usage",
        Arc::clone(ledger),
        Arc::<MemoryUsageSink>::clone(sink),
        settings,
    )
}

fn total(sink: &MemoryUsageSink, set: &str, flag: &str) -> i64 {
    sink.totals()
        .get(&(set.to_owned(), flag.to_owned()))
        .copied()
        .unwrap_or(0)
}

#[tokio::test]
async fn a_tick_flushes_and_the_stop_flushes_once_more() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = Arc::new(ManualWaiter::new());
    let flusher = Arc::new(flusher(&ledger, &sink, FlushSettings::default()));
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (flusher, waiter) = (Arc::clone(&flusher), Arc::clone(&waiter));
        tokio::spawn(async move { flusher.run(&*waiter, stopped).await })
    };
    count(&ledger, "tenant", "a", 100);
    count(&ledger, "tenant", "a", 101);
    waiter.tick();
    // the second flush of the loop is the drain: wait for the first through the stats, bounded by the test timeout
    while flusher.stats().chunks() == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(total(&sink, "tenant", "a"), 2, "flush on tick");
    count(&ledger, "tenant", "b", 102);
    stop.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(total(&sink, "tenant", "b"), 1, "the shutdown flush");
    assert_eq!(flusher.stats().flushes(), 2);
}

#[tokio::test]
async fn a_flag_set_is_cut_into_chunks_of_500_flags() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let flusher = flusher(&ledger, &sink, FlushSettings::default());
    let rows = [
        ("big", 1200_usize),
        ("small", 3),
        ("exact", FLAGS_PER_CHUNK),
    ];
    for (set, flags) in rows {
        for n in 0..flags {
            count(&ledger, set, &format!("flag-{n:05}"), 10);
        }
    }
    flusher.flush(&waiter).await;
    let sizes: Vec<(String, usize)> = sink
        .batches()
        .iter()
        .map(|b| (b[0].flag_set.clone(), b.len()))
        .collect();
    let want = [
        ("big", 500),
        ("big", 500),
        ("big", 200),
        ("exact", 500),
        ("small", 3),
    ];
    let want: Vec<(String, usize)> = want.iter().map(|(s, n)| ((*s).to_owned(), *n)).collect();
    assert_eq!(sizes, want);
    assert!(
        sink.batches()
            .iter()
            .all(|b| b.iter().all(|r| r.flag_set == b[0].flag_set))
    );
}

#[tokio::test]
async fn a_read_only_refusal_stops_the_flush_and_keeps_the_counts_owed() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let flusher = flusher(&ledger, &sink, FlushSettings::default());
    count(&ledger, "one", "a", 5);
    count(&ledger, "two", "b", 6);
    sink.script([Err(UsageError::ReadOnly)]);
    flusher.flush(&waiter).await;
    assert!(
        sink.batches().is_empty(),
        "nothing taken, and no second chunk tried"
    );
    assert_eq!(flusher.stats().read_only(), 1);
    assert_eq!(waiter.waits(), 0, "no retry loop on a read-only refusal");
    // the endpoint accepts writes again: every count that was owed arrives, with the new ones
    count(&ledger, "one", "a", 9);
    flusher.flush(&waiter).await;
    assert_eq!(total(&sink, "one", "a"), 2);
    assert_eq!(total(&sink, "two", "b"), 1);
    assert_eq!(flusher.stats().dropped(), 0);
    // the second refusal is counted, the state is told once (the flag is read back through the counter)
    count(&ledger, "one", "a", 10);
    sink.script([Err(UsageError::ReadOnly), Err(UsageError::ReadOnly)]);
    flusher.flush(&waiter).await;
    flusher.flush(&waiter).await;
    assert_eq!(flusher.stats().read_only(), 3);
}

#[tokio::test]
async fn an_unavailable_store_is_retried_then_kept_or_dropped_as_configured() {
    struct Row {
        name: &'static str,
        on_exhausted: OnExhausted,
        kept: i64,
        dropped: i64,
    }
    let rows = [
        Row {
            name: "keep",
            on_exhausted: OnExhausted::Keep,
            kept: 1,
            dropped: 0,
        },
        Row {
            name: "drop",
            on_exhausted: OnExhausted::Drop,
            kept: 0,
            dropped: 1,
        },
    ];
    for row in rows {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(MemoryUsageSink::new());
        let waiter = Arc::new(ManualWaiter::new());
        let settings = FlushSettings {
            retry: RetrySettings {
                max_attempts: 3,
                initial_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(2),
                max_elapsed: Duration::from_secs(1),
                on_exhausted: row.on_exhausted,
            },
            ..FlushSettings::default()
        };
        let flusher = flusher(&ledger, &sink, settings);
        count(&ledger, "s", "a", 1);
        sink.script([Err(UsageError::Unavailable); 3]);
        // two backoffs between three attempts: the test lets them resolve
        waiter.tick();
        waiter.tick();
        flusher.flush(&*waiter).await;
        assert_eq!(waiter.waits(), 2, "{}", row.name);
        assert_eq!(flusher.stats().dropped(), row.dropped, "{}", row.name);
        flusher.flush(&*waiter).await;
        assert_eq!(total(&sink, "s", "a"), row.kept, "{}", row.name);
    }
}

#[tokio::test]
async fn a_batch_the_store_refuses_for_good_is_dropped_once() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let flusher = flusher(&ledger, &sink, FlushSettings::default());
    count(&ledger, "s", "a", 1);
    count(&ledger, "s", "a", 2);
    sink.script([Err(UsageError::Refused)]);
    flusher.flush(&waiter).await;
    flusher.flush(&waiter).await;
    assert_eq!(flusher.stats().dropped(), 2);
    assert_eq!(sink.batches().len(), 0);
}

/// Go `judgeCommitted`: an applied transaction with refused commands is never sent again; only the refused uses are
/// counted as dropped.
#[tokio::test]
async fn an_applied_batch_with_refused_counts_is_not_sent_again_and_drops_only_those() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let flusher = flusher(&ledger, &sink, quick_retry());
    for at in 1..=5 {
        count(&ledger, "s", "a", at);
    }
    sink.script([Err(UsageError::PartlyRefused(2))]);
    flusher.flush(&waiter).await;
    let stats = flusher.stats();
    assert_eq!(
        (stats.written(), stats.dropped(), stats.chunks()),
        (3, 2, 1)
    );
    assert_eq!(flusher.owed_count(), 0);
    assert_eq!(waiter.waits(), 0, "no retry");
    flusher.flush(&waiter).await;
    assert_eq!(sink.batches().len(), 0, "nothing is sent again");
}

fn quick_retry() -> FlushSettings {
    FlushSettings {
        retry: RetrySettings {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            max_elapsed: Duration::from_secs(1),
            on_exhausted: OnExhausted::Keep,
        },
        ..FlushSettings::default()
    }
}

/// Go `resolve` / `settleEarlier`: a lost answer is never resent before the store is asked.
#[tokio::test]
async fn a_lost_answer_is_settled_by_the_marker_before_any_resend() {
    struct Row {
        name: &'static str,
        applied: bool,
        settlement: Settlement,
        batches: usize,
        written: i64,
        dropped: i64,
        owed: i64,
    }
    let rows = [
        Row {
            name: "applied and lost: not resent",
            applied: true,
            settlement: Settlement::Applied,
            batches: 1,
            written: 3,
            dropped: 0,
            owed: 0,
        },
        Row {
            name: "not applied and lost: resent once",
            applied: false,
            settlement: Settlement::NotApplied,
            batches: 1,
            written: 3,
            dropped: 0,
            owed: 0,
        },
        Row {
            name: "marker gone and old: not resent, counted as dropped",
            applied: true,
            settlement: Settlement::Expired,
            batches: 1,
            written: 0,
            dropped: 3,
            owed: 0,
        },
    ];
    for row in rows {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(MemoryUsageSink::new());
        let waiter = Arc::new(ManualWaiter::new());
        let flusher = flusher(&ledger, &sink, quick_retry());
        count(&ledger, "s", "a", 100);
        count(&ledger, "s", "a", 101);
        count(&ledger, "s", "a", 102);
        if row.applied {
            sink.apply_when_lost();
        }
        sink.script([Err(UsageError::Lost(AttemptId(1)))]);
        sink.settlements([row.settlement]);
        waiter.tick();
        flusher.flush(&*waiter).await;
        assert_eq!(sink.settled(), 1, "{}", row.name);
        assert_eq!(sink.batches().len(), row.batches, "{}", row.name);
        assert_eq!(flusher.stats().written(), row.written, "{}", row.name);
        assert_eq!(flusher.stats().dropped(), row.dropped, "{}", row.name);
        assert_eq!(flusher.owed_count(), row.owed, "{}", row.name);
        if row.settlement == Settlement::Applied {
            assert_eq!(total(&sink, "s", "a"), 3, "{}: counted once", row.name);
        }
    }
}

/// The store cannot be asked: the chunk is parked, never resent, and settled first in the next flush.
#[tokio::test]
async fn a_chunk_that_cannot_be_settled_waits_for_the_next_flush() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = Arc::new(ManualWaiter::new());
    let flusher = flusher(&ledger, &sink, quick_retry());
    count(&ledger, "s", "a", 100);
    sink.apply_when_lost();
    sink.script([Err(UsageError::Lost(AttemptId(1)))]);
    sink.settlements([Settlement::Unknown; 2]);
    waiter.tick();
    waiter.tick();
    flusher.flush(&*waiter).await;
    assert_eq!(sink.batches().len(), 1, "sent once");
    assert_eq!(flusher.owed_count(), 1, "the count waits");
    // still cannot be asked: nothing is sent, the ledger keeps what is new
    count(&ledger, "s", "b", 200);
    sink.settlements([Settlement::Unknown]);
    flusher.flush(&*waiter).await;
    assert_eq!(sink.batches().len(), 1);
    // the store answers: the marker is there, the count is settled, the new count goes
    sink.settlements([Settlement::Applied]);
    flusher.flush(&*waiter).await;
    assert_eq!(total(&sink, "s", "a"), 1, "counted once");
    assert_eq!(total(&sink, "s", "b"), 1);
    assert_eq!(flusher.owed_count(), 0);
}

/// Go `settleEarlier` on a later flush: a chunk that was not applied goes again, once; one whose marker may have expired
/// is never sent again and is counted as dropped.
#[tokio::test]
async fn a_parked_chunk_is_resent_or_given_up_as_the_store_answers_at_the_next_flush() {
    #[derive(Debug, PartialEq)]
    struct Want {
        written: i64,
        dropped: i64,
        owed: i64,
        sends: usize,
    }
    struct Row {
        name: &'static str,
        settlement: Settlement,
        want: Want,
    }
    let rows = [
        Row {
            name: "not applied",
            settlement: Settlement::NotApplied,
            want: Want {
                written: 1,
                dropped: 0,
                owed: 0,
                sends: 1,
            },
        },
        Row {
            name: "expired",
            settlement: Settlement::Expired,
            want: Want {
                written: 0,
                dropped: 1,
                owed: 0,
                sends: 0,
            },
        },
    ];
    for row in rows {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(MemoryUsageSink::new());
        let waiter = Arc::new(ManualWaiter::new());
        let flusher = flusher(&ledger, &sink, quick_retry());
        count(&ledger, "s", "a", 100);
        // the answer is lost and nothing was applied
        sink.script([Err(UsageError::Lost(AttemptId(1)))]);
        sink.settlements([Settlement::Unknown; 2]);
        waiter.tick();
        waiter.tick();
        flusher.flush(&*waiter).await;
        assert_eq!(flusher.owed_count(), 1, "{}: parked", row.name);
        sink.settlements([row.settlement]);
        flusher.flush(&*waiter).await;
        // a further flush sends nothing again
        flusher.flush(&*waiter).await;
        let got = Want {
            written: total(&sink, "s", "a"),
            dropped: flusher.stats().dropped(),
            owed: flusher.owed_count(),
            sends: sink.batches().len(),
        };
        assert_eq!(got, row.want, "{}", row.name);
    }
}

/// Go keeps one record for each drain, each with its own time (`kvusage` events), so an outage written later lands in
/// the hours it happened in.
#[tokio::test]
async fn owed_counts_keep_one_record_for_each_drain() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let flusher = flusher(&ledger, &sink, FlushSettings::default());
    sink.script([Err(UsageError::ReadOnly); 3]);
    for hour in 0..3_i64 {
        let at = 1_000_000_i64.saturating_add(hour.saturating_mul(3600));
        count(&ledger, "s", "a", at);
        count(&ledger, "s", "a", at.saturating_add(5));
        flusher.flush(&waiter).await;
    }
    flusher.flush(&waiter).await;
    let mut got: Vec<(i64, i64)> = sink
        .batches()
        .concat()
        .iter()
        .map(|r| (r.last_used, r.count))
        .collect();
    got.sort_unstable();
    assert_eq!(got, vec![(1_000_005, 2), (1_003_605, 2), (1_007_205, 2)]);
}

/// Go drops the oldest events of its queue at `maxEventInMemory`; the counts of one flag are not all lost.
#[tokio::test]
async fn the_bound_drops_the_oldest_records_and_not_the_same_flags() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let settings = FlushSettings {
        max_queued: Some(4),
        ..FlushSettings::default()
    };
    let flusher = flusher(&ledger, &sink, settings);
    sink.script([Err(UsageError::ReadOnly); 3]);
    for (at, flag) in [(100, "zz"), (200, "aa"), (300, "zz")] {
        count(&ledger, "s", flag, at);
        count(&ledger, "s", "mm", at);
        flusher.flush(&waiter).await;
    }
    // 6 records were owed, 4 may stay: the two oldest (time 100) go, one count each
    assert_eq!(flusher.stats().dropped(), 2);
    flusher.flush(&waiter).await;
    let mut got: Vec<(i64, String)> = sink
        .batches()
        .concat()
        .iter()
        .map(|r| (r.last_used, r.flag.clone()))
        .collect();
    got.sort_unstable();
    let want: Vec<(i64, String)> = [(200, "aa"), (200, "mm"), (300, "mm"), (300, "zz")]
        .iter()
        .map(|(t, f)| (*t, (*f).to_owned()))
        .collect();
    assert_eq!(got, want);
}

/// Go `settleEarlier` blocks the flag set of the open attempt and no other: the other sets are written, and the ledger
/// is drained on every flush.
#[tokio::test]
async fn a_parked_chunk_blocks_only_its_own_flag_set() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = Arc::new(ManualWaiter::new());
    let flusher = flusher(&ledger, &sink, quick_retry());
    count(&ledger, "a", "x", 100);
    count(&ledger, "b", "y", 100);
    sink.apply_when_lost();
    sink.script([Err(UsageError::Lost(AttemptId(1)))]);
    sink.settlements([Settlement::Unknown; 2]);
    waiter.tick();
    waiter.tick();
    flusher.flush(&*waiter).await;
    assert_eq!(total(&sink, "a", "x"), 1, "applied, answer lost");
    assert_eq!(
        total(&sink, "b", "y"),
        1,
        "set b is sent in the same flush in which set a is parked"
    );
    // set a still cannot be settled: set b is written, the new counts of both arrive in the flush, the ledger is empty
    count(&ledger, "a", "x", 200);
    count(&ledger, "b", "y", 200);
    sink.settlements([Settlement::Unknown]);
    flusher.flush(&*waiter).await;
    assert_eq!(
        total(&sink, "b", "y"),
        2,
        "set b flushed past the parked set a"
    );
    assert_eq!(
        total(&sink, "a", "x"),
        1,
        "set a sends nothing while parked"
    );
    assert!(ledger.drain().is_empty(), "the ledger was drained");
    assert_eq!(
        flusher.owed_count(),
        2,
        "set a: parked and new counts are still owed"
    );
    // the store answers: a's first count is settled as applied, its new count goes
    sink.settlements([Settlement::Applied]);
    flusher.flush(&*waiter).await;
    assert_eq!(total(&sink, "a", "x"), 2, "counted once each");
    assert_eq!(flusher.owed_count(), 0);
    assert_eq!(flusher.stats().dropped(), 0);
}

/// `onExhausted: drop` gives up a chunk whose answer was lost: the sink forgets its attempt (no leak).
#[tokio::test]
async fn a_lost_chunk_dropped_when_the_retries_are_over_leaves_no_open_attempt() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = Arc::new(ManualWaiter::new());
    let mut settings = quick_retry();
    settings.retry.on_exhausted = OnExhausted::Drop;
    let flusher = flusher(&ledger, &sink, settings);
    count(&ledger, "s", "a", 100);
    sink.script([Err(UsageError::Lost(AttemptId(7)))]);
    sink.settlements([Settlement::Unknown; 2]);
    waiter.tick();
    waiter.tick();
    flusher.flush(&*waiter).await;
    assert_eq!(flusher.stats().dropped(), 1);
    assert_eq!(sink.abandoned(), 1, "the attempt was abandoned once");
    assert_eq!(flusher.owed_count(), 0);
}

/// The default bound is the Go relay's: four times `maxEventInMemory`, at least 50,000 records.
#[tokio::test]
async fn owed_records_are_bounded_as_the_queue_of_the_go_relay() {
    struct Case {
        name: &'static str,
        max_in_memory: usize,
        records: usize,
        want_dropped: i64,
    }
    let cases = [
        Case {
            name: "under the floor",
            max_in_memory: 1,
            records: 2,
            want_dropped: 0,
        },
        Case {
            name: "one over the floor",
            max_in_memory: 1,
            records: 50_001,
            want_dropped: 1,
        },
        Case {
            name: "over four times the setting",
            max_in_memory: 12_501,
            records: 50_005,
            want_dropped: 1,
        },
    ];
    for case in cases {
        let Case {
            max_in_memory,
            records,
            ..
        } = case;
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(MemoryUsageSink::new());
        let settings = FlushSettings {
            max_in_memory,
            ..FlushSettings::default()
        };
        let flusher = flusher(&ledger, &sink, settings);
        sink.script([Err(UsageError::ReadOnly); 6]);
        // one record for each flag and each drain: a few flags, many drains, so the ledger stays small
        let flags: Vec<String> = (0..records.min(10_001)).map(|n| n.to_string()).collect();
        let mut left = records;
        while left > 0 {
            for flag in flags.iter().take(left) {
                count(&ledger, "s", flag, 100);
            }
            left = left.saturating_sub(flags.len());
            flusher.flush(&ManualWaiter::new()).await;
        }
        assert_eq!(
            flusher.stats().dropped(),
            case.want_dropped,
            "{}",
            case.name
        );
    }
}

/// The "oldest dropped" warning is told once for each episode over the bound; the counter keeps counting; it is told
/// again after the owed records were strictly under the bound.
#[tokio::test]
async fn the_bound_warning_is_told_once_for_each_episode() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let waiter = ManualWaiter::new();
    let settings = FlushSettings {
        max_queued: Some(1),
        ..FlushSettings::default()
    };
    let flusher = flusher(&ledger, &sink, settings);
    sink.script([Err(UsageError::ReadOnly); 2]);
    count(&ledger, "s", "a", 100);
    count(&ledger, "s", "b", 100);
    flusher.flush(&waiter).await;
    count(&ledger, "s", "c", 200);
    flusher.flush(&waiter).await;
    assert_eq!(flusher.stats().dropped(), 2, "the counter keeps counting");
    assert_eq!(log.lines_with("bound=1"), 1, "the bound that holds");
    assert_eq!(log.lines_with("more records are owed"), 1, "told once");
    // the store takes the one record that is owed: the bound holds again
    flusher.flush(&waiter).await;
    assert_eq!(log.lines_with("more records are owed"), 1);
    // an idle flush leaves the owed records strictly under the bound: the warning is armed again
    flusher.flush(&waiter).await;
    // a new episode is told again
    sink.script([Err(UsageError::ReadOnly)]);
    count(&ledger, "s", "a", 300);
    count(&ledger, "s", "b", 300);
    flusher.flush(&waiter).await;
    assert_eq!(flusher.stats().dropped(), 3);
    assert_eq!(log.lines_with("more records are owed"), 2, "told again");
    // an episode that ends at exactly the bound is not over: going over again is the same episode, told once
    // (one test, as the subscriber of a thread and the cached interest of the callsite must not be set twice)
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let settings = FlushSettings {
        max_queued: Some(1),
        ..FlushSettings::default()
    };
    let edge = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<MemoryUsageSink>::clone(&sink),
        settings,
    );
    sink.script([Err(UsageError::ReadOnly); 2]);
    count(&ledger, "s", "a", 100);
    count(&ledger, "s", "b", 100);
    edge.flush(&waiter).await;
    assert_eq!(
        log.lines_with("more records are owed"),
        3,
        "its own episode: told once"
    );
    // the ledger is empty and one record is owed: exactly the bound
    edge.flush(&waiter).await;
    // over the bound again
    count(&ledger, "s", "c", 100);
    count(&ledger, "s", "d", 100);
    edge.flush(&waiter).await;
    assert_eq!(edge.stats().dropped(), 3);
    assert_eq!(
        log.lines_with("more records are owed"),
        3,
        "still told once: the episode did not end"
    );
}

/// A sink whose write never ends, as a store that does not answer.
struct Silent;

impl UsageSink for Silent {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn a_final_flush_cut_by_the_drain_window_leaves_its_counts_owed() {
    struct Case {
        name: &'static str,
        input: Arc<dyn UsageSink>,
        want: i64,
    }
    let cases = [
        Case {
            name: "the store does not answer",
            input: Arc::new(Silent),
            want: 2,
        },
        Case {
            name: "the store confirms",
            input: Arc::new(MemoryUsageSink::new()),
            want: 0,
        },
    ];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let settings = FlushSettings {
            drain_timeout: Duration::from_millis(50),
            ..FlushSettings::default()
        };
        let flusher = Flusher::new("usage", Arc::clone(&ledger), case.input, settings);
        count(&ledger, "one", "a", 5);
        count(&ledger, "two", "b", 6);
        let (stop, stopped) = watch::channel(false);
        stop.send(true).unwrap();
        flusher.run(&ManualWaiter::new(), stopped).await;
        assert_eq!(flusher.owed_count(), case.want, "{}", case.name);
    }
}

/// A sink that loses the answer of the write, and then cannot say what happened or does not answer at all.
#[derive(Default)]
struct LostAnswer {
    hangs: AtomicBool,
    answers: AtomicBool,
}

impl UsageSink for LostAnswer {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async { Err(UsageError::Lost(AttemptId(1))) })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async {
            if self.hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if self.answers.load(Ordering::SeqCst) {
                Settlement::Applied
            } else {
                Settlement::Unknown
            }
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_parked_chunk_stays_owed_when_its_settlement_is_cut() {
    #[derive(Debug, PartialEq)]
    struct Owed {
        parked: i64,
        after_the_cut: i64,
        after_the_next_flush: i64,
    }
    struct Case {
        name: &'static str,
        want: Owed,
    }
    let cases = [Case {
        name: "the store hangs, then confirms the write",
        want: Owed {
            parked: 1,
            after_the_cut: 1,
            after_the_next_flush: 0,
        },
    }];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(LostAnswer::default());
        let waiter = Arc::new(ManualWaiter::new());
        let flusher = Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::<LostAnswer>::clone(&sink),
            quick_retry(),
        );
        count(&ledger, "s", "a", 100);
        waiter.tick();
        waiter.tick();
        flusher.flush(&*waiter).await;
        let parked = flusher.owed_count();

        sink.hangs.store(true, Ordering::SeqCst);
        let cut = tokio::time::timeout(Duration::from_millis(50), flusher.flush(&*waiter)).await;
        assert!(
            matches!(cut, Err(tokio::time::error::Elapsed { .. })),
            "{}: the settlement never ends: {cut:?}",
            case.name
        );
        let after_the_cut = flusher.owed_count();

        sink.hangs.store(false, Ordering::SeqCst);
        sink.answers.store(true, Ordering::SeqCst);
        flusher.flush(&*waiter).await;
        let got = Owed {
            parked,
            after_the_cut,
            after_the_next_flush: flusher.owed_count(),
        };
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[tokio::test(start_paused = true)]
async fn a_final_flush_whose_window_a_settlement_takes_still_owes_what_the_ledger_holds() {
    struct Case {
        name: &'static str,
        want: i64,
    }
    let cases = [Case {
        name: "one use parked, two more counted, the store hangs",
        want: 3,
    }];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(LostAnswer::default());
        let waiter = ManualWaiter::new();
        let flusher = Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::<LostAnswer>::clone(&sink),
            quick_retry(),
        );
        count(&ledger, "s", "a", 100);
        waiter.tick();
        waiter.tick();
        flusher.flush(&waiter).await;
        sink.hangs.store(true, Ordering::SeqCst);
        count(&ledger, "s", "a", 101);
        count(&ledger, "s", "a", 102);
        let (stop, stopped) = watch::channel(false);
        stop.send(true).unwrap();
        flusher.run(&waiter, stopped).await;
        assert_eq!(flusher.owed_count(), case.want, "{}", case.name);
    }
}

/// A sink that loses the answer for the flag set "lost", refuses "refused", holds "held" until `gate` has a permit and
/// writes the others.
struct Gated {
    holding: tokio::sync::Notify,
    gate: tokio::sync::Semaphore,
}

impl UsageSink for Gated {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            match records.first().map(|r| r.flag_set.as_str()) {
                Some("lost") => Err(UsageError::Lost(AttemptId(1))),
                Some("refused") => Err(UsageError::Refused),
                Some("held" | "zz-held") => {
                    self.holding.notify_one();
                    let _open = self.gate.acquire().await;
                    Ok(())
                }
                _ => Ok(()),
            }
        })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async { Settlement::Unknown })
    }
}

/// `queued` of `/info` is what the relay still owes (semaphore: handed less exported and dropped), each record once,
/// also while a flush runs.
#[tokio::test(start_paused = true)]
async fn queued_counts_each_record_that_is_still_owed_once() {
    struct Case {
        name: &'static str,
        // the flag sets and their numbers of flags, in the order in which they are sent
        sets: &'static [(&'static str, usize)],
        during: u64,
        after: u64,
    }
    let cases = [
        Case {
            name: "a written chunk is not queued",
            sets: &[("a", 3), ("held", 2)],
            during: 2,
            after: 0,
        },
        Case {
            name: "a parked chunk and the chunk handed back behind it are queued once",
            sets: &[("held", 2), ("lost", FLAGS_PER_CHUNK + 1)],
            during: 503,
            after: 501,
        },
        Case {
            name: "a dropped chunk is not queued",
            sets: &[("refused", 4), ("held", 2)],
            during: 2,
            after: 0,
        },
    ];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let sink = Arc::new(Gated {
            holding: tokio::sync::Notify::new(),
            gate: tokio::sync::Semaphore::new(0),
        });
        let waiter = Arc::new(ManualWaiter::new());
        // two retries of the lost answer
        waiter.tick();
        waiter.tick();
        let flusher = Arc::new(Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::<Gated>::clone(&sink),
            quick_retry(),
        ));
        // "held" is sent after the sets that must be settled before the state is read
        let held = if case.sets.iter().any(|(set, _)| *set > "held") {
            "zz-held"
        } else {
            "held"
        };
        for (set, flags) in case.sets {
            let set = if *set == "held" { held } else { set };
            for n in 0..*flags {
                count(&ledger, set, &format!("flag-{n:05}"), 10);
            }
        }
        let flush = {
            let (flusher, waiter) = (Arc::clone(&flusher), Arc::clone(&waiter));
            tokio::spawn(async move { flusher.flush(&*waiter).await })
        };
        sink.holding.notified().await;
        assert_eq!(flusher.state().queued, case.during, "during: {}", case.name);
        sink.gate.add_permits(1);
        flush.await.unwrap();
        assert_eq!(flusher.state().queued, case.after, "after: {}", case.name);
    }
}

/// A tracer that reads `queued` when the flush sets its record count: the records have left `owed` and no chunk is
/// cut yet.
#[derive(Default)]
struct Watch {
    flusher: OnceLock<Weak<Flusher>>,
    queued: Arc<Mutex<Vec<u64>>>,
    panics: bool,
}

struct WatchSpan {
    flusher: Option<Arc<Flusher>>,
    queued: Arc<Mutex<Vec<u64>>>,
    panics: bool,
}

impl Tracer for Watch {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        self.background(Component::Exporter, "server")
    }

    fn background(&self, _: Component, _: &str) -> Box<dyn Span> {
        Box::new(WatchSpan {
            flusher: self.flusher.get().and_then(Weak::upgrade),
            queued: Arc::clone(&self.queued),
            panics: self.panics,
        })
    }
}

impl Span for WatchSpan {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(Linked))
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        assert!(
            !(self.panics && key == "semaphore.exporter.events" && value != Attr::Int(0)),
            "the span double panics"
        );
        if let Some(flusher) = &self.flusher
            && key == "semaphore.exporter.events"
            && value != Attr::Int(0)
        {
            self.queued.lock().unwrap().push(flusher.state().queued);
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

#[tokio::test]
async fn queued_holds_every_record_of_a_flush_that_starts() {
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(flusher(
        &ledger,
        &Arc::new(MemoryUsageSink::new()),
        FlushSettings::default(),
    ));
    let watch = Arc::new(Watch::default());
    watch.flusher.set(Arc::downgrade(&flusher)).unwrap();
    flusher.set_tracer(Arc::<Watch>::clone(&watch));
    for flag in ["a", "b", "c"] {
        count(&ledger, "tenant", flag, 10);
    }
    flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(*watch.queued.lock().unwrap(), [3]);
    assert_eq!(flusher.state().queued, 0);
}

#[tokio::test]
async fn counts_taken_by_a_flush_that_panics_before_sending_are_counted_as_lost() {
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(flusher(
        &ledger,
        &Arc::new(MemoryUsageSink::new()),
        FlushSettings::default(),
    ));
    flusher.set_tracer(Arc::new(Watch {
        panics: true,
        ..Watch::default()
    }));
    count(&ledger, "tenant", "a", 10);
    count(&ledger, "tenant", "b", 10);
    let flushing = Arc::clone(&flusher);
    let ended = tokio::spawn(async move { flushing.flush(&ManualWaiter::new()).await }).await;
    assert!(matches!(ended, Err(error) if error.is_panic()));
    flusher.recover();
    assert_eq!(
        (
            flusher.stats().dropped(),
            flusher.state().usage_lost,
            flusher.owed_count(),
            flusher.state().queued
        ),
        (2, 2, 0, 0)
    );
}

/// Loses every answer; its settlement says nothing at first and panics once armed.
#[derive(Default)]
struct SettlePanics(AtomicBool);

impl UsageSink for SettlePanics {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async { Err(UsageError::Lost(AttemptId(1))) })
    }

    fn settle(&self, _: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async {
            assert!(
                !self.0.load(Ordering::SeqCst),
                "the settlement double panics"
            );
            Settlement::Unknown
        })
    }
}

#[tokio::test]
async fn a_flush_that_panics_every_time_keeps_no_more_than_the_bound() {
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(SettlePanics::default());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<SettlePanics>::clone(&sink),
        FlushSettings {
            max_queued: Some(2),
            // no backoff: nothing ticks the waiter of the first flush
            retry: RetrySettings {
                max_attempts: 1,
                ..quick_retry().retry
            },
            ..FlushSettings::default()
        },
    ));
    count(&ledger, "tenant", "parked", 1);
    flusher.flush(&ManualWaiter::new()).await;
    sink.0.store(true, Ordering::SeqCst);
    // a stop already asked: the run is one last flush
    let (_stop, stopped) = watch::channel(true);
    for (at, flag) in (2..).zip(["a", "b", "c", "d"]) {
        count(&ledger, "tenant", flag, at);
        let (running, stopped) = (Arc::clone(&flusher), stopped.clone());
        let ended =
            tokio::spawn(async move { running.run(&ManualWaiter::new(), stopped).await }).await;
        assert!(matches!(ended, Err(error) if error.is_panic()), "{flag}");
        flusher.recover();
    }
    assert_eq!(
        (flusher.state().queued, flusher.stats().dropped()),
        (3, 2),
        "one parked record, two owed, the two oldest dropped"
    );
}

/// Go `the exporter delivered its first batch`: once for the life of the exporter.
#[tokio::test]
async fn the_first_delivered_batch_is_logged_once() {
    let log = capture_logs();
    let ledger = Arc::new(UsageLedger::new());
    let sink = Arc::new(MemoryUsageSink::new());
    let flusher = flusher(&ledger, &sink, FlushSettings::default());
    let waiter = ManualWaiter::new();
    for now in [3, 4] {
        count(&ledger, "one", "a", now);
        flusher.flush(&waiter).await;
    }
    let lines = log.text();
    let told: Vec<&str> = lines
        .lines()
        .filter(|line| line.contains("the exporter delivered its first batch"))
        .collect();
    assert_eq!(told.len(), 1, "{lines}");
    assert!(told[0].ends_with("exporter=usage events=1"), "{lines}");
}

/// The span of every [`Watch`] pass, as a link.
const PASS: ([u8; 16], [u8; 8]) = ([7; 16], [9; 8]);

struct Linked;

impl Parent for Linked {
    fn child(&self, _: &str, _: SpanKind) -> Box<dyn Span> {
        Watch::default().background(Component::Exporter, "child")
    }

    fn link(&self) -> Option<SpanLink> {
        SpanLink::new(PASS.0, PASS.1, 1)
    }
}

/// A sink that logs a line after it has been suspended once.
#[derive(Default)]
struct Logging;

impl UsageSink for Logging {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            tracing::warn!("in the sink");
            Ok(())
        })
    }
}

#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Go logs the lines of a pass with the context of its root span: the lines of a flush are inside the IDs of the flush.
#[tokio::test]
async fn a_flush_runs_inside_its_own_span() {
    let written = Written::default();
    let writer = written.clone();
    let _default = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(Logging),
        FlushSettings::default(),
    );
    flusher.set_tracer(Arc::new(Watch::default()));
    count(&ledger, "tenant", "a", 10);
    flusher.flush(&ManualWaiter::new()).await;
    tracing::warn!("after the flush");
    let text = String::from_utf8(written.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let link = SpanLink::new(PASS.0, PASS.1, 1).unwrap();
    let ids = format!(
        "trace_id={:032x} span_id={:016x}",
        u128::from_be_bytes(link.trace_id()),
        u64::from_be_bytes(link.span_id())
    );
    // the line of the sink, that of the first delivered batch, and the one after
    let inside: Vec<bool> = lines.iter().map(|line| line.contains(&ids)).collect();
    assert_eq!(inside, [true, true, false], "{text}");
}
