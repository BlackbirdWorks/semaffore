//! The flusher on a recording sink and injected ticks: no timer, no sleep.

use std::sync::Arc;
use std::time::Duration;

use semaffore_core::flush::{FLAGS_PER_CHUNK, FlushSettings, Flusher, OnExhausted, RetrySettings};
use semaffore_core::usage::{UsageError, UsageLedger};
use semaffore_testhelpers::{ManualWaiter, MemoryUsageSink};
use tokio::sync::watch;

fn flusher(
    ledger: &Arc<UsageLedger>,
    sink: &Arc<MemoryUsageSink>,
    settings: FlushSettings,
) -> Flusher {
    Flusher::new("usage", Arc::clone(ledger), sink.clone(), settings)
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
    ledger.count("tenant", "a", 100);
    ledger.count("tenant", "a", 101);
    waiter.tick();
    // the second flush of the loop is the drain: wait for the first through the stats, bounded by the test timeout
    while flusher.stats().chunks() == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(total(&sink, "tenant", "a"), 2, "flush on tick");
    ledger.count("tenant", "b", 102);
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
            ledger.count(set, &format!("flag-{n:05}"), 10);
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
    ledger.count("one", "a", 5);
    ledger.count("two", "b", 6);
    sink.script([Err(UsageError::ReadOnly)]);
    flusher.flush(&waiter).await;
    assert!(
        sink.batches().is_empty(),
        "nothing taken, and no second chunk tried"
    );
    assert_eq!(flusher.stats().read_only(), 1);
    assert_eq!(waiter.waits(), 0, "no retry loop on a read-only refusal");
    // the endpoint accepts writes again: every count that was owed arrives, with the new ones
    ledger.count("one", "a", 9);
    flusher.flush(&waiter).await;
    assert_eq!(total(&sink, "one", "a"), 2);
    assert_eq!(total(&sink, "two", "b"), 1);
    assert_eq!(flusher.stats().dropped(), 0);
    // the second refusal is counted, the state is told once (the flag is read back through the counter)
    ledger.count("one", "a", 10);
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
        ledger.count("s", "a", 1);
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
    ledger.count("s", "a", 1);
    ledger.count("s", "a", 2);
    sink.script([Err(UsageError::Refused)]);
    flusher.flush(&waiter).await;
    flusher.flush(&waiter).await;
    assert_eq!(flusher.stats().dropped(), 2);
    assert_eq!(sink.batches().len(), 0);
}
