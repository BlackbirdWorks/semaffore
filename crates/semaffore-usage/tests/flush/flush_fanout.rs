//! Several exporters of one ledger: each has a queue of its own, so what one store does is nothing to the others.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore_core::{BoxFuture, UsageError, UsageRecord, UsageSink};
use semaffore_testhelpers::{ManualWaiter, NoWait, wait_until};
use semaffore_usage::{FlushSettings, Flusher, OnExhausted, RetrySettings, UsageLedger};
use tokio::sync::{Notify, Semaphore};

/// A store that takes a batch, fails, or holds the call until it is let go; `entered` tells that a call is held.
struct Store {
    down: AtomicBool,
    held: AtomicBool,
    entered: Notify,
    release: Semaphore,
    applied: Mutex<Vec<(String, i64)>>,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            down: AtomicBool::new(false),
            held: AtomicBool::new(false),
            entered: Notify::new(),
            release: Semaphore::new(0),
            applied: Mutex::default(),
        }
    }
}

impl Store {
    fn applied(&self) -> Vec<(String, i64)> {
        let mut got = self.applied.lock().clone();
        got.sort_unstable();
        got
    }
}

impl UsageSink for Store {
    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            if self.held.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.acquire().await.unwrap().forget();
            }
            if self.down.load(Ordering::SeqCst) {
                return Err(UsageError::Unavailable);
            }
            let taken = records.iter().map(|r| (r.flag.clone(), r.count));
            self.applied.lock().extend(taken);
            Ok(())
        })
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }
}

fn settings(max_queued: Option<usize>) -> FlushSettings {
    FlushSettings {
        max_queued,
        retry: RetrySettings {
            max_attempts: 1,
            on_exhausted: OnExhausted::Keep,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    }
}

fn pair(ledger: &Arc<UsageLedger>, max_queued: Option<usize>) -> [(Arc<Flusher>, Arc<Store>); 2] {
    let stores = [Arc::new(Store::default()), Arc::new(Store::default())];
    let first = Flusher::new(
        "a",
        Arc::clone(ledger),
        Arc::<Store>::clone(&stores[0]),
        settings(None),
    );
    let second = first.another("b", Arc::<Store>::clone(&stores[1]), settings(max_queued));
    let [a, b] = stores;
    [(Arc::new(first), a), (Arc::new(second), b)]
}

fn uses(flags: &[(&str, i64)]) -> Vec<(String, i64)> {
    flags.iter().map(|&(f, n)| (f.to_owned(), n)).collect()
}

/// Every exporter gets every record, whichever of them drains the ledger.
#[rstest]
#[tokio::test]
async fn every_exporter_receives_every_record() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", ["x", "y"].into_iter());
    let [(a, at), (b, bt)] = pair(&ledger, None);
    counters.count("x", 1);
    a.flush(&NoWait).await;
    counters.count("y", 2);
    b.flush(&NoWait).await;
    a.flush(&NoWait).await;
    let want = uses(&[("x", 1), ("y", 1)]);
    assert_eq!((at.applied(), bt.applied()), (want.clone(), want));
    assert_eq!((a.owed_count(), b.owed_count()), (0, 0));
}

/// A store that hangs in the middle of a flush holds back its own queue only.
#[rstest]
#[tokio::test]
async fn a_hung_store_does_not_stop_the_other() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let [(a, at), (b, bt)] = pair(&ledger, None);
    at.held.store(true, Ordering::SeqCst);
    counters.count("x", 1);
    let hung = tokio::spawn({
        let a = Arc::clone(&a);
        async move { a.flush(&NoWait).await }
    });
    at.entered.notified().await;
    b.flush(&NoWait).await;
    counters.count("x", 2);
    b.flush(&NoWait).await;
    assert_eq!(bt.applied(), uses(&[("x", 1), ("x", 1)]));
    assert_eq!(
        (at.applied(), a.owed_count(), b.owed_count()),
        (Vec::new(), 2, 0)
    );
    at.held.store(false, Ordering::SeqCst);
    at.release.add_permits(1);
    hung.await.unwrap();
    a.flush(&NoWait).await;
    assert_eq!(at.applied(), uses(&[("x", 1), ("x", 1)]));
}

/// A store that is down keeps its counts, drops only over its own bound, and counts that for itself only.
#[rstest]
#[case::kept_until_the_store_is_back(None, [(3, 0, 0), (3, 0, 3)])]
#[case::the_oldest_dropped_over_its_own_bound(Some(1), [(3, 0, 0), (1, 2, 3)])]
#[tokio::test]
async fn the_bound_and_the_counters_are_per_exporter(
    #[case] max_queued: Option<usize>,
    // Uses written, dropped and failed flushes of the healthy exporter, then of the one that was down.
    #[case] want: [(i64, i64, u64); 2],
) {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let [(a, _), (b, bt)] = pair(&ledger, max_queued);
    bt.down.store(true, Ordering::SeqCst);
    // an hour apart: three records, as the counts of one hour are one
    for hour in 1..=3_i64 {
        counters.count("x", hour.saturating_mul(3600));
        a.flush(&NoWait).await;
        b.flush(&NoWait).await;
    }
    bt.down.store(false, Ordering::SeqCst);
    b.flush(&NoWait).await;
    let got = [&a, &b].map(|one| {
        let stats = one.stats();
        (
            stats.written(),
            one.state().usage_dropped,
            stats.failed_flushes(),
        )
    });
    assert_eq!(got, want);
}

/// A healthy exporter that flushes rarely holds one record per flag and hour however often another one drains the
/// ledger: a small bound drops nothing and both stores end up with the same totals.
#[rstest]
#[tokio::test]
async fn an_exporter_that_flushes_rarely_drops_nothing() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", ["x", "y"].into_iter());
    let [(fast, at), (slow, bt)] = pair(&ledger, Some(3));
    for second in 0..50 {
        counters.count("x", second);
        counters.count("y", second);
        fast.flush(&NoWait).await;
    }
    let queued = slow.state().queued;
    slow.flush(&NoWait).await;
    let total = |store: &Store| store.applied().iter().map(|(_, n)| n).sum::<i64>();
    assert_eq!(
        (queued, slow.state().usage_dropped, total(&at), total(&bt)),
        (2, 0, 100, 100)
    );
    assert_eq!(bt.applied(), uses(&[("x", 50), ("y", 50)]));
}

/// Uses of two hours stay two records, so each is written to the hour it was made in.
#[rstest]
#[tokio::test]
async fn hours_are_not_merged() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let [(fast, _), (slow, bt)] = pair(&ledger, None);
    for at in [10, 20, 3_700] {
        counters.count("x", at);
        fast.flush(&NoWait).await;
    }
    slow.flush(&NoWait).await;
    assert_eq!(bt.applied(), uses(&[("x", 1), ("x", 2)]));
}

/// Counts that the drain of another exporter pushed over the bound fail the next flush of the one that lost them,
/// once.
#[rstest]
#[tokio::test]
async fn a_drop_by_the_drain_of_another_exporter_fails_the_next_flush() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", ["x", "y"].into_iter());
    let [(a, _), (b, _)] = pair(&ledger, Some(1));
    counters.count("x", 1);
    counters.count("y", 2);
    a.flush(&NoWait).await;
    b.flush(&NoWait).await;
    let after_loss = (b.stats().failed_flushes(), b.state().last_error);
    b.flush(&NoWait).await;
    assert_eq!(
        (
            after_loss,
            b.stats().failed_flushes(),
            b.state().usage_dropped
        ),
        ((1, "other"), 1, 1)
    );
}

/// A flusher that is dropped leaves no queue behind for the others to fill.
#[rstest]
#[tokio::test]
async fn a_dropped_flusher_leaves_no_queue() {
    let ledger = Arc::new(UsageLedger::new());
    let first = Flusher::new(
        "a",
        Arc::clone(&ledger),
        Arc::new(Store::default()),
        settings(None),
    );
    let second = first.another("b", Arc::new(Store::default()), settings(None));
    let stats = second.stats();
    drop(second);
    assert_eq!(Arc::strong_count(&stats), 1);
}

/// An exporter with a long interval beside a fast one sends early when `maxEventInMemory` records wait, so its bound
/// is not passed however many hours go by.
#[rstest]
#[tokio::test]
async fn an_exporter_with_a_long_interval_sends_early_at_max_event_in_memory() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", ["x", "y"].into_iter());
    let stores = [Arc::new(Store::default()), Arc::new(Store::default())];
    let [at, bt] = &stores;
    let fast = Flusher::new(
        "fast",
        Arc::clone(&ledger),
        Arc::<Store>::clone(at),
        settings(None),
    );
    let slow = Arc::new(fast.another(
        "slow",
        Arc::<Store>::clone(bt),
        FlushSettings {
            interval: Duration::from_hours(24),
            max_in_memory: 4,
            ..settings(Some(8))
        },
    ));
    // never ticked: every write of the slow one is an early one
    let waiter = Arc::new(ManualWaiter::new());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let running = tokio::spawn({
        let (slow, waiter) = (Arc::clone(&slow), Arc::clone(&waiter));
        async move { slow.run(&*waiter, stopped).await }
    });
    let total = |store: &Store| store.applied().iter().map(|(_, n)| n).sum::<i64>();
    for hour in 1_i64..=50 {
        counters.count("x", hour.saturating_mul(3600));
        counters.count("y", hour.saturating_mul(3600));
        fast.flush(&NoWait).await;
        // two hours are four records
        let sent = hour.checked_rem(2) != Some(0)
            || wait_until(Duration::from_millis(1), async || {
                total(bt) == hour.saturating_mul(2)
            })
            .await;
        if !sent {
            break;
        }
    }
    let early = (
        total(at),
        total(bt),
        slow.state().usage_dropped,
        waiter.waits(),
    );
    stop.cancel();
    running.await.unwrap();
    assert_eq!(early, (100, 100, 0, 1));
}

/// Let the task of a flusher run until it waits again, without moving the paused clock.
async fn let_run() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

/// A stop that is ready at the same time as an early flush wins: only the last flush, the one the drain window bounds,
/// is made. Many rounds, for a choice left to chance to show.
#[rstest]
#[tokio::test]
async fn a_stop_is_taken_before_an_early_flush() {
    let mut flushes = Vec::new();
    for _ in 0..64 {
        let ledger = Arc::new(UsageLedger::new());
        let counters = ledger.retain("set", std::iter::once("x"));
        let fast = Flusher::new(
            "fast",
            Arc::clone(&ledger),
            Arc::new(Store::default()),
            settings(None),
        );
        let slow = Arc::new(fast.another(
            "slow",
            Arc::new(Store::default()),
            FlushSettings {
                max_in_memory: 1,
                ..settings(None)
            },
        ));
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let running = tokio::spawn({
            let slow = Arc::clone(&slow);
            async move { slow.run(&ManualWaiter::new(), stopped).await }
        });
        let_run().await;
        counters.count("x", 1);
        // both are ready before the flusher runs again: nothing here yields to it
        fast.flush(&NoWait).await;
        stop.cancel();
        running.await.unwrap();
        flushes.push(slow.stats().flushes());
    }
    assert_eq!(flushes, [1; 64]);
}

/// A store that fails is not asked again by every drain: the early flush pauses one second, then two.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_failed_early_flush_pauses_the_next_one() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let down = Arc::new(Store::default());
    down.down.store(true, Ordering::SeqCst);
    let fast = Flusher::new(
        "fast",
        Arc::clone(&ledger),
        Arc::new(Store::default()),
        settings(None),
    );
    let slow = Arc::new(fast.another(
        "slow",
        down,
        FlushSettings {
            max_in_memory: 1,
            ..settings(None)
        },
    ));
    let stopped = CancellationToken::new();
    let running = tokio::spawn({
        let slow = Arc::clone(&slow);
        async move { slow.run(&ManualWaiter::new(), stopped).await }
    });
    let mut tries = Vec::new();
    // the time that passes before each drain of the other exporter
    for (at, millis) in [0, 0, 999, 1, 1_999, 1].into_iter().enumerate() {
        tokio::time::advance(Duration::from_millis(millis)).await;
        counters.count("x", i64::try_from(at).unwrap());
        fast.flush(&NoWait).await;
        let_run().await;
        tries.push(slow.stats().flushes());
    }
    running.abort();
    assert_eq!(tries, [1, 1, 1, 2, 2, 3]);
}

/// Only an early flush lifts the pause (Go `flushNow`; its periodic flush does not go through it): a tick that sends
/// everything leaves the pause and the count of failures as they are.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_tick_that_succeeds_does_not_lift_the_pause_of_the_early_flush() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let store = Arc::new(Store::default());
    store.down.store(true, Ordering::SeqCst);
    let fast = Flusher::new(
        "fast",
        Arc::clone(&ledger),
        Arc::new(Store::default()),
        settings(None),
    );
    let slow = Arc::new(fast.another(
        "slow",
        Arc::<Store>::clone(&store),
        FlushSettings {
            max_in_memory: 1,
            ..settings(None)
        },
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let stopped = CancellationToken::new();
    let running = tokio::spawn({
        let (slow, waiter) = (Arc::clone(&slow), Arc::clone(&waiter));
        async move { slow.run(&*waiter, stopped).await }
    });
    counters.count("x", 0);
    fast.flush(&NoWait).await;
    let_run().await;
    let mut tries = vec![slow.stats().flushes()];
    store.down.store(false, Ordering::SeqCst);
    waiter.tick();
    let_run().await;
    tries.push(slow.stats().flushes());
    store.down.store(true, Ordering::SeqCst);
    // one second still, then two: the failure before the tick counts
    for (at, millis) in [999, 1, 1_999, 1].into_iter().enumerate() {
        tokio::time::advance(Duration::from_millis(millis)).await;
        counters.count("x", i64::try_from(at).unwrap().saturating_add(1));
        fast.flush(&NoWait).await;
        let_run().await;
        tries.push(slow.stats().flushes());
    }
    running.abort();
    assert_eq!(tries, [1, 2, 2, 3, 3, 4]);
}

/// The pause counts from the failure, not from the start of the flush: a store that fails late is not asked again at
/// once.
#[rstest]
#[tokio::test(start_paused = true)]
async fn an_early_flush_that_fails_late_pauses_from_its_failure() {
    let ledger = Arc::new(UsageLedger::new());
    let counters = ledger.retain("set", std::iter::once("x"));
    let late = Arc::new(Store::default());
    late.down.store(true, Ordering::SeqCst);
    late.held.store(true, Ordering::SeqCst);
    let fast = Flusher::new(
        "fast",
        Arc::clone(&ledger),
        Arc::new(Store::default()),
        settings(None),
    );
    let slow = Arc::new(fast.another(
        "slow",
        Arc::<Store>::clone(&late),
        FlushSettings {
            max_in_memory: 1,
            ..settings(None)
        },
    ));
    let stopped = CancellationToken::new();
    let running = tokio::spawn({
        let slow = Arc::clone(&slow);
        async move { slow.run(&ManualWaiter::new(), stopped).await }
    });
    counters.count("x", 0);
    fast.flush(&NoWait).await;
    late.entered.notified().await;
    // a drain while the store is asked leaves the run a permit
    counters.count("x", 1);
    fast.flush(&NoWait).await;
    // the answer comes long after the pause would have ended, had it counted from the start
    tokio::time::advance(Duration::from_secs(5)).await;
    late.held.store(false, Ordering::SeqCst);
    late.release.add_permits(1);
    let_run().await;
    let mut tries = vec![slow.stats().flushes()];
    for (at, millis) in [999, 1].into_iter().enumerate() {
        tokio::time::advance(Duration::from_millis(millis)).await;
        counters.count("x", i64::try_from(at).unwrap().saturating_add(2));
        fast.flush(&NoWait).await;
        let_run().await;
        tries.push(slow.stats().flushes());
    }
    running.abort();
    assert_eq!(tries, [1, 1, 2]);
}
