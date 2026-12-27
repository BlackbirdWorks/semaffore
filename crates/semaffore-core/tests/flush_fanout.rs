//! Several exporters of one ledger: each has a queue of its own, so what one store does is nothing to the others.

#![cfg(test)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use semaffore_core::{
    BoxFuture, FlushSettings, Flusher, OnExhausted, RetrySettings, UsageError, UsageLedger,
    UsageRecord, UsageSink,
};
use semaffore_testhelpers::NoWait;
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
        let mut got = self.applied.lock().unwrap().clone();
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
            self.applied.lock().unwrap().extend(taken);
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
#[tokio::test]
async fn the_bound_and_the_counters_are_per_exporter() {
    struct Case {
        name: &'static str,
        max_queued: Option<usize>,
        /// Uses written, dropped and failed flushes of the healthy exporter, then of the one that was down.
        want: [(i64, i64, u64); 2],
    }
    let cases = [
        Case {
            name: "kept until the store is back",
            max_queued: None,
            want: [(3, 0, 0), (3, 0, 3)],
        },
        Case {
            name: "the oldest dropped over its own bound",
            max_queued: Some(1),
            want: [(3, 0, 0), (1, 2, 3)],
        },
    ];
    for case in cases {
        let ledger = Arc::new(UsageLedger::new());
        let counters = ledger.retain("set", std::iter::once("x"));
        let [(a, _), (b, bt)] = pair(&ledger, case.max_queued);
        bt.down.store(true, Ordering::SeqCst);
        for at in 1..=3 {
            counters.count("x", at);
            a.flush(&NoWait).await;
            b.flush(&NoWait).await;
        }
        bt.down.store(false, Ordering::SeqCst);
        b.flush(&NoWait).await;
        let got = [&a, &b].map(|one| {
            let stats = one.stats();
            (stats.written(), stats.dropped(), stats.failed_flushes())
        });
        assert_eq!(got, case.want, "{}", case.name);
    }
}
