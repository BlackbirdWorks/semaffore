//! The end of the run joins its background tasks on one bound and aborts what is still running (semaphore
//! `joinLoops`), so nothing of a task that was cut runs while the telemetry stops.
#![cfg(test)]

use rstest::{fixture, rstest};
use semaffore_testhelpers::count;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore::app::{
    Held, RunError, TELEMETRY_BOUND, cut_by_hard_stop, end_run, join_bounded, spawn_flusher,
    stop_tasks,
};
use semaffore_core::{
    Awaited, BoxFuture, CallBound, Check, Command, ConnStates, FlushSettings, Flusher, Reply,
    SegmentSetup, Store, StoreError, Target, TimerWaiter, Trace, UsageError, UsageLedger,
    UsageRecord, UsageSink, Waiter,
};
use semaffore_testhelpers::{ManualTicker, ManualWaiter};
use tokio::sync::{Notify, Semaphore, watch};

const BOUND: Duration = Duration::from_millis(200);

/// Sets the flag when it is dropped: the future that held it is gone.
struct Gone(Arc<AtomicBool>);

impl Drop for Gone {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A store call that never returns; it counts its calls and tells when one is inside.
struct StuckSink {
    calls: Arc<AtomicUsize>,
    inside: Arc<Notify>,
    gone: Arc<AtomicBool>,
}

impl UsageSink for StuckSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let guard = Gone(Arc::clone(&self.gone));
        self.inside.notify_one();
        Box::pin(async move {
            let _guard = guard;
            std::future::pending::<Result<(), UsageError>>().await
        })
    }
}

/// A sink that never answers, and what it tells.
#[derive(Default)]
struct Stuck {
    calls: Arc<AtomicUsize>,
    inside: Arc<Notify>,
    gone: Arc<AtomicBool>,
}

impl Stuck {
    fn sink(&self) -> Arc<StuckSink> {
        Arc::new(StuckSink {
            calls: Arc::clone(&self.calls),
            inside: Arc::clone(&self.inside),
            gone: Arc::clone(&self.gone),
        })
    }
}

#[fixture]
fn stuck() -> Stuck {
    Stuck::default()
}

/// A ledger with one evaluation counted.
#[fixture]
fn counted() -> Arc<UsageLedger> {
    let ledger = Arc::new(UsageLedger::new());
    count(&ledger, "s", "a", 100);
    ledger
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flusher_stuck_in_a_store_call_is_aborted_at_the_bound_and_does_not_run_on(
    stuck: Stuck,
    counted: Arc<UsageLedger>,
) {
    let flusher = Arc::new(Flusher::new(
        "usage",
        counted,
        stuck.sink(),
        FlushSettings::default(),
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let (stop, stopped) = watch::channel(false);
    let task = spawn_flusher(flusher, ticking, stopped);
    waiter.tick();
    stuck.inside.notified().await;
    assert!(
        !stuck.gone.load(Ordering::SeqCst),
        "the call is still held open"
    );
    let _ = stop.send(true);
    assert!(!join_bounded(task, BOUND).await, "the bound cut the task");
    // the flusher and the call it held are dropped by now, not left to run: nothing of it moves again
    assert!(
        stuck.gone.load(Ordering::SeqCst),
        "the store call was dropped with the task"
    );
    waiter.tick();
    tokio::task::yield_now().await;
    assert_eq!(
        stuck.calls.load(Ordering::SeqCst),
        1,
        "no call after the abort"
    );
}

#[rstest]
#[case::a_task_that_ends_by_itself(false, true)]
#[case::a_task_that_never_ends(true, false)]
#[tokio::test(start_paused = true)]
async fn a_task_is_joined_at_the_bound_or_ended_by_itself(#[case] stuck: bool, #[case] want: bool) {
    let gone = Arc::new(AtomicBool::new(false));
    let guard = Gone(Arc::clone(&gone));
    let task = tokio::spawn(async move {
        let _guard = guard;
        if stuck {
            std::future::pending::<()>().await;
        }
    });
    assert_eq!(join_bounded(task, BOUND).await, want);
    assert!(
        gone.load(Ordering::SeqCst),
        "the task is gone when the join returns"
    );
}

/// The second signal ends the window in which the background tasks are stopped (Go
/// `TestShutdownSecondSignalEndsTheExporterWindow`): the flusher sits in a store call that never returns, the bound is
/// a minute, and the second signal ends the stage at once.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_second_signal_ends_the_exporter_window(stuck: Stuck, counted: Arc<UsageLedger>) {
    let bound = Duration::from_secs(60);
    let flusher = Arc::new(Flusher::new(
        "usage",
        counted,
        stuck.sink(),
        FlushSettings {
            drain_timeout: bound,
            ..FlushSettings::default()
        },
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let (stop, stopped) = watch::channel(false);
    let (hard, mut hard_rx) = watch::channel(false);
    let task = spawn_flusher(Arc::clone(&flusher), ticking, stopped);
    waiter.tick();
    stuck.inside.notified().await;
    let _ = stop.send(true);
    let window = cut_by_hard_stop(
        stop_tasks(vec![(task, flusher)], Vec::new(), Held::default(), bound),
        &mut hard_rx,
    );
    tokio::pin!(window);
    // the window is open: nothing ends it but the second signal
    let timed_out = tokio::time::timeout(BOUND, &mut window).await;
    assert!(
        matches!(timed_out, Err(tokio::time::error::Elapsed { .. })),
        "the window ended by itself: {timed_out:?}"
    );
    let _ = hard.send(true);
    let ended = tokio::time::timeout(Duration::from_secs(20), window)
        .await
        .expect("the second signal did not end the window");
    assert_eq!(ended, None, "the stage was cut");
    // the aborted task is queued ahead of this one: it is dropped by the time this one runs again
    tokio::task::yield_now().await;
    assert!(
        stuck.gone.load(Ordering::SeqCst),
        "the store call was dropped at the cut"
    );
}

/// A store that takes `delay` for each write and counts the records it was given.
struct SlowSink {
    delay: Duration,
    written: Arc<AtomicUsize>,
}

impl UsageSink for SlowSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            // the delay is the thing under test: a sink that is slower or faster than the drain time
            tokio::time::sleep(self.delay).await;
            let count = records
                .iter()
                .map(|record| usize::try_from(record.count).unwrap_or(0))
                .sum::<usize>();
            self.written.fetch_add(count, Ordering::SeqCst);
            Ok(())
        })
    }
}

/// A flusher on `sink` that has been told to stop, with its task.
fn stopping_flusher(
    sink: Arc<dyn UsageSink>,
    drain_timeout: Duration,
) -> (tokio::task::JoinHandle<()>, Arc<Flusher>) {
    let ledger = Arc::new(UsageLedger::new());
    for _ in 0..5 {
        count(&ledger, "s", "a", 100);
    }
    let flusher = Arc::new(Flusher::new(
        "usage",
        ledger,
        sink,
        FlushSettings {
            drain_timeout,
            ..FlushSettings::default()
        },
    ));
    let (stop, stopped) = watch::channel(false);
    let task = spawn_flusher(Arc::clone(&flusher), Arc::new(ManualWaiter::new()), stopped);
    let _ = stop.send(true);
    (task, flusher)
}

/// The final usage flush has the window of the exporter, not what the timeout left (Go `drainEvents`): the store is
/// slow, the timeout is shorter than the window, and every count is written; a flusher that never ends is cut at its
/// own window and takes nothing from the time the other tasks have.
#[rstest]
#[case::a_slow_store_with_a_window_longer_than_the_timeout(
    Some(Duration::from_secs(5)),
    Duration::from_secs(10),
    false,
    (5, true, Duration::from_secs(5))
)]
#[case::a_stuck_store_is_cut_at_the_window_and_a_stuck_task_at_the_timeout_after_it(
    None,
    Duration::from_secs(4),
    true,
    (0, false, Duration::from_secs(6))
)]
#[tokio::test(start_paused = true)]
async fn the_exporter_window_is_its_own_and_the_rest_keeps_the_timeout(
    stuck: Stuck,
    #[case] delay: Option<Duration>,
    #[case] window: Duration,
    #[case] stuck_task: bool,
    #[case] want: (usize, bool, Duration),
) {
    let written = Arc::new(AtomicUsize::new(0));
    let sink: Arc<dyn UsageSink> = match delay {
        Some(delay) => Arc::new(SlowSink {
            delay,
            written: Arc::clone(&written),
        }),
        None => stuck.sink(),
    };
    let (task, flusher) = stopping_flusher(sink, window);
    let tasks = stuck_task
        .then(|| tokio::spawn(std::future::pending::<()>()))
        .into_iter()
        .collect();
    let started = tokio::time::Instant::now();
    let remaining = Duration::from_secs(2);
    let all = stop_tasks(vec![(task, flusher)], tasks, Held::default(), remaining).await;
    assert_eq!(
        (written.load(Ordering::SeqCst), all, started.elapsed()),
        want
    );
}

fn hard_stop_pair() -> (watch::Sender<bool>, watch::Receiver<bool>) {
    watch::channel(false)
}

/// The last stage has a bound of its own, whatever the shutdown timeout is (Go `stopTelemetryBound`).
#[tokio::test(start_paused = true)]
async fn telemetry_stops_on_a_bound_of_its_own() {
    let (_hard, hard_rx) = hard_stop_pair();
    let seen = Arc::new(std::sync::OnceLock::new());
    let taken = Arc::clone(&seen);
    let result = end_run(
        Ok(()),
        async { true },
        move |bound| async move {
            let _ = taken.set(bound);
        },
        hard_rx,
        tokio::spawn(async {}),
    )
    .await;
    assert!(result.is_ok());
    assert_eq!(seen.get(), Some(&TELEMETRY_BOUND));
    assert_eq!(TELEMETRY_BOUND, Duration::from_secs(3));
}

/// A second signal is a hard stop whatever it found left to cut, the last stage included (Go `errStoppedByRequest`).
#[rstest]
#[case::core_stop_held(true)]
#[case::telemetry_stop_held(false)]
#[tokio::test(start_paused = true)]
async fn a_second_signal_ends_either_last_stage_with_an_error(#[case] hold_tasks: bool) {
    let (hard, hard_rx) = hard_stop_pair();
    let run = end_run(
        Ok(()),
        async move {
            if hold_tasks {
                std::future::pending::<()>().await;
            }
            true
        },
        |_| async {
            std::future::pending::<()>().await;
        },
        hard_rx,
        tokio::spawn(async {}),
    );
    tokio::pin!(run);
    let timed_out = tokio::time::timeout(Duration::from_secs(20), &mut run).await;
    assert!(
        matches!(timed_out, Err(tokio::time::error::Elapsed { .. })),
        "the held stage ended by itself: {timed_out:?}"
    );
    let _ = hard.send(true);
    let result = run.await;
    assert!(matches!(result, Err(RunError::HardStop)), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_is_never_polled_aborts_its_tasks() {
    let (ends, ended) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let _ends = ends;
        std::future::pending::<()>().await;
    });
    drop(stop_tasks(Vec::new(), vec![task], Held::default(), BOUND));
    let gone = tokio::time::timeout(BOUND, ended).await;
    assert!(matches!(gone, Ok(Err(_))), "{gone:?}");
}

/// A store whose lookup answers only when the gate is opened; it writes down what happened to it, in order.
struct OrderStore {
    gate: Semaphore,
    began: Semaphore,
    seen: Mutex<Vec<&'static str>>,
}

impl OrderStore {
    fn note(&self, what: &'static str) {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(what);
    }
}

/// Notes how the call ended when its future is dropped.
struct Call<'a>(&'a OrderStore, bool);

impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.0.note(if self.1 {
            "call answered"
        } else {
            "call ended"
        });
    }
}

impl Store for OrderStore {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.began.add_permits(1);
        let call = Call(self, false);
        Box::pin(async move {
            let mut call = call;
            if let Ok(permit) = self.gate.acquire().await {
                permit.forget();
            }
            call.1 = true;
            Ok(vec![Ok(Reply::Flags(vec![true]))])
        })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

impl Awaited for OrderStore {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async { Check::Passed })
    }

    fn target(&self) -> Target {
        Target {
            kind: "valkey",
            endpoint: String::new(),
            dial_bound: Duration::ZERO,
        }
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.note("close");
        Box::pin(async {})
    }
}

/// A lookup call whose request left is ended and joined before the stores close; within the bound it finishes.
#[rstest]
#[case::a_call_that_runs_past_the_bound(false, (vec!["call ended", "close"], false, BOUND))]
#[case::a_call_that_answers_within_the_bound(
    true,
    (vec!["call answered", "close"], true, Duration::ZERO)
)]
#[tokio::test(start_paused = true)]
async fn no_lookup_call_uses_a_store_once_its_close_began(
    #[case] answers: bool,
    #[case] want: (Vec<&str>, bool, Duration),
) {
    let store = Arc::new(OrderStore {
        gate: Semaphore::new(0),
        began: Semaphore::new(0),
        seen: Mutex::new(Vec::new()),
    });
    let lookups = ConnStates::default();
    let dynamic: Arc<dyn Store> = Arc::<OrderStore>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: lookups.clone(),
        call: CallBound::new(Some(Duration::from_secs(3600)), Arc::new(TimerWaiter)),
    };
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
            "segments:\n  - {name: s, connection: c, mode: lookup, lru: {hold: false}}\n",
        ))
        .unwrap()
        .segments;
    let segments = setup.build(&definitions);
    let trace = Trace::off();
    {
        // the request goes away while its lookup waits for the store
        let ids = [("s", "alice")];
        let asked = std::pin::pin!(segments.prefetch_traced(&ids, &trace));
        tokio::select! {
            biased;
            _ = asked => {}
            () = std::future::ready(()) => {}
        }
    }
    store.began.acquire().await.unwrap().forget();
    if answers {
        store.gate.add_permits(1);
    }
    let held = Held {
        stores: vec![Arc::<OrderStore>::clone(&store)],
        lookups,
    };
    let started = tokio::time::Instant::now();
    let all = stop_tasks(Vec::new(), Vec::new(), held, BOUND).await;
    let seen = store
        .seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!((seen, all, started.elapsed()), want);
}

/// The virtual time at which the future that held it was dropped.
struct CutAt(Arc<Mutex<Option<tokio::time::Instant>>>);

impl Drop for CutAt {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(tokio::time::Instant::now());
    }
}

/// Two exporters with windows of their own: each task that does not end is cut at its own `drainTimeout`, the one that
/// is listed later and has the shorter window too.
#[tokio::test(start_paused = true)]
async fn each_exporter_is_cut_at_its_own_bound_whatever_its_place_in_the_list() {
    let windows = [Duration::from_secs(20), Duration::from_secs(2)];
    let ledger = Arc::new(UsageLedger::new());
    let first = Flusher::new(
        "a",
        Arc::clone(&ledger),
        Arc::new(StuckSink {
            calls: Arc::default(),
            inside: Arc::default(),
            gone: Arc::default(),
        }),
        FlushSettings {
            drain_timeout: windows[0],
            ..FlushSettings::default()
        },
    );
    let second = first.another(
        "b",
        Arc::new(StuckSink {
            calls: Arc::default(),
            inside: Arc::default(),
            gone: Arc::default(),
        }),
        FlushSettings {
            drain_timeout: windows[1],
            ..FlushSettings::default()
        },
    );
    let cut = [Arc::default(), Arc::default()];
    let flushing = [first, second]
        .into_iter()
        .zip(&cut)
        .map(|(flusher, at)| {
            let guard = CutAt(Arc::clone(at));
            let task = tokio::spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            });
            (task, Arc::new(flusher))
        })
        .collect();
    let began = tokio::time::Instant::now();
    stop_tasks(flushing, Vec::new(), Held::default(), BOUND).await;
    let after = cut.map(|at: Arc<Mutex<Option<tokio::time::Instant>>>| {
        at.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|at| at.duration_since(began).as_secs())
    });
    assert_eq!(after, [Some(20), Some(2)]);
}
