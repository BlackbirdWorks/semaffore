//! A lookup call runs to its answer or its bound whether or not the request that started it still waits (semaphore
//! `resolver/inflight.go`, `newCall`: `context.WithoutCancel`). The clock of the call bound is paused: every wait for
//! the store is a wait for its event.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_core::{
    BoxFuture, CallBound, Command, ConnStates, LookupOutcome, LookupTimer, Prefetched, Reply,
    SegmentSetup, Segments, Store, StoreError, TimerWaiter, Trace, connection_counts,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::ManualTicker;
use tokio::sync::{Semaphore, SemaphorePermit};

/// No span: the calls of these rows are not traced.
static OFF: Trace = Trace::off();

const DOCUMENT: &str =
    "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, lru: {hold: false}}\n";

/// A set that holds `alice`; a call answers only when the test lets it. Calls are counted, and each one tells when
/// its future is gone: answered, or dropped.
struct Gated {
    gate: Semaphore,
    open: AtomicBool,
    panics: AtomicBool,
    calls: AtomicUsize,
    began: Semaphore,
    ended: Semaphore,
}

/// The store calls that were timed.
#[derive(Debug, Default)]
struct Timed(Mutex<Vec<(String, Duration, LookupOutcome)>>);

impl LookupTimer for Timed {
    fn ran(&self, connection: &Arc<str>, took: Duration, outcome: LookupOutcome) {
        let ran = (connection.to_string(), took, outcome);
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ran);
    }
}

struct Ended<'a>(&'a Semaphore);

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}

impl Gated {
    /// Wait until `calls` more calls are gone. A call nobody drives would never end, so the wait is bounded by the
    /// paused clock.
    async fn ended(&self, calls: u32) {
        let gone = tokio::time::timeout(Duration::from_secs(600), self.ended.acquire_many(calls));
        let gone = gone
            .await
            .map(|permits| permits.map(SemaphorePermit::forget));
        assert!(matches!(gone, Ok(Ok(()))), "the calls ended");
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.began.add_permits(1);
        let ended = Ended(&self.ended);
        Box::pin(async move {
            let _ended = ended;
            if !self.open.load(Ordering::SeqCst)
                && let Ok(permit) = self.gate.acquire().await
            {
                permit.forget();
            }
            assert!(
                !self.panics.load(Ordering::SeqCst),
                "the store client fails"
            );
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { ids, .. } => {
                            Reply::Flags(ids.iter().map(|id| id == "alice").collect())
                        }
                        Command::Exists { .. } => Reply::Exists(true),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

struct Rig {
    store: Arc<Gated>,
    clock: Arc<ManualTicker>,
    segments: Segments,
    timed: Arc<Timed>,
    states: ConnStates,
}

#[cfg(test)]
fn rig() -> Rig {
    let store = Arc::new(Gated {
        gate: Semaphore::new(0),
        open: AtomicBool::new(false),
        panics: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        began: Semaphore::new(0),
        ended: Semaphore::new(0),
    });
    let dynamic: Arc<dyn Store> = Arc::<Gated>::clone(&store);
    let clock = Arc::new(ManualTicker::default());
    let states = ConnStates::default();
    let timed = Arc::new(Timed::default());
    states.time_lookups(Arc::<Timed>::clone(&timed));
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: states.clone(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
    };
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .unwrap()
            .segments;
    let segments = setup.build(&definitions);
    Rig {
        store,
        clock,
        segments,
        timed,
        states,
    }
}

/// Poll `call` once: it runs up to its wait.
async fn start(call: Pin<&mut impl Future>) {
    tokio::select! {
        biased;
        _ = call => {}
        () = std::future::ready(()) => {}
    }
}

/// An evaluation of `id` whose request goes away while the lookup waits for the store.
async fn leave(segments: &Segments, id: &str) {
    let ids = [("s", id)];
    let asked = pin!(segments.prefetch_traced(&ids, &OFF));
    start(asked).await;
}

/// Poll `wait` once: whether it is over.
async fn over(wait: Pin<&mut impl Future>) -> bool {
    tokio::select! {
        biased;
        _ = wait => true,
        () = std::future::ready(()) => false,
    }
}

/// State, own store calls, coalesced lookups and timeout of an evaluation.
fn told(got: &Prefetched, id: &str) -> (SegmentState, u64, u64, bool) {
    let tally = got.tally();
    (
        got.state("s", Some(&serde_json::json!(id))),
        tally.store_calls,
        tally.coalesced,
        tally.timed_out,
    )
}

async fn ask(segments: &Segments, id: &str) -> (SegmentState, u64, u64, bool) {
    told(&segments.prefetch_traced(&[("s", id)], &OFF).await, id)
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_call_that_answers_late_fills_the_cache() {
    let rig = rig();
    leave(&rig.segments, "bob").await;
    rig.store.gate.add_permits(1);
    rig.store.ended(1).await;
    rig.store.open.store(true, Ordering::SeqCst);
    let got = ask(&rig.segments, "bob").await;
    assert_eq!((rig.store.calls(), got), (1, (NotMember, 0, 0, false)));
}

/// Five failures open the breaker, whether the clients waited for them or not.
#[tokio::test(start_paused = true)]
async fn five_calls_on_a_silent_store_open_the_breaker() {
    struct Case {
        name: &'static str,
        leaves: bool,
    }
    let cases = [
        Case {
            name: "clients that wait",
            leaves: false,
        },
        Case {
            name: "clients that leave",
            leaves: true,
        },
    ];
    for case in cases {
        let rig = rig();
        for id in ["a", "b", "c", "d", "e"] {
            if case.leaves {
                leave(&rig.segments, id).await;
            } else {
                assert_eq!(ask(&rig.segments, id).await, (Member, 1, 0, true));
            }
        }
        rig.store.ended(5).await;
        // the breaker is open: `onError`, at once and with no call
        let got = ask(&rig.segments, "f").await;
        assert_eq!(
            (rig.store.calls(), got),
            (5, (Member, 0, 0, false)),
            "{}",
            case.name
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_waiter_keeps_the_call_of_a_request_that_left() {
    struct Case {
        name: &'static str,
        answers: bool,
        want: (SegmentState, u64, u64, bool),
    }
    let cases = [
        Case {
            name: "the call answers",
            answers: true,
            want: (NotMember, 0, 1, false),
        },
        Case {
            name: "the call runs over its bound: the wait is that of one call",
            answers: false,
            want: (Member, 0, 1, true),
        },
    ];
    for case in cases {
        let rig = rig();
        let ids = [("s", "bob")];
        let mut patient = pin!(rig.segments.prefetch_traced(&ids, &OFF));
        {
            let mut first = pin!(rig.segments.prefetch_traced(&ids, &OFF));
            start(first.as_mut()).await;
            start(patient.as_mut()).await;
        }
        // others join and leave meanwhile: none starts a call of its own
        leave(&rig.segments, "bob").await;
        leave(&rig.segments, "bob").await;
        if case.answers {
            rig.store.gate.add_permits(1);
        }
        let got = told(&patient.await, "bob");
        assert_eq!((rig.store.calls(), got), (1, case.want), "{}", case.name);
    }
}

/// The probe of a half-open breaker settles it although its request left.
#[tokio::test(start_paused = true)]
async fn an_abandoned_probe_settles_the_breaker() {
    struct Case {
        name: &'static str,
        answers: bool,
        calls: usize,
        next: (SegmentState, u64, u64, bool),
    }
    let cases = [
        Case {
            name: "an answer closes it",
            answers: true,
            calls: 7,
            next: (NotMember, 1, 0, false),
        },
        Case {
            name: "a timeout opens it again",
            answers: false,
            calls: 6,
            next: (Member, 0, 0, false),
        },
    ];
    for case in cases {
        let rig = rig();
        for id in ["a", "b", "c", "d", "e"] {
            assert_eq!(ask(&rig.segments, id).await, (Member, 1, 0, true));
        }
        rig.store.ended(5).await;
        rig.clock.advance(Duration::from_secs(3600));
        leave(&rig.segments, "alice").await;
        if case.answers {
            rig.store.gate.add_permits(1);
        }
        rig.store.ended(1).await;
        rig.store.open.store(true, Ordering::SeqCst);
        let got = ask(&rig.segments, "f").await;
        assert_eq!(
            (rig.store.calls(), got),
            (case.calls, case.next),
            "{}",
            case.name
        );
    }
}

/// A call whose task panics answers everyone who waits for it as a failed call, and is not made again for them.
#[tokio::test(start_paused = true)]
async fn a_call_that_panics_fails_its_waiters() {
    let rig = rig();
    rig.store.panics.store(true, Ordering::SeqCst);
    let got = {
        let ids = [("s", "bob")];
        let mut first = pin!(rig.segments.prefetch_traced(&ids, &OFF));
        let mut second = pin!(rig.segments.prefetch_traced(&ids, &OFF));
        start(first.as_mut()).await;
        start(second.as_mut()).await;
        rig.store.gate.add_permits(1);
        [told(&first.await, "bob"), told(&second.await, "bob")]
    };
    assert_eq!(
        (rig.store.calls(), got),
        (1, [(Member, 1, 0, false), (Member, 0, 1, false)])
    );
    // `semaffore.segment.store_errors`: the one call, once
    let counts = connection_counts([&Arc::new(rig.segments)]);
    assert_eq!(counts.get("c").map(|counts| counts.store_errors), Some(1));
}

/// A call whose request left is timed and counted as any other, once.
#[tokio::test(start_paused = true)]
async fn an_abandoned_call_is_timed_and_counted() {
    struct Case {
        name: &'static str,
        answers: bool,
        outcome: LookupOutcome,
        unknown: u64,
        opened: u64,
    }
    let cases = [
        Case {
            name: "an answer",
            answers: true,
            outcome: LookupOutcome::Ok,
            unknown: 0,
            opened: 0,
        },
        Case {
            name: "a call over its bound",
            answers: false,
            outcome: LookupOutcome::Timeout,
            unknown: 5,
            opened: 1,
        },
    ];
    let took = Duration::from_millis(7);
    for case in cases {
        let rig = rig();
        for id in ["a", "b", "c", "d", "e"] {
            leave(&rig.segments, id).await;
            let began = rig.store.began.acquire().await.map(SemaphorePermit::forget);
            assert!(began.is_ok(), "{}: the call began", case.name);
            rig.clock.advance(took);
            if case.answers {
                rig.store.gate.add_permits(1);
            }
            rig.store.ended(1).await;
        }
        let timed = rig
            .timed
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let ran = ("c".to_owned(), took, case.outcome);
        assert_eq!(timed, vec![ran; 5], "{}", case.name);
        let counts = connection_counts([&Arc::new(rig.segments)]);
        let got = counts.get("c").map(|counts| {
            (
                counts.unknown().map(|(_, n)| n).sum::<u64>(),
                counts.unknown().find(|(why, _)| *why == "timeout"),
                counts.transitions().find(|(to, _)| *to == "open"),
            )
        });
        let want = (
            case.unknown,
            Some(("timeout", case.unknown)),
            Some(("open", case.opened)),
        );
        assert_eq!(got, Some(want), "{}", case.name);
    }
}

/// A stop waits for the calls of requests that left: an owner sees each one to its answer or its bound.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_the_calls_of_requests_that_left() {
    struct Case {
        name: &'static str,
        answers: bool,
    }
    let cases = [
        Case {
            name: "the call answers",
            answers: true,
        },
        Case {
            name: "the call runs over its bound",
            answers: false,
        },
    ];
    for case in cases {
        let rig = rig();
        leave(&rig.segments, "bob").await;
        let mut stop = pin!(rig.states.calls_ended());
        assert!(!over(stop.as_mut()).await, "{}: a call is out", case.name);
        if case.answers {
            rig.store.gate.add_permits(1);
        }
        stop.await;
        // gone before the stop went on, not merely abandoned
        let gone = rig.store.ended.available_permits();
        assert_eq!((rig.store.calls(), gone), (1, 1), "{}", case.name);
    }
}
