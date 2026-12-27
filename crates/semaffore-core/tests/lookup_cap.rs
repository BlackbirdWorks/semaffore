//! `segments.resolver.default.concurrency`: the cap on the lookup calls that run at once on one connection, an addition
//! over semaphore. A call over it is not queued. The store is gated: every wait is for its event.

#![cfg(test)]

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_core::{
    Attr, BoxFuture, BreakerTuning, CallBound, Command, ConnStates, ConnectionCounts, Parent,
    Prefetched, Reply, SegmentSetup, Segments, Span, SpanEnd, SpanKind, Store, StoreError, Ticker,
    TimerWaiter, Trace, connection_counts,
};
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_rules::{SegmentLookup, SegmentStatus};
use semaffore_testhelpers::ManualTicker;
use tokio::sync::Semaphore;

/// `s` and `t` share the connection `c`; `u` has `d`. A refused lookup is a member by `onError`.
const DOCUMENT: &str = "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, lru: {hold: false}}\n  - {name: t, connection: c, mode: lookup, onError: member, lru: {hold: false}}\n  - {name: u, connection: d, mode: lookup, onError: member, lru: {hold: false}}\n";

/// A set that holds `alice`; a call answers only when the test lets it.
struct Gated {
    gate: Semaphore,
    open: AtomicBool,
    panics: AtomicBool,
    fails: AtomicBool,
    calls: AtomicUsize,
    began: Semaphore,
}

impl Gated {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: Semaphore::new(0),
            open: AtomicBool::new(false),
            panics: AtomicBool::new(false),
            fails: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            began: Semaphore::new(0),
        })
    }

    async fn began(&self, calls: u32) {
        self.began.acquire_many(calls).await.unwrap().forget();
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
        Box::pin(async move {
            if !self.open.load(Ordering::SeqCst) {
                self.gate.acquire().await.unwrap().forget();
            }
            assert!(
                !self.panics.load(Ordering::SeqCst),
                "the store client fails"
            );
            if self.fails.load(Ordering::SeqCst) {
                return Err(StoreError::Timeout);
            }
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
    states: ConnStates,
    setup: SegmentSetup,
    segments: Arc<Segments>,
    clock: Arc<ManualTicker>,
}

impl Rig {
    fn build(setup: &SegmentSetup) -> Arc<Segments> {
        let body = semaffore_testhelpers::segments_file(DOCUMENT);
        let document = semaffore_testhelpers::segments_document(&body).unwrap();
        Arc::new(setup.build(&document.segments))
    }

    fn counts(&self, connection: &str) -> ConnectionCounts {
        connection_counts([&self.segments])[connection]
    }

    /// Refused lookups of the connection `c`.
    fn refused(&self) -> u64 {
        self.counts("c").refused
    }
}

fn rig_with(limit: usize, breaker: Option<BreakerTuning>) -> Rig {
    let store = Gated::new();
    let dynamic: Arc<dyn Store> = Arc::<Gated>::clone(&store);
    let states = ConnStates::default();
    let call = CallBound::new(None, Arc::new(TimerWaiter))
        .with_concurrency(NonZeroUsize::new(limit))
        .with_breaker(breaker);
    let clock = Arc::new(ManualTicker::default());
    let ticker: Arc<dyn Ticker> = Arc::<ManualTicker>::clone(&clock);
    let setup = SegmentSetup {
        stores: BTreeMap::from([
            ("c".to_owned(), Arc::clone(&dynamic)),
            ("d".to_owned(), dynamic),
        ]),
        prefixes: BTreeMap::new(),
        clock: ticker,
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: states.clone(),
        call,
    };
    let segments = Rig::build(&setup);
    Rig {
        store,
        states,
        setup,
        segments,
        clock,
    }
}

fn rig(limit: usize) -> Rig {
    rig_with(limit, Some(BreakerTuning::default()))
}

type Told = (SegmentState, SegmentStatus);

const REFUSED: Told = (Member, SegmentStatus::StoreError);
const MEMBER: Told = (Member, SegmentStatus::Healthy);
const OTHER: Told = (NotMember, SegmentStatus::Healthy);

fn told(got: &Prefetched, segment: &str, id: &str) -> Told {
    let answer = got.answer(segment, Some(&serde_json::json!(id)));
    (answer.state, answer.status)
}

async fn ask(segments: &Segments, segment: &str, id: &str) -> Told {
    let got = segments
        .prefetch_traced(&[(segment, id)], &Trace::off())
        .await;
    told(&got, segment, id)
}

/// Poll `wait` once: what it gave, when it is over.
async fn now<T>(wait: Pin<&mut impl Future<Output = T>>) -> Option<T> {
    tokio::select! {
        biased;
        out = wait => Some(out),
        () = std::future::ready(()) => None,
    }
}

/// An evaluation whose request goes away while its lookup waits for the store.
async fn leave(rig: &Rig, segment: &str, id: &str) {
    let asked = pin!(ask(&rig.segments, segment, id));
    assert_eq!(now(asked).await, None, "{segment} {id} waits");
}

#[tokio::test(start_paused = true)]
async fn the_excess_answers_at_once_while_the_admitted_calls_finish() {
    struct Case {
        name: &'static str,
        limit: usize,
        /// What the second of two calls at once gives before the store answers any.
        second: Option<Told>,
        calls: usize,
        refused: u64,
    }
    let cases = [
        Case {
            name: "no cap by default",
            limit: 0,
            second: None,
            calls: 2,
            refused: 0,
        },
        Case {
            name: "under the cap",
            limit: 2,
            second: None,
            calls: 2,
            refused: 0,
        },
        Case {
            name: "over the cap",
            limit: 1,
            second: Some(REFUSED),
            calls: 1,
            refused: 1,
        },
    ];
    for case in cases {
        let rig = rig(case.limit);
        let mut first = pin!(ask(&rig.segments, "s", "alice"));
        assert_eq!(now(first.as_mut()).await, None, "{}", case.name);
        let mut second = pin!(ask(&rig.segments, "s", "bob"));
        let early = now(second.as_mut()).await;
        assert_eq!(early, case.second, "{}", case.name);
        rig.store.began(u32::try_from(case.calls).unwrap()).await;
        rig.store.gate.add_permits(case.calls);
        assert_eq!(first.await, MEMBER, "{}", case.name);
        if early.is_none() {
            assert_eq!(second.await, OTHER, "{}", case.name);
        }
        assert_eq!(
            (rig.store.calls(), rig.refused()),
            (case.calls, case.refused),
            "{}",
            case.name
        );
        rig.store.open.store(true, Ordering::SeqCst);
        // a refusal is not cached, and the place is free again
        assert_eq!(
            ask(&rig.segments, "s", "carol").await,
            OTHER,
            "{}",
            case.name
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_lookup_that_shares_a_call_takes_no_place() {
    let rig = rig(1);
    let mut first = pin!(ask(&rig.segments, "s", "alice"));
    assert_eq!(now(first.as_mut()).await, None);
    let mut shares = pin!(ask(&rig.segments, "s", "alice"));
    assert_eq!(now(shares.as_mut()).await, None, "it waits for the call");
    rig.store.began(1).await;
    rig.store.gate.add_permits(1);
    assert_eq!((first.await, shares.await), (MEMBER, MEMBER));
    assert_eq!((rig.store.calls(), rig.refused()), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn the_cap_is_of_the_connection_and_shared_by_the_flag_sets() {
    let rig = rig(1);
    let other = Rig::build(&rig.setup);
    leave(&rig, "s", "alice").await;
    assert_eq!(ask(&rig.segments, "t", "alice").await, REFUSED, "a segment");
    assert_eq!(ask(&other, "t", "bob").await, REFUSED, "a flag set");
    leave(&rig, "u", "alice").await;
    rig.store.began(2).await;
    assert_eq!((rig.store.calls(), rig.refused()), (2, 2));
    assert_eq!(rig.counts("d").refused, 0);
}

#[tokio::test(start_paused = true)]
async fn the_place_is_free_when_its_call_is_over() {
    #[derive(Debug, Clone, Copy)]
    enum End {
        Answered,
        Panicked,
        TimedOut,
        Cancelled,
    }
    for end in [End::Answered, End::Panicked, End::TimedOut, End::Cancelled] {
        let rig = rig(1);
        // the request leaves; the call keeps its place
        leave(&rig, "s", "alice").await;
        rig.store.began(1).await;
        assert_eq!(ask(&rig.segments, "s", "bob").await, REFUSED, "{end:?}");
        match end {
            End::Answered => rig.store.gate.add_permits(1),
            End::Panicked => {
                rig.store.panics.store(true, Ordering::SeqCst);
                rig.store.gate.add_permits(1);
            }
            // the paused clock passes the bound of the call
            End::TimedOut => {}
            End::Cancelled => rig.states.end_calls().await,
        }
        if !matches!(end, End::Cancelled) {
            rig.states.calls_ended().await;
        }
        rig.store.panics.store(false, Ordering::SeqCst);
        rig.store.open.store(true, Ordering::SeqCst);
        // after `end_calls` a call is ended before it reaches the store, but it was let through
        let _ = ask(&rig.segments, "s", "carol").await;
        assert_eq!(rig.refused(), 1, "{end:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_no_failure_for_the_breaker() {
    let rig = rig_with(1, Some(BreakerTuning::new(Some(1), None)));
    leave(&rig, "s", "alice").await;
    rig.store.began(1).await;
    for id in ["b", "c", "d"] {
        assert_eq!(ask(&rig.segments, "s", id).await, REFUSED, "{id}");
    }
    let counts = rig.counts("c");
    assert_eq!(
        (counts.open, counts.store_errors, counts.refused),
        (0, 0, 3)
    );
    assert_eq!(counts.transitions().map(|(_, n)| n).sum::<u64>(), 0);
    rig.store.gate.add_permits(1);
    rig.states.calls_ended().await;
    rig.store.open.store(true, Ordering::SeqCst);
    assert_eq!(ask(&rig.segments, "s", "e").await, OTHER);
}

#[tokio::test(start_paused = true)]
async fn a_full_cap_takes_no_probe_from_a_breaker() {
    struct Case {
        name: &'static str,
        advance: Duration,
        /// Refused by the cap, then the changes of the breakers to closed, open and half open.
        want: (u64, [u64; 3]),
    }

    let cooldown = Duration::from_secs(5);
    let rig = rig_with(1, Some(BreakerTuning::new(Some(1), Some(cooldown))));
    rig.store.open.store(true, Ordering::SeqCst);
    rig.store.fails.store(true, Ordering::SeqCst);
    assert_eq!(ask(&rig.segments, "s", "a").await, REFUSED, "it opens");
    rig.states.calls_ended().await;
    rig.store.fails.store(false, Ordering::SeqCst);
    rig.store.open.store(false, Ordering::SeqCst);
    leave(&rig, "t", "alice").await;
    rig.store.began(2).await;

    let cases = [
        Case {
            name: "open: the breaker refuses, not the cap",
            advance: Duration::ZERO,
            want: (0, [0, 1, 0]),
        },
        Case {
            name: "a due probe: the cap refuses, and the breaker stays open",
            advance: cooldown,
            want: (1, [0, 1, 0]),
        },
    ];
    let changes = || {
        let mut counts = [0; 3];
        for (slot, (_, n)) in counts.iter_mut().zip(rig.counts("c").transitions()) {
            *slot = n;
        }
        (rig.refused(), counts)
    };
    for case in cases {
        rig.clock.advance(case.advance);
        assert_eq!(ask(&rig.segments, "s", "b").await, REFUSED, "{}", case.name);
        assert_eq!(
            (rig.store.calls(), changes()),
            (2, case.want),
            "{}",
            case.name
        );
    }

    rig.store.gate.add_permits(1);
    rig.states.calls_ended().await;
    rig.store.open.store(true, Ordering::SeqCst);
    assert_eq!(ask(&rig.segments, "s", "c").await, OTHER, "the probe");
    assert_eq!(changes(), (1, [1, 1, 1]));
}

/// What the `segmentLookups` span was told.
#[derive(Debug, Default)]
struct Seen {
    failed: Vec<String>,
    attrs: Vec<(&'static str, Attr)>,
}

#[derive(Clone)]
struct Recorded {
    seen: Arc<Mutex<Seen>>,
    lookups: bool,
}

impl Parent for Recorded {
    fn child(&self, name: &str, _: SpanKind) -> Box<dyn Span> {
        Box::new(Self {
            seen: Arc::clone(&self.seen),
            lookups: name == "segmentLookups",
        })
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(self.clone()))
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        if self.lookups && key.starts_with("semaphore.segment.concurrency.") {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            seen.attrs.push((key, value));
        }
    }

    fn fail(&mut self, description: &str) {
        if self.lookups {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            seen.failed.push(description.to_owned());
        }
    }

    fn ok(&mut self) {}
}

#[tokio::test(start_paused = true)]
async fn the_span_of_a_refused_lookup_names_the_limit_and_the_connection() {
    let rig = rig(1);
    leave(&rig, "s", "alice").await;
    let seen = Arc::new(Mutex::new(Seen::default()));
    let trace = Trace::on(Arc::new(Recorded {
        seen: Arc::clone(&seen),
        lookups: false,
    }));
    rig.segments.prefetch_traced(&[("s", "bob")], &trace).await;
    let seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(seen.failed, ["segment lookup concurrency limit"]);
    assert_eq!(
        seen.attrs,
        [
            ("semaphore.segment.concurrency.limit", Attr::Int(1)),
            (
                "semaphore.segment.concurrency.connection",
                Attr::Str("c".to_owned())
            ),
        ]
    );
}
