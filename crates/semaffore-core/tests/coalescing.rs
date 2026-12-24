//! Concurrent lookups of one id make one call to the store (semaphore `TestCoalescingAndWaitingCallers`,
//! `TestDifferentLookupsAreNotCoalesced`).

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use semaffore_core::poll::{Class, TimerWaiter};
use semaffore_core::segments::{
    CallBound, Command, ConnStates, Prefetched, Reply, SegmentSetup, Segments, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::ManualTicker;
use tokio::sync::Semaphore;

/// No span: the calls of these rows are not traced.
static OFF: Trace = Trace::off();

const DOCUMENT: &str =
    "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, lru: {hold: false}}\n";

/// A set that holds `alice`; a call answers only when the test lets it, and the calls are counted.
struct Gated {
    gate: Semaphore,
    down: AtomicBool,
    calls: AtomicUsize,
}

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let _open = self.gate.acquire().await;
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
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

fn store() -> Arc<Gated> {
    Arc::new(Gated {
        gate: Semaphore::new(0),
        down: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    })
}

fn gated() -> (Arc<Gated>, Segments) {
    let store = store();
    let dynamic: Arc<dyn Store> = Arc::<Gated>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
    };
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    let segments = setup.build(&definitions);
    (store, segments)
}

/// Poll `call` once: it runs up to its wait.
async fn start(call: std::pin::Pin<&mut impl Future>) {
    tokio::select! {
        biased;
        _ = call => {}
        () = std::future::ready(()) => {}
    }
}

fn told(got: &Prefetched, id: &str) -> (SegmentState, u64, u64, Option<Class>) {
    let tally = got.tally();
    (
        got.state("s", Some(&serde_json::json!(id))),
        tally.store_calls,
        tally.coalesced,
        tally.error_class,
    )
}

#[tokio::test]
async fn concurrent_lookups_of_one_id_share_the_call() {
    struct Case {
        name: &'static str,
        second: &'static str,
        down: bool,
        calls: usize,
        /// State, own store calls, coalesced and failure class of each evaluation.
        want: [(SegmentState, u64, u64, Option<Class>); 2],
    }
    let cases = [
        Case {
            name: "the same id waits for the first call",
            second: "alice",
            down: false,
            calls: 1,
            want: [(Member, 1, 0, None), (Member, 0, 1, None)],
        },
        Case {
            name: "another id is not coalesced",
            second: "bob",
            down: false,
            calls: 2,
            want: [(Member, 1, 0, None), (NotMember, 1, 0, None)],
        },
        Case {
            name: "a failure reaches every waiter",
            second: "alice",
            down: true,
            calls: 1,
            want: [
                (Member, 1, 0, Some(Class::Other)),
                (Member, 0, 1, Some(Class::Other)),
            ],
        },
    ];
    for case in cases {
        let (store, segments) = gated();
        store.down.store(case.down, Ordering::SeqCst);
        let first_ids = [("s", "alice")];
        let second_ids = [("s", case.second)];
        let mut first = pin!(segments.prefetch_traced(&first_ids, &OFF));
        let mut second = pin!(segments.prefetch_traced(&second_ids, &OFF));
        start(first.as_mut()).await;
        start(second.as_mut()).await;
        store.gate.add_permits(2);
        let got = [
            told(&first.await, "alice"),
            told(&second.await, case.second),
        ];
        assert_eq!(
            (store.calls.load(Ordering::SeqCst), got),
            (case.calls, case.want),
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_waiter_takes_over_a_call_whose_evaluation_went_away() {
    let (store, segments) = gated();
    let ids = [("s", "alice")];
    let mut second = pin!(segments.prefetch_traced(&ids, &OFF));
    {
        let mut first = pin!(segments.prefetch_traced(&ids, &OFF));
        start(first.as_mut()).await;
        start(second.as_mut()).await;
    }
    store.gate.add_permits(1);
    let got = told(&second.await, "alice");
    assert_eq!(
        (store.calls.load(Ordering::SeqCst), got),
        (2, (Member, 1, 0, None))
    );
}

/// What a store tells when one node of its cluster is silent: the commands of segment `t` end at the deadline, the
/// others are answered. The answer is told when the test lets it.
struct HalfAnswering(Semaphore);

impl Store for HalfAnswering {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            let _open = self.0.acquire().await;
            Ok(commands
                .iter()
                .map(|command| match command {
                    Command::Members { key, ids } if !key.contains("{t}") => {
                        Ok(Reply::Flags(vec![true; ids.len()]))
                    }
                    _ => Err(StoreError::Timeout),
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

/// The part of an answer that the store gave reaches the caller and the waiters, and the segment that was answered is
/// not counted as failed by its breaker.
#[tokio::test]
async fn a_partial_answer_reaches_every_waiter_and_fails_only_its_unanswered_segment() {
    let gate = Arc::new(HalfAnswering(Semaphore::new(0)));
    let dynamic: Arc<dyn Store> = Arc::<HalfAnswering>::clone(&gate);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
    };
    let yaml = "segments:\n  - {name: s, connection: c, mode: lookup, lru: {enabled: false, hold: false}}\n  - {name: t, connection: c, mode: lookup, onError: member, lru: {enabled: false, hold: false}}\n";
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    let segments = setup.build(&definitions);
    let ids = [("s", "u"), ("t", "u")];
    let states = |got: &Prefetched| {
        let id = serde_json::json!("u");
        (got.state("s", Some(&id)), got.state("t", Some(&id)))
    };

    let mut first = pin!(segments.prefetch_traced(&ids, &OFF));
    let mut second = pin!(segments.prefetch_traced(&ids, &OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    gate.0.add_permits(100);
    assert_eq!(states(&first.await), (Member, Member), "the caller");
    assert_eq!(states(&second.await), (Member, Member), "the waiter");

    // past the five failures that open a breaker by default
    for n in 0..8 {
        let got = segments.prefetch_traced(&ids, &OFF).await;
        assert_eq!(states(&got), (Member, Member), "evaluation {n}");
    }
    let got = segments.prefetch_traced(&[("s", "u")], &OFF).await;
    assert_eq!(
        (got.tally().failed, got.tally().store_calls),
        (false, 1),
        "the answered segment is still asked"
    );
}

/// One evaluation asks its connections at the same time (semaphore `Resolver.Begin` on each, then `Wait`): another
/// that joins the call to a healthy store does not wait for a store that hangs.
#[tokio::test]
async fn a_hung_store_does_not_delay_a_waiter_on_a_healthy_one() {
    let (hung, healthy) = (store(), store());
    let dynamic = |store: &Arc<Gated>| -> Arc<dyn Store> { Arc::<Gated>::clone(store) };
    let setup = SegmentSetup {
        stores: BTreeMap::from([
            ("hung".to_owned(), dynamic(&hung)),
            ("healthy".to_owned(), dynamic(&healthy)),
        ]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
    };
    let yaml = "segments:\n  - {name: a, connection: hung, mode: lookup, lru: {hold: false}}\n  - {name: b, connection: healthy, mode: lookup, lru: {hold: false}}\n";
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    let segments = setup.build(&definitions);
    let ids = [("a", "alice"), ("b", "alice")];
    let healthy_ids = [("b", "alice")];
    let mut first = pin!(segments.prefetch_traced(&ids, &OFF));
    let mut second = pin!(segments.prefetch_traced(&healthy_ids, &OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    let calls = |store: &Gated| store.calls.load(Ordering::SeqCst);
    assert_eq!((calls(&hung), calls(&healthy)), (1, 1), "both are asked");

    healthy.gate.add_permits(1);
    start(first.as_mut()).await;
    let got = second.await;
    let id = serde_json::json!("alice");
    assert_eq!(
        (got.state("b", Some(&id)), got.tally().coalesced),
        (Member, 1)
    );

    hung.gate.add_permits(1);
    let got = first.await;
    assert_eq!(
        (
            got.state("a", Some(&id)),
            got.state("b", Some(&id)),
            got.tally().store_calls
        ),
        (Member, Member, 2)
    );
}
