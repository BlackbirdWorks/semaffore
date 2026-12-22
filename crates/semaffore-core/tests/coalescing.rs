//! Concurrent lookups of one id make one call to the store (semaphore `TestCoalescingAndWaitingCallers`,
//! `TestDifferentLookupsAreNotCoalesced`).

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use semaffore_config::SegmentsDocument;
use semaffore_core::poll::{Class, TimerWaiter};
use semaffore_core::segments::{
    CallBound, Command, ConnStates, Prefetched, Reply, SegmentSetup, Segments, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::ManualTicker;
use tokio::sync::Semaphore;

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

fn gated() -> (Arc<Gated>, Segments) {
    let store = Arc::new(Gated {
        gate: Semaphore::new(0),
        down: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    });
    let dynamic: Arc<dyn Store> = store.clone();
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
    };
    let definitions = SegmentsDocument::from_yaml(DOCUMENT)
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
        let mut first = pin!(segments.prefetch(&first_ids));
        let mut second = pin!(segments.prefetch(&second_ids));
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
    let mut second = pin!(segments.prefetch(&ids));
    {
        let mut first = pin!(segments.prefetch(&ids));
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
