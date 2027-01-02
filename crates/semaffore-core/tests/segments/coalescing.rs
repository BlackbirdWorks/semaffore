//! Concurrent lookups of one id make one call to the store (semaphore `TestCoalescingAndWaitingCallers`,
//! `TestDifferentLookupsAreNotCoalesced`).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use rstest::rstest;
use semaffore_config::Layout;
use semaffore_core::{
    CallBound, Class, Prefetched, SegmentSetup, Segments, Store, StoreError, TimerWaiter, Trace,
    default_key,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ScriptedStore, StoreCall, SwitchStore};

/// No span: the calls of these rows are not traced.
const OFF: &Trace = &Trace::off();

const DOCUMENT: &str =
    "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, lru: {hold: false}}\n";

fn store() -> Arc<SwitchStore> {
    Arc::new(SwitchStore {
        returns_permit: true,
        ..SwitchStore::gated()
    })
}

fn gated() -> (Arc<SwitchStore>, Segments) {
    let store = store();
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
        ..semaffore_testhelpers::segment_setup()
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
    // the store call runs in a task of its own: let it reach the store
    tokio::task::yield_now().await;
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

/// State, own store calls, coalesced and failure class of each evaluation.
type Told = (SegmentState, u64, u64, Option<Class>);

#[rstest]
#[case::the_same_id_waits_for_the_first_call("alice", false, 1, [(Member, 1, 0, None), (Member, 0, 1, None)])]
#[case::another_id_is_not_coalesced("bob", false, 2, [(Member, 1, 0, None), (NotMember, 1, 0, None)])]
#[case::a_failure_reaches_every_waiter(
    "alice",
    true,
    1,
    [(Member, 1, 0, Some(Class::Other)), (Member, 0, 1, Some(Class::Other))]
)]
#[tokio::test]
async fn concurrent_lookups_of_one_id_share_the_call(
    #[case] second_id: &str,
    #[case] down: bool,
    #[case] calls: usize,
    #[case] want: [Told; 2],
) {
    let (store, segments) = gated();
    store.down.store(down, Ordering::SeqCst);
    let first_ids = [("s", "alice")];
    let second_ids = [("s", second_id)];
    let mut first = pin!(segments.prefetch_traced(&first_ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&second_ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    store.gate.add_permits(2);
    let got = [told(&first.await, "alice"), told(&second.await, second_id)];
    assert_eq!((store.calls.load(Ordering::SeqCst), got), (calls, want));
}

/// The call belongs to no caller: when the one that started it is dropped, the one that waits still gets its answer.
#[rstest]
#[tokio::test]
async fn an_asker_that_goes_away_does_not_strand_a_waiter() {
    let (store, segments) = gated();
    let ids = [("s", "alice")];
    let mut first = Box::pin(segments.prefetch_traced(&ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    drop(first);
    store.gate.add_permits(1);
    let got = told(&second.await, "alice");
    assert_eq!(
        (store.calls.load(Ordering::SeqCst), got),
        (1, (Member, 0, 1, None))
    );
}

/// The part of an answer that the store gave reaches the caller and the waiters, and the segment that was answered is
/// not counted as failed by its breaker.
#[rstest]
#[tokio::test]
async fn a_partial_answer_reaches_every_waiter_and_fails_only_its_unanswered_segment() {
    // one node of its cluster is silent: the commands of segment `t` end at the deadline, the others are answered, and
    // the answer is told when the test lets it
    let node = ScriptedStore::new();
    let key = |name: &str| default_key("", name, Layout::Set);
    node.data().put_set(&key("s"), &["u"]);
    node.fail_key(&key("t"), StoreError::Timeout);
    let gate = node.hold(StoreCall::RoundTrip);
    let dynamic: Arc<dyn Store> = Arc::new(node);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
        ..semaffore_testhelpers::segment_setup()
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

    let mut first = pin!(segments.prefetch_traced(&ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    gate.release(100);
    assert_eq!(states(&first.await), (Member, Member), "the caller");
    assert_eq!(states(&second.await), (Member, Member), "the waiter");

    // past the five failures that open a breaker by default
    for n in 0..8 {
        let got = segments.prefetch_traced(&ids, OFF).await;
        assert_eq!(states(&got), (Member, Member), "evaluation {n}");
    }
    let got = segments.prefetch_traced(&[("s", "u")], OFF).await;
    assert_eq!(
        (got.tally().failed, got.tally().store_calls),
        (false, 1),
        "the answered segment is still asked"
    );
}

/// One evaluation asks its connections at the same time (semaphore `Resolver.Begin` on each, then `Wait`): another
/// that joins the call to a healthy store does not wait for a store that hangs.
#[rstest]
#[tokio::test]
async fn a_hung_store_does_not_delay_a_waiter_on_a_healthy_one() {
    let (hung, healthy) = (store(), store());
    let dynamic = |store: &Arc<SwitchStore>| -> Arc<dyn Store> { Arc::<SwitchStore>::clone(store) };
    let setup = SegmentSetup {
        stores: BTreeMap::from([
            ("hung".to_owned(), dynamic(&hung)),
            ("healthy".to_owned(), dynamic(&healthy)),
        ]),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = "segments:\n  - {name: a, connection: hung, mode: lookup, lru: {hold: false}}\n  - {name: b, connection: healthy, mode: lookup, lru: {hold: false}}\n";
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    let segments = setup.build(&definitions);
    let ids = [("a", "alice"), ("b", "alice")];
    let healthy_ids = [("b", "alice")];
    let mut first = pin!(segments.prefetch_traced(&ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&healthy_ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    let calls = |store: &SwitchStore| store.calls.load(Ordering::SeqCst);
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
