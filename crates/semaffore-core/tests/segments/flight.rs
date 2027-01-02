//! The shared in-flight lookup: askers of one `(segment, id)` wait for one store call (semaphore
//! `resolver/inflight.go`). `DashMap` and `watch` do not run under loom, so these rows drive each ending of that call
//! in a fixed order. The clock of the call bound is paused: every wait is for an event.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Layout;
use semaffore_core::{
    Bindings, CallBound, Class, ConnStates, FileId, LookupOutcome, LookupTimer, Prefetched,
    SegmentSetup, Segments, Store, TimerWaiter, Trace, default_key,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ScriptedStore, StoreCall, SwitchStore};

/// No span: the calls of these rows are not traced.
const OFF: &Trace = &Trace::off();

/// Nothing is cached or held, so only the in-flight table can spare a store call. `onError` is `member`, which no
/// answer for `bob` is.
const DOCUMENT: &str = "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, \
                        lru: {enabled: false, hold: false}}\n";

/// State, own store calls, coalesced lookups, timeout and failure class of an evaluation.
type Told = (SegmentState, u64, u64, bool, Option<Class>);

fn setup_on(store: Arc<dyn Store>, states: &ConnStates) -> SegmentSetup {
    SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), store)]),
        states: states.clone(),
        call: CallBound::new(None, Arc::new(TimerWaiter)),
        ..semaffore_testhelpers::segment_setup()
    }
}

fn segments_on(store: Arc<dyn Store>, states: &ConnStates) -> Segments {
    let setup = setup_on(store, states);
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    setup.build(&definitions)
}

/// A store whose calls answer when the test adds to its gate, one call for each permit.
fn gated() -> (Arc<SwitchStore>, Segments) {
    let store = Arc::new(SwitchStore::gated());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    (store, segments_on(dynamic, &ConnStates::default()))
}

/// Poll `call` once: it runs up to its wait.
async fn start(call: Pin<&mut impl Future>) {
    tokio::select! {
        biased;
        _ = call => {}
        () = std::future::ready(()) => {}
    }
}

fn told(got: &Prefetched, id: &str) -> Told {
    let tally = got.tally();
    (
        got.state("s", Some(&serde_json::json!(id))),
        tally.store_calls,
        tally.coalesced,
        tally.timed_out,
        tally.error_class,
    )
}

async fn ask(segments: &Segments, id: &str) -> Told {
    told(&segments.prefetch_traced(&[("s", id)], OFF).await, id)
}

/// The lookups that `/metrics` would tell as running on the connection.
fn running(segments: &Segments) -> Option<usize> {
    Bindings::lookups_in_flight([segments]).get("c").copied()
}

/// What `askers` are told when one of them made the call and the others waited for it.
fn shared(state: SegmentState, timed_out: bool, class: Option<Class>, askers: usize) -> Vec<Told> {
    let mut want = vec![(state, 1, 0, timed_out, class)];
    want.resize(askers, (state, 0, 1, timed_out, class));
    want
}

/// The ways a call can end without an answer.
#[derive(Debug, Clone, Copy)]
enum Ending {
    Fails,
    RunsOverItsBound,
}

/// Every asker gets the failure (`onError`, and the class of the call), the entry is gone, and the next asker makes a
/// call of its own.
#[rstest]
#[case::the_store_is_down(Ending::Fails, false, Class::Other)]
#[case::the_call_runs_over_its_bound(Ending::RunsOverItsBound, true, Class::Timeout)]
#[tokio::test(start_paused = true)]
async fn a_failed_call_answers_every_waiter_and_leaves_no_entry(
    #[case] ending: Ending,
    #[case] timed_out: bool,
    #[case] class: Class,
) {
    let (store, segments) = gated();
    let ids = [("s", "bob")];
    let mut askers = [(); 3].map(|()| Box::pin(segments.prefetch_traced(&ids, OFF)));
    for asker in &mut askers {
        start(asker.as_mut()).await;
    }
    store.began(1).await;
    assert_eq!(running(&segments), Some(1));
    match ending {
        Ending::Fails => {
            store.down.store(true, Ordering::SeqCst);
            store.gate.add_permits(1);
        }
        Ending::RunsOverItsBound => tokio::time::advance(Duration::from_secs(2)).await,
    }
    let mut got = Vec::new();
    for asker in askers {
        got.push(told(&asker.await, "bob"));
    }
    assert_eq!(got, shared(Member, timed_out, Some(class), 3));
    assert_eq!((store.calls(), running(&segments)), (1, Some(0)));

    store.down.store(false, Ordering::SeqCst);
    store.open.store(true, Ordering::SeqCst);
    let next = ask(&segments, "bob").await;
    assert_eq!((store.calls(), next), (2, (NotMember, 1, 0, false, None)));
}

#[rstest]
#[case::two(2)]
#[case::sixteen(16)]
#[case::two_hundred_and_fifty_six(256)]
#[tokio::test(start_paused = true)]
async fn many_askers_of_one_id_make_one_call(#[case] count: usize) {
    let (store, segments) = gated();
    let ids = [("s", "alice")];
    let mut askers: Vec<_> = (0..count)
        .map(|_| Box::pin(segments.prefetch_traced(&ids, OFF)))
        .collect();
    for asker in &mut askers {
        start(asker.as_mut()).await;
    }
    // one for each asker, so that a second call would be answered and counted, not run to its bound
    store.gate.add_permits(count);
    let mut got = Vec::new();
    for asker in askers {
        got.push(told(&asker.await, "alice"));
    }
    assert_eq!(
        (store.calls(), got),
        (1, shared(Member, false, None, count))
    );
}

/// A metrics hook that panics the first time it is told of a call: the task of the call dies with the store's answer in
/// hand, before it told anyone.
#[derive(Debug)]
struct PanicsOnce(AtomicBool);

impl LookupTimer for PanicsOnce {
    fn ran(&self, _: &Arc<str>, _: Duration, _: LookupOutcome) {
        assert!(
            !self.0.swap(false, Ordering::SeqCst),
            "the metrics hook fails"
        );
    }
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_call_that_dies_after_the_store_answered_strands_no_waiter() {
    let store = Arc::new(SwitchStore::gated());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let states = ConnStates::default();
    states.time_lookups(Arc::new(PanicsOnce(AtomicBool::new(true))));
    let segments = segments_on(dynamic, &states);
    let ids = [("s", "bob")];
    let mut first = pin!(segments.prefetch_traced(&ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    store.gate.add_permits(1);
    let got = vec![told(&first.await, "bob"), told(&second.await, "bob")];
    assert_eq!(got, shared(Member, false, Some(Class::Other), 2));
    assert_eq!((store.calls(), running(&segments)), (1, Some(0)));

    store.open.store(true, Ordering::SeqCst);
    let next = ask(&segments, "bob").await;
    assert_eq!((store.calls(), next), (2, (NotMember, 1, 0, false, None)));
}

/// A stop whose bound passed ends what still runs: the waiters of a call with no answer are told it failed, and an
/// answer that is ready is still delivered.
#[rstest]
#[case::the_store_has_not_answered(false, Member, Some(Class::Other))]
#[case::the_answer_is_ready(true, NotMember, None)]
#[tokio::test(start_paused = true)]
async fn a_stop_strands_no_waiter(
    #[case] answered: bool,
    #[case] state: SegmentState,
    #[case] class: Option<Class>,
) {
    let store = Arc::new(SwitchStore::gated());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let states = ConnStates::default();
    let segments = segments_on(dynamic, &states);
    let ids = [("s", "bob")];
    let mut first = pin!(segments.prefetch_traced(&ids, OFF));
    let mut second = pin!(segments.prefetch_traced(&ids, OFF));
    start(first.as_mut()).await;
    start(second.as_mut()).await;
    store.began(1).await;
    if answered {
        store.gate.add_permits(1);
    }
    states.end_calls().await;
    let got = vec![told(&first.await, "bob"), told(&second.await, "bob")];
    assert_eq!(got, shared(state, false, class, 2));
    assert_eq!((store.calls(), running(&segments)), (1, Some(0)));
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_held_lookup_of_one_id_does_not_hold_another() {
    let store = Arc::new(ScriptedStore::new());
    store
        .data()
        .put_set(&default_key("", "s", Layout::Set), &["alice"]);
    let dynamic: Arc<dyn Store> = Arc::<ScriptedStore>::clone(&store);
    let segments = segments_on(dynamic, &ConnStates::default());
    let hold = store.hold_next_answer(StoreCall::RoundTrip);
    let ids = [("s", "alice")];
    let mut held = pin!(segments.prefetch_traced(&ids, OFF));
    start(held.as_mut()).await;
    assert!(hold.arrived(1).await);
    // answered while the call for `alice` is still out, without a timeout
    let other = ask(&segments, "bob").await;
    assert_eq!(
        (other, running(&segments)),
        ((NotMember, 1, 0, false, None), Some(1))
    );
    hold.release(1);
    assert_eq!(told(&held.await, "alice"), (Member, 1, 0, false, None));
}

/// Two flag sets with the segments of one file share their calls: a running call is counted once, not once for each.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_call_that_two_flag_sets_share_is_counted_once() {
    let store = Arc::new(SwitchStore::gated());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let setup = setup_on(dynamic, &ConnStates::default());
    let file = semaffore_testhelpers::segments_file(DOCUMENT);
    let document =
        Arc::new(semaffore_testhelpers::segments_document(&file).expect("the document is read"));
    let files = [(
        FileId::new("fs", "segments.yaml", DOCUMENT.as_bytes()),
        Arc::clone(&document),
    )];
    let flag_sets = [(); 2].map(|()| {
        setup
            .build(&document.segments)
            .checked_by_object(&setup, &files)
    });
    let ids = [("s", "bob")];
    let mut askers = flag_sets
        .each_ref()
        .map(|segments| Box::pin(segments.prefetch_traced(&ids, OFF)));
    for asker in &mut askers {
        start(asker.as_mut()).await;
    }
    store.began(1).await;
    assert_eq!(flag_sets.each_ref().map(running), [Some(1), Some(1)]);
    let together = Bindings::lookups_in_flight(&flag_sets);
    assert_eq!(together.get("c"), Some(&1));
    store.gate.add_permits(1);
    for asker in askers {
        asker.await;
    }
    assert_eq!(store.calls(), 1);
}

#[rstest]
#[case::answered(false)]
#[case::failed(true)]
#[tokio::test(start_paused = true)]
async fn the_entries_of_ended_calls_are_removed(#[case] down: bool) {
    let (store, segments) = gated();
    store.down.store(down, Ordering::SeqCst);
    assert_eq!(running(&segments), Some(0));
    let ids: Vec<String> = (0..16).map(|n| format!("user-{n}")).collect();
    let asked: Vec<[(&str, &str); 1]> = ids.iter().map(|id| [("s", id.as_str())]).collect();
    let mut askers: Vec<_> = asked
        .iter()
        .map(|ids| Box::pin(segments.prefetch_traced(ids, OFF)))
        .collect();
    for asker in &mut askers {
        start(asker.as_mut()).await;
    }
    assert_eq!(running(&segments), Some(16));
    store.gate.add_permits(16);
    for asker in askers {
        asker.await;
    }
    assert_eq!((store.calls(), running(&segments)), (16, Some(0)));
}

#[rstest]
#[case::the_one_that_started_the_call(0)]
#[case::one_that_waits(1)]
#[tokio::test(start_paused = true)]
async fn an_asker_that_gives_up_does_not_disturb_the_others(#[case] leaver: usize) {
    let (store, segments) = gated();
    let ids = [("s", "alice")];
    let mut askers: Vec<_> = (0..3)
        .map(|_| Box::pin(segments.prefetch_traced(&ids, OFF)))
        .collect();
    for asker in &mut askers {
        start(asker.as_mut()).await;
    }
    drop(askers.remove(leaver));
    assert_eq!(running(&segments), Some(1));
    store.gate.add_permits(1);
    let mut got = Vec::new();
    for asker in askers {
        got.push(told(&asker.await, "alice"));
    }
    // the call is counted by the one that started it, which may be the one that left
    let mut want = shared(Member, false, None, 3);
    want.remove(leaver);
    assert_eq!((store.calls(), running(&segments), got), (1, Some(0), want));
}
