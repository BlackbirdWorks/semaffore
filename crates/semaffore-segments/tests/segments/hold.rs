//! The held sets and the cache defaults of lookup segments, with the counts of store calls that semaphore's resolver
//! gives (`modules/core/segment/resolver`: `options.go` defaults 30 s / 5 s / 10000, `held.go` hold period
//! `min(ttl/2, negativeTtl)`, a held set answers for the ttl, the cache is emptied when a set is held).

use rstest::rstest;
use semaffore_testhelpers::refresh_held;
use semaffore_testhelpers::segments_on;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use semaffore_core::{
    MetaRead, Registry, SdkMeta, SegmentSetup, Segments, SegmentsHandle, SharedTracer, Store,
    Trace, connection_counts, meta_key,
};
use semaffore_eval::Queries;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_segments::run_holder_traced;
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, SpanStatuses, capture_logs, wait_until,
};

async fn ask(segments: &Segments, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
    semaffore_rules::SegmentLookup::state(
        &got,
        "s",
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

fn store_of(members: &[&str]) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{s}", members);
    store
}

const DEFAULT: &str = "segments:\n  - {name: s, connection: v, mode: lookup}\n";

#[rstest]
#[tokio::test]
async fn defaults_ttl_negative_ttl_and_hold_period() {
    // no hold: the defaults alone. A member is cached 30 s, a non-member 5 s.
    let store = store_of(&["alice"]);
    let (segments, clock) = segments_on(
        "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false}}\n",
        &store,
    );
    assert_eq!(ask(&segments, "alice").await, Member);
    assert_eq!(ask(&segments, "bob").await, NotMember);
    assert_eq!(store.calls(), 2);
    clock.advance(Duration::from_secs(4));
    assert_eq!(ask(&segments, "alice").await, Member);
    assert_eq!(ask(&segments, "bob").await, NotMember);
    assert_eq!(store.calls(), 2, "inside both ttls");
    clock.advance(Duration::from_secs(2));
    assert_eq!(ask(&segments, "alice").await, Member);
    assert_eq!(ask(&segments, "bob").await, NotMember);
    assert_eq!(store.calls(), 3, "bob expired at 5 s, alice not");
    clock.advance(Duration::from_secs(25));
    assert_eq!(ask(&segments, "alice").await, Member);
    assert_eq!(store.calls(), 4, "alice expired at 30 s");
}

#[rstest]
#[tokio::test]
async fn held_set_answers_members_and_non_members_with_no_store_call() {
    let ids: Vec<String> = (0..1000).map(|n| format!("m-{n:04}")).collect();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let store = store_of(&refs);
    let (segments, clock) = segments_on(DEFAULT, &store);
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(store.set_reads(), 1, "due at once");
    for round in 0..3_u64 {
        for n in [0_u32, 7, 999] {
            assert_eq!(ask(&segments, &format!("m-{n:04}")).await, Member);
            assert_eq!(ask(&segments, &format!("x-{n:04}")).await, NotMember);
        }
        assert_eq!(store.calls(), 0, "round {round}");
        clock.advance(Duration::from_secs(1));
    }
    // the next read is due after min(15 s, 5 s) = 5 s from the first
    for (name, reads) in [("4 s: not due", 1), ("5 s: due", 2)] {
        clock.advance(Duration::from_secs(1));
        assert_eq!(refresh_held(&segments, None).await, 0, "{name}");
        assert_eq!(store.set_reads(), reads, "{name}");
    }
}

#[rstest]
#[case::alice("alice", Member)]
#[case::carol("carol", Member)]
#[case::bob("bob", NotMember)]
#[tokio::test]
async fn held_set_with_an_id_over_the_limit_answers_its_other_members(
    #[case] id: &str,
    #[case] want: SegmentState,
) {
    let long = "x".repeat(600);
    let store = store_of(&["alice", &long, "carol"]);
    let (segments, _) = segments_on(DEFAULT, &store);
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(ask(&segments, id).await, want, "{id}");
    assert_eq!(store.calls(), 0);
}

#[rstest]
#[tokio::test]
async fn held_set_is_read_again_every_negative_ttl_and_ages_out_with_the_store_down() {
    let store = store_of(&["alice"]);
    let (segments, clock) = segments_on(DEFAULT, &store);
    assert_eq!(refresh_held(&segments, None).await, 0);
    store.put_set("semaphore:segment:{s}", &["alice", "bob"]);
    clock.advance(Duration::from_secs(4));
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(ask(&segments, "bob").await, NotMember, "not due yet");
    clock.advance(Duration::from_secs(1));
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(ask(&segments, "bob").await, Member, "read again at 5 s");
    assert_eq!(store.calls(), 0);
    // the store goes down: the set keeps answering until it is 30 s old, then lookups go to the store
    store.set_down(true);
    for _ in 0..5 {
        clock.advance(Duration::from_secs(5));
        assert_eq!(refresh_held(&segments, None).await, 1);
    }
    assert_eq!(
        ask(&segments, "bob").await,
        Member,
        "30 s after the read at 5 s is not reached"
    );
    assert_eq!(store.calls(), 0);
    clock.advance(Duration::from_secs(5));
    assert_eq!(refresh_held(&segments, None).await, 1);
    assert_eq!(
        ask(&segments, "bob").await,
        NotMember,
        "older than the ttl: the store is asked (onError notMember)"
    );
    assert_eq!(store.calls(), 1);
}

// (yaml, members) -> the lookups go to the store one round trip each
#[rstest]
// hold turned off
#[case::hold_turned_off(
    "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false}}\n",
    1
)]
// the set does not fit in maxEntries
#[case::the_set_does_not_fit_in_max_entries(
    "segments:\n  - {name: s, connection: v, mode: lookup, lru: {maxEntries: 2}}\n",
    3
)]
// the keys layout is never held
#[case::the_keys_layout_is_never_held(
    "segments:\n  - {name: s, connection: v, mode: lookup, layout: keys}\n",
    1
)]
// missing set that means unknown is not held
#[case::missing_set_that_means_unknown_is_not_held(
    "segments:\n  - {name: s, connection: v, mode: lookup, missingKey: unknown}\n",
    0
)]
#[tokio::test]
async fn sets_that_are_not_held(#[case] yaml: &str, #[case] size: usize) {
    let ids = ["a", "b", "c"];
    let store = store_of(&ids[..size]);
    let (segments, _) = segments_on(yaml, &store);
    assert_eq!(refresh_held(&segments, None).await, 0);
    let _ = ask(&segments, "a").await;
    assert_eq!(store.calls(), 1);
}

#[rstest]
#[tokio::test]
async fn a_missing_set_that_means_not_member_is_held_empty() {
    let store = Arc::new(MemoryStore::new());
    let (segments, _) = segments_on(DEFAULT, &store);
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(ask(&segments, "a").await, NotMember);
    assert_eq!(store.calls(), 0);
}

/// Two lookup segments of connection `a` and one of `b`, served as one flag set to the holder.
#[cfg(test)]
fn two_connections(
    stores: [(&str, &Arc<MemoryStore>); 2],
    clock: &Arc<ManualTicker>,
) -> Arc<Registry> {
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: stores
            .into_iter()
            .map(|(name, store)| {
                let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
                (name.to_owned(), shared)
            })
            .collect(),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let yaml = "segments:\n  - {name: a1, connection: a, mode: lookup}\n  - {name: a2, connection: a, mode: lookup}\n  - {name: b1, connection: b, mode: lookup}\n";
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(vec![
        semaffore_testhelpers::flag_set(
            "set".to_owned(),
            Vec::new(),
            (BTreeMap::new(), Queries::default()),
            "v".to_owned(),
            Arc::new(AtomicU64::new(0)),
        )
        .with_segments(
            BTreeMap::new(),
            Some(SegmentsHandle(Arc::new(setup.build(&doc.segments)))),
        ),
    ]));
    registry
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let met = wait_until(Duration::from_millis(1), async || done()).await;
    assert!(met, "{what}");
}

#[rstest]
#[tokio::test]
async fn a_store_that_never_answers_delays_no_other_connection_and_stop_ends_the_holder() {
    let silent = Arc::new(MemoryStore::new());
    silent.put_set("semaphore:segment:{a1}", &["alice"]);
    silent.put_set("semaphore:segment:{a2}", &["alice"]);
    silent.hang();
    let healthy = Arc::new(MemoryStore::new());
    healthy.put_set("semaphore:segment:{b1}", &["alice"]);
    let clock = Arc::new(ManualTicker::default());
    let registry = two_connections([("a", &silent), ("b", &healthy)], &clock);
    let waiter = Arc::new(ManualWaiter::new());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_holder_traced(registry, waiter.as_ref(), stopped, None).await }
    });
    until("both connections are asked", || {
        silent.set_reads() == 1 && healthy.set_reads() == 1
    })
    .await;
    clock.advance(Duration::from_secs(5));
    // ticked until it is read: a tick that finds the last round of `b` still running starts none
    until("the healthy set is read again", || {
        waiter.tick();
        healthy.set_reads() == 2
    })
    .await;
    assert_eq!(silent.set_reads(), 1, "one round of a connection at a time");
    stop.cancel();
    until("stop ends the holder", || task.is_finished()).await;
    task.await.expect("the holder exits without a panic");
}

#[rstest]
#[tokio::test]
async fn a_round_ends_at_the_first_unanswered_call_and_the_next_takes_the_other_set() {
    let store = Arc::new(MemoryStore::new());
    let healthy = Arc::new(MemoryStore::new());
    let clock = Arc::new(ManualTicker::default());
    let registry = two_connections([("a", &store), ("b", &healthy)], &clock);
    store.set_down(true);
    let segments = Arc::clone(
        &registry
            .load()
            .sets()
            .find_map(|set| set.segments.clone())
            .expect("the set has segments")
            .0,
    );
    for (round, failed) in [(1, 1), (2, 1), (3, 0)] {
        assert_eq!(refresh_held(&segments, None).await, failed, "round {round}");
    }
}

const ONE: &str = "segments:\n  - {name: s, connection: v, mode: lookup}\n";
const TWO: &str = "segments:\n  - {name: s, connection: v, mode: lookup}\n  - {name: t, connection: v, mode: lookup}\n";

#[cfg(test)]
/// Start a holder step whose first read the store holds back, give every segment the metadata `then`, and let go.
async fn overtaken(yaml: &str, then: MetaRead, down: bool) -> (usize, u64) {
    let store = store_of(&["alice"]);
    store.put_set("semaphore:segment:{t}", &["bob"]);
    for name in ["s", "t"] {
        store.put_meta(&meta_key("", name), announced(1));
    }
    let segments = Arc::new(segments_on(yaml, &store).0);
    segments.follow_meta().await;
    store.hold_back();
    let step = tokio::spawn({
        let segments = Arc::clone(&segments);
        async move { refresh_held(&segments, None).await }
    });
    until("the first set is read", || store.set_reads() == 1).await;
    for name in ["s", "t"] {
        store.put_meta(&meta_key("", name), then.clone());
    }
    segments.follow_meta().await;
    store.set_down(down);
    store.let_go();
    (step.await.unwrap(), store.set_reads())
}

#[cfg(test)]
fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: None,
        members: Some(1),
        pending: false,
        writer: semaffore_core::WriterHints::default(),
    })
}

#[rstest]
#[case::a_set_that_turns_unsupported_while_another_is_read_is_not_read(
    TWO,
    MetaRead::Unsupported(Some(2), false),
    false,
    (0, 1)
)]
#[case::a_failed_read_of_an_older_version_is_counted(ONE, announced(2), true, (1, 1))]
#[tokio::test]
async fn a_holder_step_that_the_metadata_overtakes(
    #[case] yaml: &str,
    #[case] then: MetaRead,
    #[case] down: bool,
    #[case] want: (usize, u64),
) {
    let got = overtaken(yaml, then, down).await;
    assert_eq!(got, want, "failed sets, sets read");
}

#[rstest]
#[tokio::test]
async fn the_holder_tells_a_failure_once_until_it_reads_again() {
    let log = capture_logs();
    let store = store_of(&["alice"]);
    for name in ["a1", "a2"] {
        store.put_set(&format!("semaphore:segment:{{{name}}}"), &["alice"]);
    }
    let clock = Arc::new(ManualTicker::default());
    let registry = two_connections([("a", &store), ("b", &store_of(&[]))], &clock);
    store.set_wrong_type(true);
    let waiter = Arc::new(ManualWaiter::new());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_holder_traced(registry, waiter.as_ref(), stopped, None).await }
    });
    // two sets of connection `a` are read in each round
    for (wrong, reads) in [(true, 2), (true, 4), (false, 6), (true, 8)] {
        store.set_wrong_type(wrong);
        if reads > 2 {
            clock.advance(Duration::from_secs(5));
        }
        // ticked until it is read: a tick that finds the last round still running starts none
        // the round must be answered in full before the store is changed again
        until("the round reads both sets", || {
            waiter.tick();
            store.set_answers() == reads
        })
        .await;
    }
    until("both failures are told", || {
        log.lines_with("held segment sets could not be read") >= 2
    })
    .await;
    stop.cancel();
    task.await.expect("the holder ends");
    assert_eq!(log.lines_with("held segment sets could not be read"), 2);
}

/// A read of a held set that does not end is given up after the minute of the whole refresh (semaphore
/// `DefaultPullTimeout`), as a failed read. The bound is waited on the injected waiter.
#[rstest]
#[tokio::test]
async fn a_read_of_a_held_set_that_never_ends_fails_at_the_refresh_bound() {
    let store = store_of(&["alice"]);
    let (mut segments, _clock) = segments_on(DEFAULT, &store);
    let waiter = Arc::new(ManualWaiter::new());
    segments.set_waiter(Arc::<ManualWaiter>::clone(&waiter));
    store.hang();
    let (unread, ()) = tokio::join!(refresh_held(&segments, None), async {
        until("the read is bounded", || waiter.waits() > 0).await;
        waiter.tick();
    });
    assert_eq!(
        (unread, waiter.delays(), ask(&segments, "alice").await),
        (1, vec![Duration::from_secs(60)], Member)
    );
}

/// The count and the scan of a held set share the one minute: 50 s each is past it. The clock is paused.
#[rstest]
#[tokio::test(start_paused = true)]
async fn the_count_and_the_scan_of_a_held_set_share_the_refresh_bound() {
    let store = store_of(&["alice"]);
    let (segments, _clock) = segments_on(DEFAULT, &store);
    store.lag(Duration::from_secs(50));
    let started = tokio::time::Instant::now();
    assert_eq!(
        (refresh_held(&segments, None).await, started.elapsed()),
        (1, Duration::from_secs(60))
    );
}

/// A failed background read of a held set is a store error of its connection and fails the `segments hold refresh` span.
#[rstest]
#[case::a_read_that_answers(false, (0, vec![false]))]
#[case::a_store_that_is_down(true, (1, vec![true]))]
#[tokio::test]
async fn a_failed_read_of_a_held_set_is_counted(
    #[case] down: bool,
    #[case] want: (u64, Vec<bool>),
) {
    let store = store_of(&["alice"]);
    let (segments, _) = segments_on(DEFAULT, &store);
    store.set_down(down);
    let statuses = SpanStatuses::of("hold refresh");
    let ended = statuses.clone();
    let tracer: SharedTracer = Arc::new(statuses);
    refresh_held(&segments, Some(&tracer)).await;
    let counted = connection_counts([&segments])
        .get("v")
        .map_or(0, |counts| counts.store_errors);
    assert_eq!((counted, ended.ended()), want);
}
