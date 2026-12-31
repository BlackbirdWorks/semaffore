//! What the flag sets share of a connection: `ConnStates` (`of`, `calls_ended`, `end_calls`, `members_installed`,
//! `time_lookups`) and `ConnState::is_off`. `LookupTimer` is a port that the caller implements.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    ConnStates, FlagSetState, InProcess, LookupOutcome, LookupTimer, MetaRead, SegmentSetup,
    Segments, SegmentsHandle, SnapshotSpec, Store, Trace, default_key, meta_key,
};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, MemoryStore, SwitchStore};

use crate::snapshot;

/// The lookup segment `l` of the connection `v` over `store`, sharing `states`.
fn segments(states: &ConnStates, store: Arc<dyn Store>) -> Segments {
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", store);
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments.set_states(states.clone());
    segments
}

#[rstest]
#[case::the_same_name("v", true)]
#[case::another_name("w", false)]
fn of(#[case] other: &str, #[case] same: bool) {
    let states = ConnStates::default();
    assert_eq!(Arc::ptr_eq(&states.of("v"), &states.of(other)), same);
}

// The store refuses the read of the writer's metadata, or answers it.
#[rstest]
#[case::answered(MetaRead::Absent, false)]
#[case::denied(MetaRead::Denied, true)]
#[tokio::test]
async fn is_off(#[case] read: MetaRead, #[case] want: bool) {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&meta_key("", "n"), read);
    let states = ConnStates::default();
    let mut segments = segments(&states, store);
    let spec = SnapshotSpec {
        meta_key: Some(meta_key("", "n")),
        ..snapshot("v")
    };
    segments.add_snapshot("n", spec);
    segments.set_states(states.clone());
    segments.follow_meta().await;
    assert_eq!(states.of("v").is_off(), want);
}

/// Poll `wait` once: whether it is over.
async fn over<T>(wait: Pin<&mut impl Future<Output = T>>) -> bool {
    tokio::select! {
        biased;
        _ = wait => true,
        () = std::future::ready(()) => false,
    }
}

/// An evaluation whose request goes away while the store has not answered.
async fn leave(segments: &Segments) {
    let trace = Trace::off();
    let asked = pin!(segments.prefetch_traced(&[("l", "u")], &trace));
    assert!(!over(asked).await);
}

/// A lookup of the id `w`: whether it failed.
async fn asked_later(segments: &Segments) -> bool {
    let trace = Trace::off();
    let asked = segments.prefetch_traced(&[("l", "w")], &trace);
    let answer = semaffore_testhelpers::within_test_timeout("a later lookup", asked).await;
    answer.unwrap().tally().failed
}

// `left`: whether a call is still out when the wait begins; it ends once the store answers. A later lookup still reaches
// the store: `want` is the calls made in all and whether that lookup failed.
#[rstest]
#[case::no_call(false, (1, false))]
#[case::a_call_of_a_request_that_left(true, (2, false))]
#[tokio::test(start_paused = true)]
async fn calls_ended(#[case] left: bool, #[case] want: (usize, bool)) {
    let states = ConnStates::default();
    let store = Arc::new(SwitchStore::gated());
    let segments = segments(&states, Arc::<SwitchStore>::clone(&store));
    if left {
        leave(&segments).await;
        store.began(1).await;
    }
    let mut wait = pin!(states.calls_ended());
    assert_eq!(over(wait.as_mut()).await, !left);
    // one permit for the call that is out, one for the later one
    store.gate.add_permits(2);
    if left {
        semaffore_testhelpers::within_test_timeout("the end of the calls", wait)
            .await
            .unwrap();
    }
    let failed = asked_later(&segments).await;
    assert_eq!((store.calls(), failed), want);
}

// The store never answers: a call that is out is ended rather than waited for, and a later lookup fails before it
// reaches the store. `want`: the calls that are gone when the wait ends, the calls made after a later lookup and whether
// that lookup failed.
#[rstest]
#[case::no_call(false, (0, 0, true))]
#[case::a_call_of_a_request_that_left(true, (1, 1, true))]
#[tokio::test(start_paused = true)]
async fn end_calls(#[case] left: bool, #[case] want: (usize, usize, bool)) {
    let states = ConnStates::default();
    let store = Arc::new(SwitchStore::silent());
    let segments = segments(&states, Arc::<SwitchStore>::clone(&store));
    if left {
        leave(&segments).await;
        store.began(1).await;
    }
    // under the bound of one call, which would end it too
    let ended = tokio::time::timeout(Duration::from_secs(1), states.end_calls()).await;
    assert_eq!(ended, Ok(()));
    let gone = store.ended.available_permits();
    let failed = asked_later(&segments).await;
    assert_eq!((gone, store.calls(), failed), want);
}

#[rstest]
#[case::nothing_read(false)]
#[case::a_set_installed(true)]
#[tokio::test]
async fn members_installed(#[case] read: bool) {
    let states = ConnStates::default();
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    let mut segments = segments(&states, store);
    segments.add_snapshot("n", snapshot("v"));
    segments.set_states(states.clone());
    if read {
        assert_eq!(segments.refresh().await, 0);
    }
    let wait = pin!(states.members_installed());
    assert_eq!(over(wait).await, read);
}

#[derive(Debug, Default)]
struct Timed(Mutex<Vec<(String, LookupOutcome)>>);

impl LookupTimer for Timed {
    fn ran(&self, connection: &Arc<str>, _: Duration, outcome: LookupOutcome) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((connection.to_string(), outcome));
    }
}

#[rstest]
#[case::answered(false, LookupOutcome::Ok)]
#[case::failed(true, LookupOutcome::Error)]
#[tokio::test]
async fn time_lookups(#[case] down: bool, #[case] outcome: LookupOutcome) {
    let timer = Arc::new(Timed::default());
    let states = ConnStates::default();
    states.time_lookups(Arc::<Timed>::clone(&timer));
    let store = Arc::new(MemoryStore::new());
    store.set_down(down);
    segments(&states, store)
        .prefetch_traced(&[("l", "u")], &Trace::off())
        .await;
    assert_eq!(
        *timer.0.lock().unwrap_or_else(PoisonError::into_inner),
        [("v".to_owned(), outcome)]
    );
}

/// A keyed flag set whose one flag asks the static segment `sa` of `segments`.
fn asking(
    name: &str,
    segments: &Arc<Segments>,
) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let yaml = "f:\n  variations: {a: true, b: false}\n  targeting:\n    \
                - {query: 'targetingKey in segment(\"sa\")', variation: a}\n  \
                defaultRule: {variation: b}\n";
    let flags = semaffore_testhelpers::flags(yaml)?.0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(name, flag)| (name.clone(), queries.segment_terms(flag)))
        .collect();
    let set = semaffore_testhelpers::flag_set(
        name.to_owned(),
        vec![ApiKey::from(name.to_owned())],
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    );
    let handle = SegmentsHandle(Arc::clone(segments));
    Ok(set.with_segments(terms, Some(handle)))
}

/// The snapshot segment `sa`, loaded, with its connection state in `states`.
async fn loaded(states: &ConnStates) -> Result<Arc<Segments>, Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::new());
    store.put_set(&default_key("", "sa", Layout::Set), &["alice"]);
    store.put_version("ver", "1");
    let shared: Arc<dyn Store> = store;
    let setup = SegmentSetup {
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        states: states.clone(),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = "segments:\n  - {name: sa, connection: a, mode: snapshot, missingKey: notMember, \
                onError: notMember, version: {key: ver, interval: 1s}}\n";
    let body = semaffore_testhelpers::segments_file(yaml);
    let document = semaffore_testhelpers::segments_document(&body)?;
    let segments = Arc::new(setup.build(&document.segments));
    assert_eq!(segments.refresh().await, 0, "loaded");
    Ok(segments)
}

// `sets`: the flag sets whose configuration is made for a client, each of which writes the list of `sa` into its rule.
#[rstest]
#[case::one_flag_set(1)]
#[case::three_flag_sets(3)]
#[tokio::test]
async fn member_lists(#[case] sets: u64) -> Result<(), Box<dyn std::error::Error>> {
    let states = ConnStates::default();
    let segments = loaded(&states).await?;
    for set in 0..sets {
        asking(&set.to_string(), &segments)?.flag_configuration(&InProcess::default())?;
    }
    assert_eq!(states.member_lists(), sets);
    Ok(())
}
