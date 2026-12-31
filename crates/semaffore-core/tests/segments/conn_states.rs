//! What the flag sets share of a connection: `ConnStates` (`of`, `calls_ended`, `end_calls`, `members_installed`,
//! `time_lookups`) and `ConnState::is_off`. `LookupTimer` is a port that the caller implements.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    ConnStates, LookupOutcome, LookupTimer, MetaRead, Segments, SnapshotSpec, Store, Trace,
    meta_key,
};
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

// `left`: whether a call is still out when the wait begins. It ends once the store answers.
#[rstest]
#[case::no_call(false)]
#[case::a_call_of_a_request_that_left(true)]
#[tokio::test(start_paused = true)]
async fn calls_ended(#[case] left: bool) {
    let states = ConnStates::default();
    let store = Arc::new(SwitchStore::gated());
    let segments = segments(&states, Arc::<SwitchStore>::clone(&store));
    if left {
        leave(&segments).await;
        store.began(1).await;
    }
    let mut wait = pin!(states.calls_ended());
    assert_eq!(over(wait.as_mut()).await, !left);
    if left {
        store.gate.add_permits(1);
        tokio::time::timeout(semaffore_testhelpers::test_timeout(), wait)
            .await
            .unwrap();
    }
}

// The store never answers: a call that is out is ended rather than waited for.
#[rstest]
#[case::no_call(false)]
#[case::a_call_of_a_request_that_left(true)]
#[tokio::test(start_paused = true)]
async fn end_calls(#[case] left: bool) {
    let states = ConnStates::default();
    let store = Arc::new(SwitchStore::silent());
    let segments = segments(&states, Arc::<SwitchStore>::clone(&store));
    if left {
        leave(&segments).await;
        store.began(1).await;
    }
    // under the bound of one call, which would end it too
    let ended = tokio::time::timeout(Duration::from_secs(1), states.end_calls()).await;
    assert!(ended.is_ok());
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
