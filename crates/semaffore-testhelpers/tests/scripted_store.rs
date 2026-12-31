//! The scripted segment store: one table for each public function.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{Command, Members, MetaRead, Reply, Store, StoreError};
use semaffore_testhelpers::{ScriptedStore, StoreCall, within, within_test_timeout};

/// Makes one call of the kind and tells the failure of the whole call.
async fn made(store: &ScriptedStore, call: StoreCall) -> Option<StoreError> {
    match call {
        StoreCall::RoundTrip => store.round_trip(&[]).await.err(),
        StoreCall::Members => store.members("k").await.err(),
        StoreCall::Metadata => store.metadata(&[]).await.err(),
        StoreCall::Version => store.version("k").await.err(),
    }
}

#[rstest]
#[case::round_trip(StoreCall::RoundTrip)]
#[case::members(StoreCall::Members)]
#[case::metadata(StoreCall::Metadata)]
#[case::version(StoreCall::Version)]
#[tokio::test]
async fn fail(#[case] call: StoreCall) {
    let store = ScriptedStore::new();
    store.fail(call, StoreError::Unavailable);
    let got = [made(&store, call).await, made(&store, call).await];
    assert!(matches!(
        got,
        [Some(StoreError::Unavailable), Some(StoreError::Unavailable)]
    ));
    assert_eq!(store.calls(call), 2);
}

#[rstest]
#[case::none(0, [false, false, false])]
#[case::one(1, [true, false, false])]
#[case::two(2, [true, true, false])]
#[tokio::test]
async fn fail_next(#[case] count: u32, #[case] want: [bool; 3]) {
    let store = ScriptedStore::new();
    store.fail_next(StoreCall::Version, count, StoreError::Timeout);
    let mut got = [false; 3];
    for failed in &mut got {
        *failed = made(&store, StoreCall::Version).await.is_some();
    }
    assert_eq!(got, want);
}

/// The answers for `ann` in the sets `s` and `t`.
async fn flags_of(store: &ScriptedStore) -> String {
    let commands = ["s", "t"].map(|key| Command::Members {
        key: key.to_owned(),
        ids: vec!["ann".to_owned()],
    });
    let replies = store.round_trip(&commands).await.map(|replies| {
        replies
            .into_iter()
            .map(|reply| match reply {
                Ok(Reply::Flags(flags)) => format!("{flags:?}"),
                Ok(Reply::Exists(exists)) => format!("exists {exists}"),
                Err(error) => format!("{error:?}"),
            })
            .collect::<Vec<_>>()
            .join(" ")
    });
    replies.unwrap_or_else(|error| format!("call {error:?}"))
}

#[rstest]
#[case::no_fault(None, "[true] [false]")]
#[case::one_key(Some("t"), "[true] Timeout")]
#[case::the_other_key(Some("s"), "Timeout [false]")]
#[tokio::test]
async fn fail_key(#[case] failing: Option<&str>, #[case] want: &str) {
    let store = ScriptedStore::new();
    store.data().put_set("s", &["ann"]);
    if let Some(key) = failing {
        store.fail_key(key, StoreError::Timeout);
        assert!(store.members(key).await.is_err());
        assert!(store.version(key).await.is_err());
    }
    assert_eq!(flags_of(&store).await, want);
}

#[rstest]
#[case::a_fault_of_the_call(false)]
#[case::a_fault_of_the_key(true)]
#[tokio::test]
async fn recover(#[case] of_key: bool) {
    let store = ScriptedStore::new();
    if of_key {
        store.fail_key("k", StoreError::Timeout);
    } else {
        store.fail(StoreCall::Members, StoreError::Timeout);
    }
    let before = made(&store, StoreCall::Members).await.is_some();
    store.recover();
    let after = made(&store, StoreCall::Members).await.is_some();
    assert_eq!((before, after), (true, false));
}

#[rstest]
#[case::one_by_one(false)]
#[case::all(true)]
#[tokio::test]
async fn hold(#[case] all: bool) {
    let store = Arc::new(ScriptedStore::new());
    store.data().put_set("k", &["ann"]);
    let hold = store.hold(StoreCall::Members);
    let asked = Arc::clone(&store);
    let call = tokio::spawn(async move { asked.members("k").await });
    assert!(hold.arrived(1).await);
    assert!(!call.is_finished());
    if all {
        hold.release_all();
    } else {
        hold.release(1);
    }
    let got = within_test_timeout("the released call", call)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(got, Ok(Some(members)) if members == std::iter::once(&"ann").collect::<Members>())
    );
}

/// The guard of the test ends the wait for a call that is never let go; the clock is paused.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_held_call_never_released_ends_under_the_guard() {
    let store = ScriptedStore::new();
    let _hold = store.hold(StoreCall::RoundTrip);
    let got = within(Duration::from_secs(1), "a held call", store.round_trip(&[])).await;
    assert!(got.is_err());
}

#[rstest]
#[case::round_trip(StoreCall::RoundTrip, [1, 0, 0, 0])]
#[case::members(StoreCall::Members, [0, 1, 0, 0])]
#[case::metadata(StoreCall::Metadata, [0, 0, 1, 0])]
#[case::version(StoreCall::Version, [0, 0, 0, 1])]
#[tokio::test]
async fn calls(#[case] call: StoreCall, #[case] want: [u64; 4]) {
    let store = ScriptedStore::new();
    made(&store, call).await;
    let got = [
        StoreCall::RoundTrip,
        StoreCall::Members,
        StoreCall::Metadata,
        StoreCall::Version,
    ]
    .map(|kind| store.calls(kind));
    assert_eq!(got, want);
}

#[rstest]
#[tokio::test]
async fn data() {
    let store = ScriptedStore::new();
    store.data().put_meta("m", MetaRead::Failed);
    store.data().put_version("v", "3");
    let meta = store.metadata(&["m".to_owned()]).await.unwrap();
    assert!(matches!(meta.as_slice(), [MetaRead::Failed]));
    assert_eq!(store.version("v").await.unwrap().as_deref(), Some("3"));
}
