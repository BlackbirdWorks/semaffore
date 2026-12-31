//! The scripted segment store: one table for each public function.

use std::sync::Arc;
use std::task::{Context, Waker};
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
#[case::none(0, [None, None, None])]
#[case::one(1, [Some(StoreError::Timeout), None, None])]
#[case::two(2, [Some(StoreError::Timeout), Some(StoreError::Timeout), None])]
#[tokio::test]
async fn fail_next(#[case] count: u32, #[case] want: [Option<StoreError>; 3]) {
    let store = ScriptedStore::new();
    store.fail_next(StoreCall::Version, count, StoreError::Timeout);
    let mut got = [None, None, None];
    for failed in &mut got {
        *failed = made(&store, StoreCall::Version).await;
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
        assert_eq!(store.members(key).await.err(), Some(StoreError::Timeout));
        assert_eq!(store.version(key).await.err(), Some(StoreError::Timeout));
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
    let before = made(&store, StoreCall::Members).await;
    store.recover();
    let after = made(&store, StoreCall::Members).await;
    assert_eq!((before, after), (Some(StoreError::Timeout), None));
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

/// Calls made at the same time on several threads are all counted.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_made_at_the_same_time_are_all_counted() {
    let store = Arc::new(ScriptedStore::new());
    let tasks: Vec<_> = (0..64)
        .map(|_| {
            let asked = Arc::clone(&store);
            tokio::spawn(async move {
                for _ in 0..500 {
                    made(&asked, StoreCall::Metadata).await;
                }
            })
        })
        .collect();
    for task in tasks {
        within_test_timeout("the calls of a task", task)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(store.calls(StoreCall::Metadata), 32_000);
}

/// A call of a kind that is not held, or whose hold was let go before it arrived, as a row sets it up.
#[rstest]
#[case::no_hold(None, false)]
#[case::a_hold_let_go_for_all(Some(true), true)]
#[case::a_hold_with_a_call_let_go_before(Some(false), true)]
#[tokio::test]
async fn answers_at_once(#[case] let_go: Option<bool>, #[case] want: bool) {
    let store = ScriptedStore::new();
    if let Some(all) = let_go {
        let hold = store.hold(StoreCall::RoundTrip);
        if all {
            hold.release_all();
        } else {
            hold.release(1);
        }
    }
    let mut call = store.round_trip(&[]);
    let first = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert_eq!(first.is_ready(), want);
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

/// What one call of the kind answers, as text.
async fn said(store: &ScriptedStore, call: StoreCall) -> String {
    let keys = ["k".to_owned()];
    let asked = [Command::Exists {
        key: "k".to_owned(),
    }];
    match call {
        StoreCall::RoundTrip => format!("{:?}", store.round_trip(&asked).await),
        StoreCall::Members => format!("{:?}", store.members("k").await),
        StoreCall::Metadata => format!("{:?}", store.metadata(&keys).await),
        StoreCall::Version => format!("{:?}", store.version("k").await),
    }
}

/// The held answer is what the data said when the call was made; the next call is not held and sees the change.
#[rstest]
#[case::round_trip(
    StoreCall::RoundTrip,
    "Ok([Ok(Exists(false))])",
    "Ok([Ok(Exists(true))])"
)]
#[case::members(StoreCall::Members, "Ok(None)", "Ok(Some(Members { len: 1, .. }))")]
#[case::metadata(StoreCall::Metadata, "Ok([Absent])", "Ok([Denied])")]
#[case::version(StoreCall::Version, "Ok(None)", "Ok(Some(\"2\"))")]
#[tokio::test]
async fn hold_next_answer(#[case] call: StoreCall, #[case] before: &str, #[case] after: &str) {
    let store = Arc::new(ScriptedStore::new());
    let hold = store.hold_next_answer(call);
    let asked = Arc::clone(&store);
    let early = tokio::spawn(async move { said(&asked, call).await });
    assert!(hold.arrived(1).await);
    store.data().put_set("k", &["ann"]);
    store.data().put_meta("k", MetaRead::Denied);
    store.data().put_version("k", "2");
    let later = within_test_timeout("the later call", said(&store, call))
        .await
        .unwrap();
    hold.release(1);
    let early = within_test_timeout("the held call", early)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((early.as_str(), later.as_str()), (before, after));
}

#[rstest]
#[case::the_count_of_the_data(None, Ok(Some(2)))]
#[case::the_fault_of_the_key(Some(StoreError::Timeout), Err(StoreError::Timeout))]
#[tokio::test]
async fn size(#[case] fault: Option<StoreError>, #[case] want: Result<Option<usize>, StoreError>) {
    let store = ScriptedStore::new();
    store.data().put_set("k", &["ann", "bob"]);
    if let Some(fault) = fault {
        store.fail_key("k", fault);
    }
    assert_eq!(store.size("k").await, want);
}
