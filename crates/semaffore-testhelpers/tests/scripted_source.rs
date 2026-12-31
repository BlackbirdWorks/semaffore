//! The scripted flag source: one table for each public function.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{Source, SourceError};
use semaffore_testhelpers::{ScriptedSource, conformance, within, within_test_timeout};

fn source() -> ScriptedSource {
    ScriptedSource::new([("a/1", "one"), ("b/2", "two")])
}

/// The keys listed under `prefix`, or the failure.
async fn keys(source: &ScriptedSource, prefix: &str) -> Result<Vec<String>, SourceError> {
    let found = source.list(prefix).await?;
    Ok(found.into_iter().map(|object| object.key).collect())
}

async fn text(source: &ScriptedSource, key: &str) -> Result<Vec<u8>, SourceError> {
    source.read(key).await.map(|object| object.body)
}

#[rstest]
#[tokio::test]
async fn new() {
    conformance::source(&ScriptedSource::new(conformance::SOURCE_OBJECTS)).await;
}

#[rstest]
#[case::a_new_file("c/3", &["a/1", "b/2", "c/3"])]
#[case::a_file_written_again("a/1", &["a/1", "b/2"])]
#[tokio::test]
async fn put(#[case] key: &str, #[case] want: &[&str]) {
    let source = source();
    source.put(key, "new");
    assert_eq!(keys(&source, "").await.unwrap(), want);
    assert_eq!(text(&source, key).await, Ok(b"new".to_vec()));
}

#[rstest]
#[tokio::test]
async fn remove() {
    let source = source();
    source.remove("a/1");
    assert_eq!(keys(&source, "").await, Ok(vec!["b/2".to_owned()]));
    assert_eq!(text(&source, "a/1").await, Err(SourceError::NotFound));
}

#[rstest]
#[case::the_failing_prefix("a/", Err(SourceError::Denied))]
#[case::another_prefix("b/", Ok(vec!["b/2".to_owned()]))]
#[tokio::test]
async fn fail_list(#[case] prefix: &str, #[case] want: Result<Vec<String>, SourceError>) {
    let source = source();
    source.fail_list("a/", SourceError::Denied);
    assert_eq!(keys(&source, prefix).await, want);
}

#[rstest]
#[case::one_prefix("a/")]
#[case::another("b/")]
#[tokio::test]
async fn fail_lists(#[case] prefix: &str) {
    let source = source();
    source.fail_lists(SourceError::Throttled);
    assert_eq!(keys(&source, prefix).await, Err(SourceError::Throttled));
}

#[rstest]
#[case::none(0, [None, None])]
#[case::one(1, [Some(SourceError::Throttled), None])]
#[tokio::test]
async fn fail_next_lists(#[case] count: u32, #[case] want: [Option<SourceError>; 2]) {
    let source = source();
    source.fail_next_lists(count, SourceError::Throttled);
    let got = [keys(&source, "").await.err(), keys(&source, "").await.err()];
    assert_eq!(got, want);
}

#[rstest]
#[case::the_failing_key("a/1", Err(SourceError::NotStarted))]
#[case::another_key("b/2", Ok(b"two".to_vec()))]
#[tokio::test]
async fn fail_read(#[case] key: &str, #[case] want: Result<Vec<u8>, SourceError>) {
    let source = source();
    source.fail_read("a/1", SourceError::NotStarted);
    assert_eq!(text(&source, key).await, want);
}

#[rstest]
#[tokio::test]
async fn recover() {
    let source = source();
    source.fail_lists(SourceError::Denied);
    source.fail_read("a/1", SourceError::Denied);
    source.recover();
    assert!(keys(&source, "").await.is_ok());
    assert_eq!(text(&source, "a/1").await, Ok(b"one".to_vec()));
}

#[rstest]
#[case::one_by_one(false)]
#[case::all(true)]
#[tokio::test]
async fn hold_lists(#[case] all: bool) {
    let source = Arc::new(source());
    let hold = source.hold_lists();
    let asked = Arc::clone(&source);
    let call = tokio::spawn(async move { keys(&asked, "a/").await });
    assert!(hold.arrived(1).await);
    assert!(!call.is_finished());
    if all {
        hold.release_all();
    } else {
        hold.release(1);
    }
    let got = within_test_timeout("the released listing", call).await;
    assert_eq!(got.unwrap().unwrap(), Ok(vec!["a/1".to_owned()]));
}

/// The guard of the test ends the wait for a listing that is never let go; the clock is paused.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_held_listing_never_released_ends_under_the_guard() {
    let source = source();
    let _hold = source.hold_lists();
    let got = within(Duration::from_secs(1), "a held listing", source.list("")).await;
    assert!(got.is_err());
}

#[rstest]
#[case::as_many_as_made(2, Some(true))]
#[case::one_more_than_made(3, None)]
#[tokio::test]
async fn listed(#[case] count: u32, #[case] want: Option<bool>) {
    let source = source();
    let _ = (keys(&source, "").await, keys(&source, "").await);
    let got = within(
        Duration::from_millis(100),
        "the listings",
        source.listed(count),
    );
    assert_eq!(got.await.ok(), want);
}

#[rstest]
#[case::listings(2, 0)]
#[case::reads(0, 3)]
#[tokio::test]
async fn lists_and_reads(#[case] lists: u64, #[case] reads: u64) {
    let source = source();
    for _ in 0..lists {
        let _ = keys(&source, "").await;
    }
    for _ in 0..reads {
        let _ = text(&source, "a/1").await;
    }
    assert_eq!((source.lists(), source.reads()), (lists, reads));
}

#[rstest]
#[tokio::test]
async fn read_keys() {
    let source = source();
    for key in ["b/2", "none", "b/2"] {
        let _ = text(&source, key).await;
    }
    assert_eq!(
        source.read_keys().into_iter().collect::<Vec<_>>(),
        ["b/2", "none"]
    );
}
