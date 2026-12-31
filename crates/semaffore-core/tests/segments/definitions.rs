//! What a `Segments` is made of: the definitions added by hand, the bounds and states set on it, and what it tells of
//! them.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{MissingKey, SegmentOnError};
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, FileId, Normalize, Prefetched, Segments, SnapshotSpec,
    SnapshotVersion, Store, Trace, Waiter, connection_counts,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore, SwitchStore};

fn empty() -> Segments {
    Segments::new(Arc::new(ManualTicker::default()), 8)
}

fn snapshot(connection: &str) -> SnapshotSpec {
    SnapshotSpec {
        connection: connection.to_owned(),
        key: "set".to_owned(),
        missing: MissingKey::NotMember,
        on_error: SegmentOnError::NotMember,
        normalize: Normalize::None,
        version: SnapshotVersion::Always,
        meta_key: None,
        interval: Duration::from_secs(5),
    }
}

/// One segment of each kind: static `s`, rejected `r` on `x`, lookup `l` on `v`, snapshot `n` on `w`.
fn one_of_each() -> Segments {
    let mut segments = empty();
    segments.add_static("s", ["u".to_owned()]);
    segments.add_rejected("r", "x");
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments.add_snapshot("n", snapshot("w"));
    segments
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got: Prefetched = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    got.state(name, Some(&serde_json::json!(id)))
}

// `max_id`: 0 is the default of 512 bytes. `length`: of the id asked, which the set of the lookup segment holds.
#[rstest]
#[case::within_the_limit(4, 4, Member)]
#[case::over_the_limit(4, 5, NotMember)]
#[case::the_default_limit(0, 512, Member)]
#[case::over_the_default_limit(0, 513, NotMember)]
#[tokio::test]
async fn new(#[case] max_id: usize, #[case] length: usize, #[case] want: SegmentState) {
    let id = "a".repeat(length);
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &[&id]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), max_id);
    segments.add_store("v", store);
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    assert_eq!(ask(&segments, "l", &id).await, want);
}

/// A timer whose every wait is over at once.
struct Over;

impl Waiter for Over {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

// A refresh of a set that the store never answers ends when the waiter says so.
#[rstest]
#[tokio::test]
async fn set_waiter() {
    let store = Arc::new(MemoryStore::new());
    store.hang();
    let mut segments = empty();
    segments.set_waiter(Arc::new(Over));
    segments.add_store("w", Arc::<MemoryStore>::clone(&store) as Arc<dyn Store>);
    segments.add_snapshot("n", snapshot("w"));
    let failed =
        tokio::time::timeout(semaffore_testhelpers::test_timeout(), segments.refresh()).await;
    assert_eq!(failed, Ok(1));
}

#[rstest]
#[case::a_member("u", Member)]
#[case::another_id("w", NotMember)]
#[tokio::test]
async fn add_static(#[case] id: &str, #[case] want: SegmentState) {
    assert_eq!(ask(&one_of_each(), "s", id).await, want);
}

#[rstest]
#[case::static_segment("s", true)]
#[case::rejected("r", true)]
#[case::lookup("l", true)]
#[case::snapshot("n", true)]
#[case::nobody("z", false)]
fn defines(#[case] name: &str, #[case] want: bool) {
    assert_eq!(one_of_each().defines(name), want);
}

// `want`: static, dynamic (the rejected with them), rejected.
#[rstest]
#[case::nothing(empty(), (0, 0, 0))]
#[case::one_of_each(one_of_each(), (1, 3, 1))]
fn counts(#[case] segments: Segments, #[case] want: (usize, usize, usize)) {
    assert_eq!(segments.counts(), want);
}

#[rstest]
#[case::nothing(empty(), &[])]
#[case::one_of_each(one_of_each(), &[("r", "x")])]
fn rejected(#[case] segments: Segments, #[case] want: &[(&str, &str)]) {
    assert_eq!(segments.rejected().collect::<Vec<_>>(), want);
}

#[rstest]
fn add_rejected() {
    let mut segments = empty();
    segments.add_rejected("r", "x");
    segments.add_rejected("r", "y");
    assert_eq!(segments.rejected().collect::<Vec<_>>(), [("r", "y")]);
}

// The lookups come first; a static and a rejected segment have no connection that serves them.
#[rstest]
#[case::nothing(empty(), &[])]
#[case::one_of_each(one_of_each(), &["v", "w"])]
fn connections(#[case] segments: Segments, #[case] want: &[&str]) {
    assert_eq!(segments.connections().collect::<Vec<_>>(), want);
}

#[rstest]
#[case::the_store_holds_the_id("alice", Member)]
#[case::the_store_does_not("bob", NotMember)]
#[tokio::test]
async fn add_lookup(#[case] id: &str, #[case] want: SegmentState) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    let mut segments = empty();
    segments.add_store("v", store);
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    assert_eq!(ask(&segments, "l", id).await, want);
}

#[rstest]
#[case::the_store_holds_the_id("alice", Member)]
#[case::the_store_does_not("bob", NotMember)]
#[tokio::test]
async fn add_snapshot(#[case] id: &str, #[case] want: SegmentState) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    let mut segments = empty();
    segments.add_store("w", store);
    segments.add_snapshot("n", snapshot("w"));
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(ask(&segments, "n", id).await, want);
}

// The lookups of segments given the same states are counted for one connection.
#[rstest]
#[case::its_own(false, 1)]
#[case::shared(true, 2)]
#[tokio::test]
async fn set_states(#[case] share: bool, #[case] want: u64) {
    let states = ConnStates::default();
    let made = || {
        let mut segments = empty();
        segments.add_store("v", Arc::new(SwitchStore::answering()));
        segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
        if share {
            segments.set_states(states.clone());
        }
        Arc::new(segments)
    };
    let (first, second) = (made(), made());
    ask(&first, "l", "u").await;
    ask(&second, "l", "u").await;
    assert_eq!(connection_counts([&second])["v"].lookups, want);
}

// A segment added after the bound is set has its breaker settings; one added before keeps the default.
#[rstest]
#[case::set_first(true, false)]
#[case::added_first(false, true)]
fn set_call_bound(#[case] first: bool, #[case] has_breaker: bool) {
    let mut segments = empty();
    let call = CallBound::default().with_breaker(None);
    let spec = semaffore_testhelpers::lookup_spec("set".to_owned());
    if first {
        segments.set_call_bound(call);
        segments.add_lookup("l", spec);
    } else {
        segments.add_lookup("l", spec);
        segments.set_call_bound(call);
    }
    let mut bindings = semaffore_core::Bindings::default();
    bindings.add(&segments);
    assert_eq!(bindings.lookups()[0].breaker.is_some(), has_breaker);
}

// `second`: the segments of a second file, `v/two.yaml`, after `v/one.yaml`, which defines `s`.
#[rstest]
#[case::no_name_twice("t", &[])]
#[case::a_name_twice("s", &[("s", "v/one.yaml", "v/two.yaml")])]
fn conflicts(#[case] second: &str, #[case] want: &[(&str, &str, &str)]) {
    let file = |key: &str, name: &str| {
        let body = semaffore_testhelpers::segments_file(&format!(
            "segments:\n  - {{name: {name}, members: [u]}}\n"
        ));
        let document = semaffore_testhelpers::segments_document(&body).unwrap();
        (FileId::new("v", key, body.as_bytes()), Arc::new(document))
    };
    let files = [file("one.yaml", "s"), file("two.yaml", second)];
    let setup = semaffore_testhelpers::segment_setup();
    let definitions: Vec<_> = files
        .iter()
        .flat_map(|(_, document)| document.segments.clone())
        .collect();
    let segments = setup.build(&definitions).checked_by_object(&setup, &files);
    let told: Vec<_> = segments
        .conflicts()
        .iter()
        .map(|c| (c.name.as_str(), c.kept.as_str(), c.skipped.as_str()))
        .collect();
    assert_eq!(told, want);
}
