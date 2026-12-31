//! The publication of snapshots. Keys are made at run time and never told.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    ChangeFeed, Due, FlagSetState, InlineLimits, Publications, Registry, RetainCounters,
    SegmentSetup, Segments, SegmentsHandle, SetCounters, Snapshot, Status, Store, Transport,
    default_key,
};
use semaffore_eval::{Queries, RuleFailure};
use semaffore_testhelpers::{
    MemoryStore, flag_set, segment_setup, segments_document, segments_file, snapshot_of, watch_pass,
};

fn key(word: &str) -> ApiKey {
    ApiKey::from(["plain", word].join(" "))
}

fn set(name: &str, value: u8) -> FlagSetState {
    let yaml = format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n");
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    flag_set(
        name.to_owned(),
        vec![key("word")],
        (flags, queries),
        value.to_string(),
        Arc::default(),
    )
}

fn snapshot(value: u8) -> Snapshot {
    snapshot_of(vec![set("one", value)])
}

/// A flag set name and its flag keys, as asked of the ledger.
type Asked = (String, Vec<String>);

/// A second [`RetainCounters`]: it keeps what it was asked for.
#[derive(Debug, Default)]
struct Retained(Mutex<Vec<Asked>>);

impl RetainCounters for Retained {
    fn retain(&self, set: &str, flags: &mut dyn Iterator<Item = &str>) -> Arc<SetCounters> {
        let names: Vec<String> = flags.map(str::to_owned).collect();
        let counters = SetCounters::new(set, names.iter().map(String::as_str), |_| Arc::default());
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((set.to_owned(), names));
        Arc::new(counters)
    }
}

#[rstest]
#[case::the_snapshot_served_is_counted_at_once(true)]
#[case::a_later_publication_is_counted(false)]
fn count_into(#[case] stored_first: bool) {
    let registry = Registry::default();
    let ledger = Arc::new(Retained::default());
    if stored_first {
        registry.store(snapshot(1));
    }
    registry.count_into(Arc::clone(&ledger));
    if !stored_first {
        registry.store(snapshot(1));
    }
    let asked = ledger.0.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(*asked, [("one".to_owned(), vec!["f".to_owned()])]);
}

/// Whether the key of `word` leads to a flag set.
fn routed(registry: &Registry) -> bool {
    registry.load().resolve(key("word").expose()).is_some()
}

#[rstest]
#[case::an_admin_key_wins("word", false)]
#[case::another_admin_key("other", true)]
fn guarded(#[case] admin: &str, #[case] want: bool) {
    let registry = Registry::guarded(vec![key(admin)], Arc::new(Status::new()));
    registry.store(snapshot(1));
    assert_eq!(routed(&registry), want);
}

#[rstest]
#[case::the_key_becomes_an_admin_key(&["word"], false, 2)]
#[case::another_one_does(&["other"], true, 2)]
#[case::the_same_keys_publish_nothing(&[], true, 1)]
fn set_admin_keys(#[case] admin: &[&str], #[case] want: bool, #[case] snapshots: u64) {
    let registry = Registry::default();
    registry.store(snapshot(1));
    registry.set_admin_keys(admin.iter().map(|word| key(word)).collect());
    assert_eq!(
        (routed(&registry), registry.publications().snapshots),
        (want, snapshots)
    );
}

#[rstest]
#[case::the_first(1)]
#[case::each_takes_its_place(3)]
fn store(#[case] times: u8) {
    let registry = Registry::default();
    for value in 1..=times {
        registry.store(snapshot(value));
    }
    let current = registry.load();
    let version = current.told_set("one").map(|set| set.version.clone());
    assert_eq!(
        (current.number(), version),
        (u64::from(times), Some(times.to_string()))
    );
}

#[rstest]
#[case::empty_at_first(false)]
#[case::the_published_one(true)]
fn load(#[case] stored: bool) {
    let registry = Registry::default();
    let before = registry.load();
    if stored {
        registry.store(snapshot(1));
    }
    assert_eq!(registry.load().told_set("one").is_some(), stored);
    assert!(before.told_set("one").is_none(), "a load does not move");
}

#[rstest]
#[case::nothing_published(false)]
#[case::the_published_one(true)]
fn peek(#[case] stored: bool) {
    let registry = Registry::default();
    if stored {
        registry.store(snapshot(1));
    }
    assert!(Arc::ptr_eq(&registry.peek(), &registry.load()));
}

#[rstest]
#[case::none(0)]
#[case::each_store_is_one(2)]
fn publications(#[case] stores: u64) {
    let registry = Registry::default();
    for _ in 0..stores {
        registry.store(snapshot(1));
    }
    let want = Publications {
        snapshots: stores,
        ..Publications::default()
    };
    assert_eq!(registry.publications(), want);
}

#[rstest]
#[case::not_before_a_store(false)]
#[case::of_a_store(true)]
fn watch_publications(#[case] stored: bool) -> Result<(), Box<dyn std::error::Error>> {
    let registry = Registry::default();
    let publications = registry.watch_publications();
    if stored {
        registry.store(snapshot(1));
    }
    assert_eq!(
        (publications.has_changed()?, *publications.borrow()),
        (stored, u64::from(stored))
    );
    Ok(())
}

#[rstest]
#[case::each_publication(1)]
#[case::the_last_count(2)]
#[tokio::test]
async fn subscribe(#[case] stores: u64) -> Result<(), Box<dyn std::error::Error>> {
    let registry = Registry::default();
    let mut publications = registry.subscribe();
    for _ in 0..stores {
        registry.store(snapshot(1));
    }
    semaffore_testhelpers::within_test_timeout("the change", publications.changed()).await??;
    assert_eq!(*publications.borrow(), stores);
    Ok(())
}

#[rstest]
#[case::a_change_is_told(2, 1)]
#[case::the_same_content_is_not(1, 0)]
fn tell_changes(#[case] next: u8, #[case] waiting: usize) {
    let (registry, feed) = (Registry::default(), Arc::new(ChangeFeed::new()));
    registry.store(snapshot(1));
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    let lane = feed.subscribe(Transport::Sse);
    registry.store(snapshot(next));
    assert_eq!(lane.waiting(), waiting);
}

#[rstest]
#[case::one_failure(1)]
#[case::each_is_counted_in_the_same_log(3)]
fn rule_failure_log(#[case] failures: u64) {
    let registry = Registry::default();
    for _ in 0..failures {
        let failure = RuleFailure {
            rule_index: 0,
            limit: false,
        };
        registry.rule_failure_log().note("one", "f", &[failure]);
    }
    assert_eq!(registry.rule_failure_log().stats().failures, failures);
}

#[rstest]
#[case::a_running_snapshot(1)]
#[case::an_empty_registry(0)]
fn follow_members(#[case] stores: u64) {
    let registry = Registry::default();
    for _ in 0..stores {
        registry.store(snapshot(1));
    }
    registry.follow_members(InlineLimits::default());
    assert_eq!(registry.publications().snapshots, stores.saturating_add(1));
}

fn shared(store: &Arc<MemoryStore>) -> Arc<dyn Store> {
    Arc::<MemoryStore>::clone(store)
}

/// A snapshot segment `sa` over `store`, read once with `alice` in it.
async fn snapshot_segment(
    store: &Arc<MemoryStore>,
) -> Result<Arc<Segments>, Box<dyn std::error::Error>> {
    let setup = SegmentSetup {
        stores: BTreeMap::from([("a".to_owned(), shared(store))]),
        ..segment_setup()
    };
    let yaml = "segments:\n  - {name: sa, connection: a, mode: snapshot, missingKey: notMember, \
                onError: unknown, version: {key: ver, interval: 1s}}\n";
    let document = segments_document(&segments_file(yaml))?;
    let segments = Arc::new(setup.build(&document.segments));
    put(store, "alice", "1");
    assert_eq!(segments.refresh().await, 0);
    Ok(segments)
}

/// The store holds `member` under `version`.
fn put(store: &MemoryStore, member: &str, version: &str) {
    store.put_set(&default_key("", "sa", Layout::Set), &[member]);
    store.put_version("ver", version);
}

/// A flag set whose one flag asks the segment `sa`.
fn set_over(segments: &Arc<Segments>) -> FlagSetState {
    let yaml = "f:\n  variations: {a: true, b: false}\n  targeting:\n    \
                - {query: 'targetingKey in segment(\"sa\")', variation: a}\n  \
                defaultRule: {variation: b}\n";
    let flags = semaffore_testhelpers::flags(yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(name, flag)| (name.clone(), queries.segment_terms(flag)))
        .collect();
    flag_set(
        "one".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(segments))))
}

#[rstest]
#[case::not_following(false, true, false)]
#[case::following_with_the_same_members(true, false, false)]
#[case::following_after_the_members_were_read_again(true, true, true)]
#[tokio::test]
async fn retell_members(
    #[case] following: bool,
    #[case] read_again: bool,
    #[case] want: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::new());
    let segments = snapshot_segment(&store).await?;
    let registry = Registry::default();
    registry.store(snapshot_of(vec![set_over(&segments)]));
    if following {
        registry.follow_members(InlineLimits::default());
    }
    if read_again {
        put(&store, "bob", "2");
        let _ = segments.watch_due("a", Duration::ZERO, &mut |_| Duration::ZERO);
        assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);
    }
    let before = registry.publications().snapshots;
    assert_eq!(registry.retell_members(), want);
    assert_eq!(
        registry.publications().snapshots,
        before.saturating_add(u64::from(want))
    );
    Ok(())
}
