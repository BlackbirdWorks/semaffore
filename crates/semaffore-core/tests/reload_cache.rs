//! A reload of a segments file keeps the cached answers and the held set of a lookup segment whose definition did not
//! change (semaphore `resolver.PrepareReconfigure`: the whole state object is kept), and starts a changed one empty.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{
    Bindings, BreakerTuning, CallBound, ConnStates, FileId, MetaRead, SegmentSetup, Segments,
    Store, TimerWaiter, Trace,
};
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore, announced, refresh_held};

struct Rig {
    clock: Arc<ManualTicker>,
    store: Arc<MemoryStore>,
    setup: SegmentSetup,
}

impl Rig {
    fn new() -> Self {
        let clock = Arc::new(ManualTicker::default());
        let store = Arc::new(MemoryStore::new());
        store.put_set("semaphore:segment:{beta}", &["alice"]);
        let dynamic: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let breaker = BreakerTuning::new(Some(1), Some(Duration::from_secs(3600)));
        let setup = SegmentSetup {
            stores: BTreeMap::from([("c".to_owned(), dynamic)]),
            prefixes: BTreeMap::new(),
            clock: Arc::<ManualTicker>::clone(&clock),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
            states: ConnStates::default(),
            call: CallBound::new(None, Arc::new(TimerWaiter)).with_breaker(Some(breaker)),
        };
        Self {
            clock,
            store,
            setup,
        }
    }

    /// The segments of a file `beta.yaml` after a file `other.yaml` that defines `beta` itself, so no flag set
    /// holds the `beta` of the second file.
    fn load_shadowed(&self, gamma: &str) -> Result<Segments, semaffore_config::ConfigError> {
        let bodies = [
            (
                "other.yaml",
                "segments:\n  - {name: beta, connection: c, mode: lookup, key: other}\n".to_owned(),
            ),
            (
                "beta.yaml",
                format!(
                    "segments:\n  - {{name: beta, connection: c, mode: lookup}}\n  \
                     - {{name: gamma, connection: c, mode: lookup{gamma}}}\n"
                ),
            ),
        ];
        let mut files = Vec::new();
        let mut definitions = Vec::new();
        for (key, body) in bodies {
            let body = semaffore_testhelpers::segments_file(&body);
            let file = Arc::new(semaffore_testhelpers::segments_document(&body)?);
            definitions.extend(file.segments.iter().cloned());
            files.push((FileId::new("audiences", key, body.as_bytes()), file));
        }
        Ok(self
            .setup
            .build(&definitions)
            .checked_by_object(&self.setup, &files))
    }

    /// The segments of one file with the lookup segments `beta` and `gamma`, each with its settings.
    fn load(&self, beta: &str, gamma: &str) -> Result<Segments, semaffore_config::ConfigError> {
        let body = semaffore_testhelpers::segments_file(&format!(
            "segments:\n  - {{name: beta, connection: c, mode: lookup{beta}}}\n  \
             - {{name: gamma, connection: c, mode: lookup{gamma}}}\n"
        ));
        let file = Arc::new(semaffore_testhelpers::segments_document(&body)?);
        let files = [(
            FileId::new("audiences", "beta.yaml", body.as_bytes()),
            Arc::clone(&file),
        )];
        Ok(self
            .setup
            .build(&file.segments)
            .checked_by_object(&self.setup, &files))
    }
}

async fn ask(segments: &Segments, id: &str) -> SegmentState {
    let got = segments
        .prefetch_traced(&[("beta", id)], &Trace::off())
        .await;
    semaffore_rules::SegmentLookup::state(
        &got,
        "beta",
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

#[tokio::test]
async fn a_reload_keeps_the_answers_of_an_unchanged_definition_only() {
    // (row, settings of `beta` before, after, settings of `gamma` after, what the cached member answers)
    let rows = [
        (
            "another segment changes",
            "",
            "",
            ", missingKey: unknown",
            Member,
        ),
        (
            "a default written out",
            "",
            ", missingKey: notMember, layout: set",
            "",
            Member,
        ),
        (
            "only the breaker block changes",
            "",
            ", breaker: {failures: 1}",
            "",
            Member,
        ),
        (
            "the cache settings change",
            "",
            ", lru: {ttl: 30s}",
            "",
            NotMember,
        ),
        ("the key changes", "", ", key: other", "", NotMember),
    ];
    for (name, before, after, gamma, want) in rows {
        let rig = Rig::new();
        let first = rig.load(before, "").unwrap();
        assert_eq!(ask(&first, "alice").await, Member, "{name}: cached");
        rig.store.set_down(true);
        // opens the breaker of `beta`
        assert_eq!(ask(&first, "bob").await, NotMember, "{name}");
        // the earlier segments are still served while the new file is loaded
        let second = rig.load(after, gamma).unwrap();
        assert_eq!(ask(&second, "alice").await, want, "{name}");
        assert_eq!(
            ask(&first, "alice").await,
            Member,
            "{name}: the earlier one"
        );
    }
}

#[tokio::test]
async fn a_held_set_is_carried_over_and_read_once_for_both_contents() {
    let rig = Rig::new();
    let first = rig.load("", "").unwrap();
    assert_eq!(refresh_held(&first, None).await, 0);
    let second = rig.load("", ", missingKey: unknown").unwrap();
    let calls = rig.store.calls();
    assert_eq!(ask(&second, "alice").await, Member);
    assert_eq!(ask(&second, "bob").await, NotMember);
    assert_eq!(rig.store.calls(), calls, "answered by the held set");

    // one read of `beta` when it is due again, whoever steps the holder first
    let reads = rig.store.set_reads();
    rig.clock.advance(Duration::from_secs(5));
    assert_eq!(refresh_held(&first, None).await, 0);
    let after_first = rig.store.set_reads();
    assert_eq!(refresh_held(&second, None).await, 0);
    assert!(after_first > reads);
    // the store holds no set of `gamma`, so only `beta` counts: it is not read again for the new content
    assert_eq!(rig.store.set_reads(), after_first);

    // the earlier content is dropped: the answers stay
    drop(first);
    rig.store.set_down(true);
    let third = rig
        .load(", onError: member", ", missingKey: unknown")
        .unwrap();
    assert_eq!(ask(&third, "alice").await, Member);
    assert_eq!(ask(&second, "alice").await, Member);
}

const META: &str = "semaphore:segment:{beta}:meta";

/// The store calls of one lookup of `alice` in each content, both out at once.
async fn calls_of_two(rig: &Rig, first: &Segments, second: &Segments) -> u64 {
    let before = rig.store.calls();
    // one thread: the call of the first is still out when the second asks
    let (one, two) = tokio::join!(ask(first, "alice"), ask(second, "alice"));
    assert_eq!((one, two), (Member, Member));
    rig.store.calls().saturating_sub(before)
}

#[tokio::test]
async fn the_format_of_the_new_content_stands_after_a_reload() {
    // (row, what the writer recorded before the reload, after it, the answer for a member then)
    let rows = [
        (
            "not read, then fixed",
            MetaRead::Unsupported(Some(2), false),
            announced(1),
            Member,
        ),
        (
            "read, then not",
            announced(1),
            MetaRead::Unsupported(Some(2), false),
            NotMember,
        ),
    ];
    for (name, before, after, want) in rows {
        let rig = Rig::new();
        rig.store.put_meta(META, before);
        let first = rig.load("", "").unwrap();
        first.follow_meta().await;
        ask(&first, "alice").await;
        // the earlier content reads no more; the first read of the new one is what tells the change
        rig.store.put_meta(META, after);
        let second = rig.load("", ", missingKey: unknown").unwrap();
        second.follow_meta().await;
        assert_eq!(ask(&second, "alice").await, want, "{name}");
        assert_eq!(ask(&first, "alice").await, want, "{name}: the earlier one");
    }
}

#[tokio::test]
async fn a_content_that_does_not_read_a_segment_leaves_its_followed_version() {
    let rig = Rig::new();
    rig.store.put_meta(META, announced(1));
    let first = rig.load("", "").unwrap();
    first.follow_meta().await;
    assert_eq!(ask(&first, "alice").await, Member);
    let second = rig.load_shadowed(", missingKey: unknown").unwrap();
    second.follow_meta().await;
    rig.store.set_down(true);
    assert_eq!(ask(&first, "alice").await, Member, "still cached");
}

#[tokio::test]
async fn a_call_is_shared_only_between_contents_that_share_the_breaker() {
    // (row, settings of `beta` in the new content, store calls for one id asked of both at once)
    let rows = [
        ("the same breaker", "", 1),
        ("another breaker", ", breaker: {enabled: false}", 2),
    ];
    for (name, after, want) in rows {
        let rig = Rig::new();
        let first = rig.load("", "").unwrap();
        let second = rig.load(after, ", missingKey: unknown").unwrap();
        assert_eq!(calls_of_two(&rig, &first, &second).await, want, "{name}");
    }
}

#[tokio::test]
async fn info_lists_a_shared_cache_once_for_each_breaker() {
    // (row, settings of `beta` in the new content, rows of `beta`)
    let rows = [
        ("the same breaker", "", 1),
        ("another breaker", ", breaker: {enabled: false}", 2),
    ];
    for (name, after, want) in rows {
        let rig = Rig::new();
        let first = rig.load("", "").unwrap();
        let second = rig.load(after, ", missingKey: unknown").unwrap();
        let mut bindings = Bindings::default();
        bindings.add(&first);
        bindings.add(&second);
        let listed = bindings.lookups().iter().filter(|s| s.name == "beta");
        assert_eq!(listed.count(), want, "{name}");
    }
}

/// The key of `beta` when its definition names none.
const BETA: &str = "semaphore:segment:{beta}";
/// A fixed version: the set is loaded without a read of the metadata.
const SNAPSHOT: &str = "snapshot, version: {value: \"1\"}";

/// semaphore #857: what a flag set keeps serving asks the keys of its own content, also after the file changed them for
/// the others, and after the definition was removed.
#[tokio::test]
async fn an_earlier_content_keeps_its_own_key_after_the_file_changes() {
    let gamma = "  - {name: gamma, connection: c, mode: lookup}\n";
    let rows = [
        ("lookup, the key changes", "lookup", Some("other")),
        ("snapshot, the key changes", SNAPSHOT, Some("other")),
        ("lookup, the definition is removed", "lookup", None),
        ("snapshot, the definition is removed", SNAPSHOT, None),
    ];
    for (name, mode, later) in rows {
        let rig = Rig::new();
        rig.store.put_set(BETA, &["alice", "bob"]);
        rig.store.put_set("other", &["cyd"]);
        let load = |beta: String| {
            let body = semaffore_testhelpers::segments_file(&format!("segments:\n{beta}{gamma}"));
            let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
            let files = [(
                FileId::new("audiences", "beta.yaml", body.as_bytes()),
                Arc::clone(&file),
            )];
            rig.setup
                .build(&file.segments)
                .checked_by_object(&rig.setup, &files)
        };
        let beta = format!("  - {{name: beta, connection: c, mode: {mode}");
        let first = load(format!("{beta}}}\n"));
        assert_eq!(first.refresh().await, 0, "{name}");
        let second = load(later.map_or_else(String::new, |key| format!("{beta}, key: {key}}}\n")));
        assert_eq!(second.refresh().await, 0, "{name}");
        if later.is_some() {
            assert_eq!(ask(&second, "cyd").await, Member, "{name}: the new key");
            assert_eq!(ask(&second, "bob").await, NotMember, "{name}: the new key");
        }
        // neither id was asked before: no cached answer stands in for the key
        assert_eq!(ask(&first, "bob").await, Member, "{name}: the own key");
        assert_eq!(ask(&first, "cyd").await, NotMember, "{name}: the own key");
    }
}
