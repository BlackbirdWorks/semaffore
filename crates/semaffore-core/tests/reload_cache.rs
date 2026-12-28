//! A reload of a segments file keeps the cached answers and the held set of a lookup segment whose definition did not
//! change (semaphore `resolver.PrepareReconfigure`: the whole state object is kept), and starts a changed one empty.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{
    BreakerTuning, CallBound, ConnStates, FileId, SegmentSetup, Segments, Store, TimerWaiter, Trace,
};
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore, refresh_held};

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
