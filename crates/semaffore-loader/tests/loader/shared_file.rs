//! A flag file that two entries of a flag set file name, when the listing of the first fails (semaphore `polling`:
//! `locate` takes the marker of a key from any listing of the pass that covers it, `resolveLoc` makes a prefix that
//! cannot be listed a problem of the whole flag set file).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{BulkEvaluation, Child, Registry, SetSource, Source, SourceError, Status};
use semaffore_eval::Context;
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{FixedClock, ScriptedSource, Steps};

const KEY_THEN_PREFIX: &str = "  - {key: flags/a.yaml}\n  - {prefix: flags/}\n";
const PREFIX_THEN_KEY: &str = "  - {prefix: flags/}\n  - {key: flags/a.yaml}\n";

fn flag(variation: &str) -> String {
    format!("f:\n  variations: {{{variation}: true}}\n  defaultRule: {{variation: {variation}}}\n")
}

/// The variation that the flag set `t` answers.
async fn variation(registry: &Registry) -> String {
    let snapshot = registry.load();
    let state = snapshot.told_set("t").unwrap();
    let wanted = BTreeSet::new();
    let context = Context::default();
    let bulk = BulkEvaluation::prepare(state, &wanted, &context, &mut Child::default()).await;
    let answers = bulk.evaluate(&FixedClock::epoch()).await;
    answers
        .iter()
        .map(|(_, outcome)| outcome.variation.to_string())
        .collect()
}

/// The file is served as `old`, then written again as `new` while one of its two listings fails.
#[rstest]
// the listing of the prefix covers the key: its own listing, which would fail, is not asked for
#[case::key_unlisted_prefix_lists(KEY_THEN_PREFIX, "flags/a.yaml", "new")]
// semaphore keeps the whole flag set at its last version
#[case::prefix_unlisted_key_lists(PREFIX_THEN_KEY, "flags/", "old")]
#[tokio::test]
async fn a_file_of_two_entries_when_one_cannot_be_listed(
    #[case] entries: &str,
    #[case] unlisted: &str,
    #[case] want: &str,
) {
    let files = Arc::new(ScriptedSource::default());
    files.put("sets/t.yaml", &format!("public: true\nflags:\n{entries}"));
    files.put("flags/a.yaml", &flag("old"));
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(&files);
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::new(Status::new()),
    );
    let mut relay = Steps::new(loader);
    relay.pass().await;
    assert_eq!(variation(&registry).await, "old", "the first load");

    files.put("flags/a.yaml", &flag("new"));
    files.fail_list(unlisted, SourceError::Denied);
    relay.pass().await;
    assert_eq!(variation(&registry).await, want);
}
