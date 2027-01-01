//! A listing that fails for one entry of a flag set keeps the whole flag set at its last version (semaphore
//! `resolveAll`: the first entry that has a problem is the problem of the flag set file).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{Child, Registry, SetSource, Source, SourceError, Status};
use semaffore_eval::Context;
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{
    FixedClock, ScriptedSource, Steps, evaluate_many_in, segment_setup, segments_file,
};

const PREFIXES: &str = "public: true\nflags:\n  - {prefix: pa/}\n  - {prefix: pb/}\n";
const PREFIX_AND_KEY: &str = "public: true\nflags:\n  - {prefix: pa/}\n  - {key: pb/f.yaml}\n";
const WITH_SEGMENTS: &str =
    "public: true\nflags:\n  - {prefix: pb/}\nsegments:\n  - {prefix: pa/}\n";

fn flag(key: &str, on: &str) -> String {
    format!("{key}:\n  variations: {{old: 1, new: 2}}\n  defaultRule: {{variation: {on}}}\n")
}

/// The files of the flag set `a`, and one in `pa/` that is a flag file or a segments file as the set asks.
fn files(set: &str) -> ScriptedSource {
    let first = if set == WITH_SEGMENTS {
        segments_file("segments:\n  - {name: s, members: [ann]}\n")
    } else {
        flag("a", "old")
    };
    ScriptedSource::new([
        ("sets/a.yaml", set),
        ("pa/f.yaml", &first),
        ("pb/f.yaml", &flag("b", "old")),
    ])
}

fn steps(files: &Arc<ScriptedSource>) -> (Steps, Arc<Registry>) {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(files);
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::new(Status::new()),
    )
    .with_segments(segment_setup());
    (Steps::new(loader), registry)
}

/// What the flag set `a` answers, as `flag=variation` in key order; `none` when it is not served.
async fn served(registry: &Registry) -> String {
    let snapshot = registry.load();
    let Some(state) = snapshot.told_set("a") else {
        return "none".to_owned();
    };
    let context = Context::default();
    let answers = evaluate_many_in(
        state,
        &BTreeSet::new(),
        &context,
        &FixedClock::epoch(),
        &mut Child::default(),
    )
    .await;
    let words: Vec<String> = answers
        .iter()
        .map(|(key, outcome)| format!("{key}={}", outcome.variation))
        .collect();
    words.join(" ")
}

/// Pass 1 loads both entries. Before pass 2 the listing of `pa/` fails and the file under `pb/` changes; before pass 3
/// the listing works again.
#[rstest]
#[case::a_store_that_does_not_answer(PREFIXES, SourceError::failed("unreachable"), [
    "a=old b=old", "a=old b=old", "a=old b=new",
])]
#[case::a_refused_listing(PREFIXES, SourceError::Denied, [
    "a=old b=old", "a=old b=old", "a=old b=new",
])]
#[case::a_request_limit(PREFIXES, SourceError::Throttled, [
    "a=old b=old", "a=old b=old", "a=old b=new",
])]
#[case::a_changed_file_named_by_its_key(PREFIX_AND_KEY, SourceError::failed("unreachable"), [
    "a=old b=old", "a=old b=old", "a=old b=new",
])]
#[case::a_segments_prefix(WITH_SEGMENTS, SourceError::failed("unreachable"), [
    "b=old", "b=old", "b=new",
])]
#[tokio::test]
async fn pass(#[case] set: &str, #[case] error: SourceError, #[case] want: [&str; 3]) {
    let files = Arc::new(files(set));
    let (mut steps, registry) = steps(&files);
    steps.pass().await;
    let loaded = served(&registry).await;
    files.fail_list("pa/", error);
    files.put("pb/f.yaml", &flag("b", "new"));
    steps.pass().await;
    let held = served(&registry).await;
    files.recover();
    steps.pass().await;
    assert_eq!([loaded, held, served(&registry).await], want);
}

/// A flag set that never loaded is not served while one of its listings fails.
#[rstest]
#[case::the_first_entry("pa/")]
#[case::the_second_entry("pb/")]
#[tokio::test]
async fn pass_of_a_set_that_never_loaded(#[case] failed: &str) {
    let files = Arc::new(files(PREFIXES));
    files.fail_list(failed, SourceError::failed("unreachable"));
    let (mut steps, registry) = steps(&files);
    steps.pass().await;
    let first = served(&registry).await;
    files.recover();
    steps.pass().await;
    assert_eq!([first, served(&registry).await], ["none", "a=old b=old"]);
}
