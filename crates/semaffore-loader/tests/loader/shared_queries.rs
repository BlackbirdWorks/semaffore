//! One parsed query for each rule text, over every flag set and every reload of the loader.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, FlagSetState, Registry, SetSource, Source, Spread, Status, Waiter,
};
use semaffore_eval::Queries;
use semaffore_loader::{Loader, LoaderConfig, PollSettings, Schedule};
use semaffore_testhelpers::{ScriptedSource, Steps, wait_until, within_test_timeout};
use tokio_util::sync::CancellationToken;

const QUERY: &str = r#"key eq "user-1""#;

/// Two public flag sets with one flag key would not both be served: the key is the name of the set.
fn flag(key: &str, default: &str) -> String {
    format!(
        "{key}:\n  variations: {{off: false, on: true}}\n  targeting:\n    - {{query: '{QUERY}', variation: on}}\n  \
         defaultRule: {{variation: {default}}}\n"
    )
}

fn set(name: &str) -> String {
    format!("public: true\nflags:\n  - {{key: flags/{name}.yaml}}\n")
}

/// The flag sets `t` and `u`, each with its own file that has the same query.
fn rig() -> (Arc<ScriptedSource>, Arc<Registry>, Steps) {
    let files = Arc::new(ScriptedSource::default());
    for (name, default) in [("t", "off"), ("u", "on")] {
        files.put(&format!("sets/{name}.yaml"), &set(name));
        files.put(&format!("flags/{name}.yaml"), &flag(name, default));
    }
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
    (files, registry, Steps::new(loader))
}

fn queries(registry: &Registry, set: &str) -> Arc<Queries> {
    let snapshot = registry.load();
    let state: &FlagSetState = snapshot.told_set(set).unwrap();
    Arc::clone(&state.queries)
}

fn one_query(first: &Queries, second: &Queries) -> bool {
    std::ptr::eq(first.get(QUERY).unwrap(), second.get(QUERY).unwrap())
}

#[rstest]
#[case::of_two_flag_sets(None)]
#[case::of_a_flag_set_that_is_loaded_again(Some("t"))]
#[tokio::test]
async fn held_queries(#[case] written_again: Option<&str>) {
    let (files, registry, mut relay) = rig();
    relay.pass().await;
    let before = queries(&registry, "t");
    if let Some(name) = written_again {
        files.put(&format!("flags/{name}.yaml"), &flag(name, "on"));
        relay.pass().await;
    }
    assert!(one_query(&before, &queries(&registry, "u")));
    assert!(one_query(&before, &queries(&registry, "t")));
    assert_eq!(relay.loader().held_queries(), 1);
}

#[rstest]
#[case::one_flag_set_still_names_it(&["t"], 1)]
#[case::no_flag_set_names_it(&["t", "u"], 0)]
#[tokio::test]
async fn held_queries_after_removals(#[case] removed: &[&str], #[case] want: usize) {
    let (files, _registry, mut relay) = rig();
    relay.pass().await;
    for name in removed {
        files.remove(&format!("sets/{name}.yaml"));
        files.remove(&format!("flags/{name}.yaml"));
    }
    // the pass that sees the removal publishes without them; the next one finds nothing that holds the query
    relay.pass().await;
    relay.pass().await;
    assert_eq!(relay.loader().held_queries(), want);
}

/// A schedule that never comes due: each lane makes its first pass and waits.
struct Never;

impl Waiter for Never {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

/// Many distinct rules, so that the two files are compiled at the same time. The same texts under other flag keys.
fn many(name: &str, rules: usize) -> String {
    (0..rules)
        .map(|n| {
            format!(
                "{name}-{n}:\n  variations: {{off: false, on: true}}\n  targeting:\n    - {{query: 'key eq \"user-{n}\"', \
                 variation: on}}\n  defaultRule: {{variation: off}}\n"
            )
        })
        .collect()
}

/// Two places, each with a lane of its own, load their first pass side by side: both finish, and each text has one
/// parsed query in the end, whichever lane compiled it.
#[rstest]
#[case::one_text_each(1)]
#[case::many_texts_each(500)]
#[tokio::test]
async fn held_queries_of_two_lanes(#[case] rules: usize) -> Result<(), Box<dyn std::error::Error>> {
    let files = Arc::new(ScriptedSource::default());
    for name in ["t", "u"] {
        files.put(&format!("{name}/{name}.yaml"), &set(name));
        files.put(&format!("flags/{name}.yaml"), &many(name, rules));
    }
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: ["t/", "u/"]
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: prefix.to_owned(),
            })
            .into(),
        default_set: None,
    };
    let source: Arc<dyn Source> = files;
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (Arc::new(Never), Arc::new(Never)),
        spread: Spread::new(1),
    };
    let stop = CancellationToken::new();
    let lanes = semaffore_loader::run_lanes(loader, schedule, stop.clone(), None, None);
    let task = tokio::spawn(lanes);
    let served = wait_until(Duration::from_millis(1), async || {
        let snapshot = registry.load();
        ["t", "u"]
            .iter()
            .all(|name| snapshot.told_set(name).is_some())
            && status.held_query_texts() == rules
    })
    .await;
    assert!(served, "held: {}", status.held_query_texts());
    let (first, second) = (queries(&registry, "t"), queries(&registry, "u"));
    for n in 0..rules {
        let text = format!(r#"key eq "user-{n}""#);
        assert!(std::ptr::eq(
            first.get(&text).ok_or("t has the query")?,
            second.get(&text).ok_or("u has the query")?
        ));
    }
    stop.cancel();
    within_test_timeout("the lanes", task).await??;
    Ok(())
}
