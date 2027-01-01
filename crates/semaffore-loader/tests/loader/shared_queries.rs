//! One parsed query for each rule text, over every flag set and every reload of the loader.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Registry, SetSource, Source, Status};
use semaffore_eval::Queries;
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{ScriptedSource, Steps};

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
