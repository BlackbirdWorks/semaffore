//! A pass serves the segment definitions of the files as they are, to every flag set, whether the set changed or not.

#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use rstest::rstest;
use semaffore_core::{
    BoxFuture, BulkEvaluation, Child, Loader, LoaderConfig, Object, ObjectInfo, Registry,
    SetSource, Source, SourceError, Status, Version,
};
use semaffore_eval::Context;
use semaffore_testhelpers::{FixedClock, Steps};

/// Files by key; the version of one is its body.
#[derive(Default)]
struct Files(Mutex<BTreeMap<String, String>>);

impl Files {
    fn put(&self, key: &str, body: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_owned(), body.to_owned());
    }

    fn held(&self) -> BTreeMap<String, String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Shared(Arc<Files>);

impl Source for Shared {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found: Vec<ObjectInfo> = self
            .0
            .held()
            .into_iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key,
                version: Version::new(body),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        let found = self.0.held().remove(key).map(|body| Object {
            key: key.to_owned(),
            version: Version::new(body.clone()),
            body: body.into_bytes(),
            modified: None,
        });
        Box::pin(async move { found.ok_or(SourceError::NotFound) })
    }
}

fn audience(member: &str) -> String {
    semaffore_testhelpers::segments_file(&format!(
        "segments:\n  - {{name: s, members: [{member}]}}\n"
    ))
}

fn flags(key: &str, on: &str) -> String {
    format!(
        "{key}:\n  variations: {{{on}: true, off: false}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"s\")', variation: {on}}}\n  defaultRule: {{variation: off}}\n"
    )
}

/// What the flag set `name` answers to `user`.
async fn answer(registry: &Registry, name: &str, user: &str) -> String {
    let snapshot = registry.load();
    let state = snapshot.told_set(name).unwrap();
    let context = Context {
        key: user.to_owned(),
        ..Context::default()
    };
    let wanted = BTreeSet::new();
    let bulk = BulkEvaluation::prepare(state, &wanted, &context, &mut Child::default()).await;
    let answers = bulk.evaluate(&FixedClock::epoch()).await;
    answers
        .iter()
        .map(|(_, outcome)| outcome.variation.to_string())
        .collect()
}

/// What every set answers to the three users.
async fn answers(registry: &Registry, names: &[String]) -> Vec<[String; 3]> {
    let mut got = Vec::new();
    for name in names {
        got.push([
            answer(registry, name, "ann").await,
            answer(registry, name, "bob").await,
            answer(registry, name, "cid").await,
        ]);
    }
    got
}

fn row(on: &str, member: &str) -> [String; 3] {
    ["ann", "bob", "cid"].map(|user| if user == member { on } else { "off" }.to_owned())
}

/// `sets` flag sets share one segments file, and each has a flag file of its own. The first also lists a second file,
/// after the shared one, that defines the same segment: the first definition stands.
#[rstest]
#[case::one_set(1)]
#[case::sixteen_sets(16)]
#[case::seventeen_sets(17)]
#[case::forty_sets(40)]
#[tokio::test]
async fn changed_and_unchanged_sets_serve_the_definitions_of_the_files(#[case] sets: usize) {
    let files = Arc::new(Files::default());
    files.put("segments/shared.yaml", &audience("ann"));
    files.put("segments/second.yaml", &audience("cid"));
    let names: Vec<String> = (0..sets).map(|at| format!("t{at:02}")).collect();
    for (at, name) in names.iter().enumerate() {
        let second = if at == 0 {
            "  - {key: segments/second.yaml}\n"
        } else {
            ""
        };
        files.put(
            &format!("sets/{name}.yaml"),
            &format!(
                "public: true\nflags:\n  - {{key: flags/{name}.yaml}}\nsegments:\n  - {{key: segments/shared.yaml}}\n{second}"
            ),
        );
        files.put(&format!("flags/{name}.yaml"), &flags(name, "on"));
    }
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Shared(Arc::clone(&files)));
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::new(Status::new()),
    )
    .with_segments(semaffore_testhelpers::segment_setup());
    let mut relay = Steps::new(loader);
    let ann = vec![row("on", "ann"); sets];

    relay.pass().await;
    assert_eq!(answers(&registry, &names).await, ann, "the first load");
    relay.pass().await;
    assert_eq!(answers(&registry, &names).await, ann, "nothing changed");

    files.put("flags/t00.yaml", &flags("t00", "yes"));
    relay.pass().await;
    let mut want = ann;
    if let Some(first) = want.first_mut() {
        *first = row("yes", "ann");
    }
    assert_eq!(
        answers(&registry, &names).await,
        want,
        "one flag file changed"
    );

    files.put("segments/shared.yaml", &audience("bob"));
    relay.pass().await;
    let mut want = vec![row("on", "bob"); sets];
    if let Some(first) = want.first_mut() {
        *first = row("yes", "bob");
    }
    assert_eq!(
        answers(&registry, &names).await,
        want,
        "the shared file changed"
    );
}
