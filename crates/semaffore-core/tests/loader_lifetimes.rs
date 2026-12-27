//! How long the loader holds what it knows of a file: a refusal of one use of an object, and the mark of a read that
//! has not ended.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use semaffore_core::{
    BoxFuture, CallBound, ConnStates, Loader, LoaderConfig, Normalize, Object, ObjectInfo,
    Registry, SegmentSetup, SetSource, Source, SourceError, Status, SystemTicker, Version,
};
use semaffore_testhelpers::Steps;

const ON: &str = "on:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const THIRD: &str = "third:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
/// A segments file that is not a flag file: `segments` is no flag.
const SEGMENTS_ONLY: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Files by key.
#[derive(Default)]
struct Files(Mutex<BTreeMap<String, String>>);

impl Files {
    fn put(&self, key: &str, body: &str) {
        lock(&self.0).insert(key.to_owned(), body.to_owned());
    }
}

struct Shared(Arc<Files>);

impl Source for Shared {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found: Vec<ObjectInfo> = lock(&self.0.0)
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key: key.clone(),
                version: Version::new(body.clone()),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        let found = lock(&self.0.0).get(key).map(|body| Object {
            key: key.to_owned(),
            version: Version::new(body.clone()),
            body: body.clone().into_bytes(),
            modified: None,
        });
        Box::pin(async move { found.ok_or(SourceError::NotFound) })
    }
}

/// Segments files are read only by a relay that serves segments.
fn segments() -> SegmentSetup {
    SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    }
}

fn relay(files: &Arc<Files>) -> (Steps, Arc<Registry>, Arc<Status>) {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Shared(Arc::clone(files)));
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(segments());
    (Steps::new(loader), registry, status)
}

fn served(registry: &Registry, set: &str) -> Vec<String> {
    let snapshot = registry.load();
    let state = snapshot.told_set(set);
    let mut flags: Vec<String> = state
        .into_iter()
        .flat_map(|state| state.flags.keys().map(ToString::to_string))
        .collect();
    flags.sort();
    flags
}

/// One object is a flag file of one flag set and a segments file of another (refused until then). It turns into a segments file that is no
/// flag file: what is refused of it as flags stays refused, told and served as before, whatever its other use takes.
#[tokio::test]
async fn a_segments_use_of_a_file_does_not_end_its_refusal_as_a_flag_file() {
    let files = Arc::new(Files::default());
    files.put(
        "sets/a.yaml",
        "public: true\nflags:\n  - {key: flags/shared.yaml}\n  - {key: flags/other.yaml}\n",
    );
    files.put(
        "sets/b.yaml",
        "public: true\nflags:\n  - {key: flags/third.yaml}\nsegments:\n  - {key: flags/shared.yaml}\n",
    );
    files.put("flags/shared.yaml", ON);
    files.put("flags/other.yaml", OTHER);
    files.put("flags/third.yaml", THIRD);
    let (mut relay, registry, status) = relay(&files);
    relay.pass().await;
    assert_eq!(served(&registry, "a"), ["on", "other"]);

    files.put("flags/shared.yaml", SEGMENTS_ONLY);
    for pass in 1..=3 {
        relay.pass().await;

        assert_eq!(served(&registry, "a"), ["on", "other"], "pass {pass}");
        // the segments use takes the new content
        assert_eq!(served(&registry, "b"), ["third"], "pass {pass}");
        let report = status.report();
        let refused = report.place.invalid.iter().any(|file| {
            file.file == "c/sets/a.yaml" && file.reason.starts_with("flags c/flags/shared.yaml: ")
        });
        assert!(refused, "pass {pass}: {:?}", report.place.invalid);
    }
}
