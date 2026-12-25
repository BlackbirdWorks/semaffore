//! What the author of a new adapter has to write: a source and a segment store made only from the public API of the
//! core, checked by the port rows, then loaded and evaluated end to end. The adapter names no other crate's type and
//! no store the relay already has.

#![cfg(test)]

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use semaffore_config::Layout;
use semaffore_core::evaluation::evaluate_one_in;
use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::segments::{
    CallBound, Command, ConnStates, Reply, SegmentSetup, Store, StoreError, SystemTicker,
    default_key,
};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Registry, Status};
use semaffore_core::trace::Child;
use semaffore_eval::{Clock, Context};
use semaffore_testhelpers::{FixedClock, conformance};
use serde_json::json;

struct MapSource(BTreeMap<&'static str, &'static str>);

fn info(key: &str, body: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(body),
        size: u64::try_from(body.len()).ok(),
        modified: None,
    }
}

impl Source for MapSource {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(self
                .0
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| info(key, body))
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.0.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(*body),
                body: body.as_bytes().to_vec(),
                modified: None,
            })
        })
    }
}

#[derive(Default)]
struct MapStore {
    sets: BTreeMap<String, HashSet<String>>,
    values: BTreeMap<String, String>,
}

impl Store for MapStore {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { key, ids } => {
                            let set = self.sets.get(key);
                            Reply::Flags(
                                ids.iter()
                                    .map(|id| set.is_some_and(|set| set.contains(id)))
                                    .collect(),
                            )
                        }
                        Command::Exists { key } => Reply::Exists(
                            self.sets.contains_key(key) || self.values.contains_key(key),
                        ),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async move { Ok(self.sets.get(key).cloned()) })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { Ok(self.values.get(key).cloned()) })
    }
}

fn set_of(members: &[&str]) -> HashSet<String> {
    members.iter().map(|id| (*id).to_owned()).collect()
}

#[tokio::test]
async fn a_new_source_and_store_pass_the_port_rows() {
    conformance::source(&MapSource(
        conformance::SOURCE_OBJECTS.into_iter().collect(),
    ))
    .await;
    let (key, value) = conformance::VERSION_KEY;
    conformance::store(&MapStore {
        sets: BTreeMap::from([(conformance::SET.to_owned(), set_of(&conformance::MEMBERS))]),
        values: BTreeMap::from([
            (conformance::PLAIN_KEY.to_owned(), "1".to_owned()),
            (key.to_owned(), value.to_owned()),
        ]),
    })
    .await;
}

#[tokio::test]
async fn a_new_source_and_store_load_and_evaluate() {
    let source = MapSource(BTreeMap::from([
        (
            "sets/s.yaml",
            "name: s\npublic: true\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segments.yaml\n",
        ),
        (
            "flags.yaml",
            "f:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in, query: '{\"inSegment\":[{\"var\":\"userId\"},\"beta\"]}', variation: a}\n  defaultRule: {name: default, variation: b}\n",
        ),
        (
            "segments.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mine, mode: lookup}\n",
        ),
    ]));
    let store = MapStore {
        sets: BTreeMap::from([(default_key("", "beta", Layout::Set), set_of(&["ann"]))]),
        ..MapStore::default()
    };
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "mine".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::new());
    let source: Arc<dyn Source> = Arc::new(source);
    let store: Arc<dyn Store> = Arc::new(store);
    let mut loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            config,
            BTreeMap::from([("mine".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::new(Status::new()),
        )
        .with_segments(SegmentSetup {
            stores: BTreeMap::from([("mine".to_owned(), store)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::segments::Normalize::None,
            states: ConnStates::default(),
            call: CallBound::default(),
        }),
    );
    loader.pass().await;

    let snapshot = registry.load();
    let set = snapshot.sets().next().unwrap();
    let clock: &(dyn Clock + Send + Sync) = &FixedClock(jiff::Timestamp::UNIX_EPOCH);
    for (user, want) in [("ann", json!("A")), ("zed", json!("B"))] {
        let context = Context {
            key: "k".into(),
            attributes: serde_json::Map::from_iter([("userId".to_owned(), json!(user))]),
            ..Context::default()
        };
        let outcome = evaluate_one_in(set, "f", &context, clock, &mut Child::default())
            .await
            .unwrap();
        assert_eq!(outcome.value.as_deref(), Some(&want), "{user}");
    }
}
