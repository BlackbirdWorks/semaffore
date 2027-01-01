//! Reload rows over an in-memory source: readiness after a first read that failed, what a bad file tells and when, and
//! a reload loop against evaluations (newest state wins, nothing mixes two generations).

mod lanes;
mod parses;
mod reads;
mod segments;
mod serves;
mod start;
mod steps;
mod tells;

use semaffore_testhelpers::evaluate_one_in;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use semaffore_core::{
    BoxFuture, Child, Class, Object, ObjectInfo, Registry, SegmentSetup, SetSource, Source,
    SourceError, Status, Version,
};
use semaffore_eval::Context;
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{FixedClock, ManualTicker};

const KEY: &str = "reload-key";

/// The log line of a flag set that a bad file keeps out.
const NOT_SERVED: &str = "the flag set is not served until the file is fixed";

/// A bucket in memory: put, delete, make reads fail, stop listings as the request limit does.
#[derive(Default)]
struct Mem {
    files: Mutex<BTreeMap<String, (u64, Vec<u8>)>>,
    stamp: AtomicU64,
    gets: AtomicU64,
    refuse_list: AtomicBool,
    down: Mutex<BTreeSet<String>>,
    fail_prefix: Mutex<Option<String>>,
    // a key whose read the request limit refuses
    throttled: Mutex<Option<String>>,
    // a key that the listing shows and whose read finds no object (`false`) or an empty one (`true`)
    vanished: Mutex<Option<(&'static str, bool)>>,
    forgotten: Mutex<Vec<String>>,
    // a key whose read the store denies
    denied: Mutex<Option<&'static str>>,
}

impl Mem {
    fn put(&self, key: &str, body: &str) {
        self.put_bytes(key, body.as_bytes().to_vec());
    }

    fn put_bytes(&self, key: &str, body: Vec<u8>) {
        let stamp = self.stamp.fetch_add(1, Ordering::SeqCst);
        self.files
            .lock()
            .unwrap()
            .insert(key.to_owned(), (stamp, body));
    }

    fn put_all(&self, files: &[(String, String)]) {
        let mut map = self.files.lock().unwrap();
        for (key, body) in files {
            let stamp = self.stamp.fetch_add(1, Ordering::SeqCst);
            map.insert(key.clone(), (stamp, body.as_bytes().to_vec()));
        }
    }

    fn delete(&self, key: &str) {
        self.files.lock().unwrap().remove(key);
    }
}

impl Source for Mem {
    fn forget_listing(&self, place: &str) {
        self.forgotten.lock().unwrap().push(place.to_owned());
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if self.refuse_list.load(Ordering::SeqCst) {
                return Err(SourceError::Throttled);
            }
            if self.fail_prefix.lock().unwrap().as_deref() == Some(prefix) {
                return Err(SourceError::failed("service"));
            }
            Ok(self
                .files
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, (stamp, body))| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(stamp.to_string()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            if self.throttled.lock().unwrap().as_deref() == Some(key) {
                return Err(SourceError::Throttled);
            }
            if *self.denied.lock().unwrap() == Some(key) {
                return Err(SourceError::Denied);
            }
            let down = self.down.lock().unwrap().contains(key);
            if down {
                return Err(SourceError::failed("service"));
            }
            if let Some((gone, empty)) = *self.vanished.lock().unwrap()
                && gone == key
            {
                return Err(if empty {
                    SourceError::Empty
                } else {
                    SourceError::NotFound
                });
            }
            let found = self.files.lock().unwrap().get(key).cloned();
            let (stamp, body) = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(stamp.to_string()),
                body,
                modified: None,
            })
        })
    }
}

struct Rig {
    loader: semaffore_testhelpers::Steps,
    registry: Arc<Registry>,
    status: Arc<Status>,
}

fn rig_over(mem: &Arc<Mem>) -> Rig {
    let source: Arc<dyn Source> = Arc::<Mem>::clone(mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    let loader = semaffore_testhelpers::Steps::new(Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    ));
    Rig {
        loader,
        registry,
        status,
    }
}

const SET: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n";

fn flag_file(value: i64) -> String {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
}

const BROKEN: &str = "f: [not a flag";

// a text that is YAML and does not fit the model, on another line than the syntax error of BROKEN: another reason
const BROKEN_OTHER: &str = "# another\ng: {variations: [not, a, map]}";

const NOT_FAILING: &str = "is not failing any more";

const VALID_AGAIN: &str = "is valid again";

fn two_files() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", SET_AB.to_owned()),
        ("a.yaml", named("fa", 1)),
        ("b.yaml", named("fb", 1)),
    ]
}

const SET_AB: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n";

fn named(flag: &str, value: i64) -> String {
    format!(
        "{flag}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
}

async fn value(rig: &Rig, flag: &str) -> Option<i64> {
    value_in(rig, KEY, flag).await
}

async fn value_in(rig: &Rig, key: &str, flag: &str) -> Option<i64> {
    served(&rig.registry, key, flag).await
}

async fn served(registry: &Registry, key: &str, flag: &str) -> Option<i64> {
    let set = registry.load().resolve(key)?;
    let ctx = Context {
        key: "user".to_owned(),
        anonymous: false,
        attributes: serde_json::Map::new(),
        ..Context::default()
    };
    let clock = FixedClock("2025-06-15T12:00:00Z".parse().unwrap());
    evaluate_one_in(&set, flag, &ctx, &clock, &mut Child::default())
        .await
        .and_then(|o| o.value)
        .and_then(|value| value.as_i64())
}

fn store_target() -> semaffore_core::Target {
    semaffore_core::Target {
        kind: "valkey",
        endpoint: "db:6379".to_owned(),
        dial_bound: Duration::from_secs(5),
    }
}

fn store_failed(name: &str, class: Class) -> semaffore_core::StartFailed {
    semaffore_core::StartFailed {
        name: name.to_owned(),
        target: store_target(),
        class,
    }
}

const ENTRY_SET: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - prefix: ";

const SEGMENTS_SET: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";

const STATIC_SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n";

fn segments_rig(mem: &Arc<Mem>) -> Rig {
    let mut rig = rig_over(mem);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    rig
}

fn defines_beta(rig: &Rig) -> bool {
    defines(rig, "beta")
}

fn defines(rig: &Rig, segment: &str) -> bool {
    rig.registry
        .load()
        .resolve(KEY)
        .and_then(|s| s.segments.clone())
        .is_some_and(|h| h.0.defines(segment))
}

fn segments_bucket() -> Arc<Mem> {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("f.yaml", &flag_file(1));
    mem.put("segs.yaml", STATIC_SEGMENTS);
    mem
}

/// The flag set files, segment providers and entry listings the loader holds.
fn held(rig: &Rig) -> (usize, usize, usize) {
    let stats = rig.loader.stats();
    (
        stats.set_files_held,
        stats.segment_providers_held,
        stats.entry_lists_held,
    )
}

const REFUSED_WITH_OTHER_SEGMENTS: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: gone.yaml\nsegments:\n  - key: other.yaml\n";

const BOTH: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

const RULED: &str = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n  defaultRule: {name: d, variation: a}\n";

fn members(member: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [{member}]\n"
    )
}

const SEGMENT_SET: &str =
    "name: s\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";

const SNAPSHOT: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: snap, connection: mem, mode: snapshot, version: {key: snap-version}}\n";

const GATED: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in, query: 'userId in segment(\"snap\")', variation: a}\n  defaultRule: {name: d, variation: b}\n";

/// A flag set with a flag file and a segments file, as `segments_bucket` holds them.
fn segments_files() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", SEGMENTS_SET.to_owned()),
        ("f.yaml", flag_file(1)),
        ("segs.yaml", STATIC_SEGMENTS.to_owned()),
    ]
}

/// The flag set file `set` and the one flag file it names.
fn one_flag_file(set: &str) -> Vec<(&'static str, String)> {
    vec![("sets/s.yaml", set.to_owned()), ("f.yaml", flag_file(1))]
}
