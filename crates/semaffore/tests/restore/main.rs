//! What a restart does with the flag sets of the cache directory (semaphore `Consumer.Seed` and `Consumer.ghosts`),
//! over a source double and a cache double. A run is one poll loop: it looks at every place once and stops.

#[cfg(test)]
mod access;
#[cfg(test)]
mod copy;
#[cfg(test)]
mod faults;
#[cfg(test)]
mod keyed;
#[cfg(test)]
mod listing;
#[cfg(test)]
mod names;
#[cfg(test)]
mod saves;
#[cfg(test)]
mod segments;

use futures_util::FutureExt as _;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use semaffore_config::{ApiKey, Entry};
use semaffore_core::{
    BoxFuture, Child, ConnStates, DefaultSet, Loader, LoaderConfig, Object, ObjectInfo,
    PollSettings, Readiness, Registry, ReloadedPlaces, Schedule, SegmentConflict, SegmentSetup,
    SegmentsHandle, SetRecord, SetSource, SnapshotCache, Source, SourceError, Spread, Status,
    Store, Trace, Version, Waiter, evaluate_one_in, run_lanes, set_id,
};
use semaffore_eval::Context;
use semaffore_file::StateDir;
use semaffore_rules::{SegmentLookup as _, SegmentState};
use semaffore_testhelpers::{
    FixedClock, ManualTicker, ManualWaiter, MemoryStore, capture_logs, test_timeout,
};
use tokio::sync::watch;

const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// In `down`: the root itself is gone.
const ROOT: &str = "/";

/// In `down`: a listing panics.
const PANICS: &str = "panics";

/// Makes the error of a read that fails.
type Failure = fn() -> SourceError;

/// Files by key; a prefix in `down` cannot be listed, a key in `fails` cannot be read.
#[derive(Default)]
struct Bucket {
    files: Mutex<BTreeMap<String, String>>,
    /// The listing markers that do not follow the content, by key.
    markers: Mutex<BTreeMap<&'static str, &'static str>>,
    down: Mutex<Vec<&'static str>>,
    fails: Mutex<BTreeMap<&'static str, Failure>>,
    /// The second set source is on a connection of its own that can never be listed and has nothing saved.
    apart: AtomicBool,
    /// The API keys that the bootstrap file gives the flag set `default`.
    default_keys: Mutex<Vec<String>>,
    /// The connection of the entries of the `flags` block that name none; `c` when empty.
    fallback: Mutex<String>,
    /// Connections of a type that the loader cannot use, by name, with the type.
    unusable: Mutex<BTreeMap<String, String>>,
    /// The segments store of connection `v`; it counts its round trips.
    store: Arc<MemoryStore>,
    /// Files are given as UTF-16 behind their byte order mark.
    utf16: AtomicBool,
    /// The operator's `refusedHeaders` for span attributes.
    refused: Mutex<Vec<String>>,
    /// Listings wait while this is true.
    held: watch::Sender<bool>,
    /// The number of listings that were asked for.
    listed: watch::Sender<usize>,
}

impl Bucket {
    /// The marker of a file: its content, unless the row keeps it over a write.
    fn marker(&self, key: &str, text: &str) -> Version {
        let kept = lock(&self.markers).get(key).copied();
        Version::new(kept.unwrap_or(text))
    }
}

impl Source for Bucket {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.listed
                .send_modify(|listed| *listed = listed.saturating_add(1));
            assert!(self.held.subscribe().wait_for(|held| !held).await.is_ok());
            assert!(!lock(&self.down).contains(&PANICS), "the double panics");
            if lock(&self.down).contains(&ROOT) {
                return Err(SourceError::RootUnavailable);
            }
            if lock(&self.down).iter().any(|down| prefix.starts_with(down)) {
                return Err(SourceError::failed("down"));
            }
            Ok(lock(&self.files)
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| ObjectInfo {
                    key: key.clone(),
                    version: self.marker(key, text),
                    size: u64::try_from(text.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            if let Some(failure) = lock(&self.fails).get(key) {
                return Err(failure());
            }
            let text = lock(&self.files)
                .get(key)
                .cloned()
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: self.marker(key, &text),
                body: if self.utf16.load(Ordering::Relaxed) {
                    "\u{feff}"
                        .encode_utf16()
                        .chain(text.encode_utf16())
                        .flat_map(u16::to_le_bytes)
                        .collect()
                } else {
                    text.into_bytes()
                },
                modified: None,
            })
        })
    }
}

/// The saved flag sets, the number of saves that fail from now on and the number that worked.
#[derive(Clone, Default)]
struct Cache(
    Arc<Mutex<Vec<Arc<SetRecord>>>>,
    Arc<watch::Sender<usize>>,
    Arc<AtomicUsize>,
    /// The largest content that can be saved, in bytes of the files; 0 for any.
    Arc<AtomicUsize>,
    /// The last save failed for that limit.
    bool,
    /// How the next save within the limit goes wrong: [`SAVE_FAILS`], [`SAVE_PANICS`] or 0 for not at all.
    Arc<AtomicUsize>,
);

const SAVE_FAILS: usize = 1;
const SAVE_PANICS: usize = 2;

impl SnapshotCache for Cache {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move { lock(&self.0).clone() })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            if *self.1.borrow() > 0 {
                self.1.send_modify(|left| *left = left.saturating_sub(1));
                return false;
            }
            let limit = self.3.load(Ordering::Relaxed);
            let bodies = sets.iter().flat_map(|set| &set.objects);
            self.4 = limit > 0 && bodies.map(|file| file.body.len()).sum::<usize>() > limit;
            if self.4 {
                return false;
            }
            let wrong = self.5.swap(0, Ordering::Relaxed);
            assert_ne!(wrong, SAVE_PANICS, "the double panics");
            if wrong == SAVE_FAILS {
                return false;
            }
            *lock(&self.0) = sets.to_vec();
            self.2.fetch_add(1, Ordering::Relaxed);
            true
        })
    }

    fn over_limit(&self) -> bool {
        self.4
    }
}

/// Run a poll loop until every place was looked at once; the names of the served flag sets and of the saved ones.
async fn run(files: &Arc<Bucket>, cache: &Cache, default_key: &str) -> (Vec<String>, Vec<String>) {
    let seen = look(files, cache, default_key).await;
    (seen.served, seen.saved)
}

struct Looked {
    served: Vec<String>,
    saved: Vec<String>,
    generation: u64,
    checksum: String,
    registry: Arc<Registry>,
    objects: Vec<String>,
    readiness: Readiness,
    invalid: Vec<String>,
}

/// The loader of one run and the number of its places.
fn loader(
    files: &Arc<Bucket>,
    cache: &Cache,
    default_key: &str,
    registry: &Arc<Registry>,
    status: &Arc<Status>,
) -> (Loader, usize) {
    let source: Arc<dyn Source> = Arc::<Bucket>::clone(files);
    let default_set = (!default_key.is_empty()).then(|| {
        let (key, prefix) = if default_key.ends_with('/') {
            (None, Some(default_key.to_owned()))
        } else {
            (Some(default_key.to_owned()), None)
        };
        let fallback = lock(&files.fallback).clone();
        DefaultSet {
            connection: if fallback.is_empty() {
                "c".to_owned()
            } else {
                fallback
            },
            api_keys: lock(&files.default_keys)
                .iter()
                .cloned()
                .map(ApiKey::from)
                .collect(),
            segments: Vec::new(),
            sources: vec![Entry {
                connection: None,
                key,
                prefix,
            }],
        }
    });
    let store: Arc<dyn Store> = Arc::<MemoryStore>::clone(&files.store);
    let apart = files.apart.load(Ordering::Relaxed);
    let unreachable = Arc::new(Bucket::default());
    lock(&unreachable.down).push("two/");
    let unreachable: Arc<dyn Source> = unreachable;
    let places = 2_usize.saturating_add(usize::from(default_set.is_some()));
    let cfg = LoaderConfig {
        unusable: lock(&files.unusable).clone(),
        set_sources: ["one/", "two/"]
            .into_iter()
            .map(|prefix| SetSource {
                connection: if apart && prefix == "two/" { "d" } else { "c" }.to_owned(),
                prefix: prefix.to_owned(),
            })
            .collect(),
        default_set,
    };
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("c".to_owned(), source), ("d".to_owned(), unreachable)]),
        Arc::clone(registry),
        Arc::clone(status),
    )
    .with_cache(Box::new(cache.clone()))
    .with_refused_span_headers(&lock(&files.refused))
    .with_segments(SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    });
    (loader, places)
}

/// As [`run`], with the generation the loader reports and what it serves.
async fn look(files: &Arc<Bucket>, cache: &Cache, default_key: &str) -> Looked {
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(files, cache, default_key, &registry, &status);
    let (stop, stopped) = watch::channel(false);
    let waiter = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (Arc::<ManualWaiter>::clone(&waiter), waiter);
    let task = tokio::spawn(run_lanes(
        loader,
        Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        },
        stopped,
        None,
        None,
    ));
    let mut seen = status.subscribe();
    let want = u64::try_from(places).unwrap_or_default();
    // a place whose source is down may never be read; else wait until each place has answered
    let source_down = lock(&files.down)
        .iter()
        .any(|down| [ROOT, PANICS, "one/", "two/"].contains(down))
        || files.apart.load(Ordering::Relaxed)
        // a place whose only file cannot be read, with no copy of its own, is not read either
        || !lock(&files.fails).is_empty();
    let looked = tokio::time::timeout(
        test_timeout(),
        seen.wait_for(|passes| *passes >= want && (source_down || status.flag_sources_read())),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    // a save that is to fail has failed before the stop, so that only a later one can write
    let mut failing = cache.1.subscribe();
    let failed = tokio::time::timeout(test_timeout(), failing.wait_for(|left| *left == 0))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(failed, "nothing was saved");
    let mut served: Vec<String> = registry
        .load()
        .sets()
        .map(|set| format!("{}:{}", set.name, set.flags.len()))
        .collect();
    served.sort();
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    let mut saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
    saved.sort();
    Looked {
        readiness: status.readiness(),
        invalid: status
            .report()
            .place
            .invalid
            .iter()
            .map(|file| file.file.clone())
            .collect(),
        served,
        saved,
        generation: status.report().tally.generation,
        checksum: status.report().content_checksum.clone(),
        objects: status
            .report()
            .place
            .objects
            .iter()
            .map(|object| object.key.clone())
            .collect(),
        registry,
    }
}

fn source(both: bool) -> (Arc<Bucket>, Cache) {
    let files = Arc::new(Bucket::default());
    let mut all = lock(&files.files);
    all.insert("f.yaml".to_owned(), FLAG.to_owned());
    all.insert(
        "one/a.yaml".to_owned(),
        // public flag sets may not share a flag key: each gets a key of its own
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    if both {
        all.insert(
            "two/b.yaml".to_owned(),
            "apiKeys: [set-b]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
    }
    drop(all);
    (files, Cache::default())
}
/// Change what the source gives for the file of the flag set `a`.
type Break = fn(&Bucket);

fn empty(files: &Bucket) {
    lock(&files.files).insert("one/a.yaml".to_owned(), String::new());
}

fn refused(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::Denied);
}

fn saved_keys(cache: &Cache) -> Vec<String> {
    let mut keys: Vec<String> = lock(&cache.0)
        .iter()
        .flat_map(|set| set.api_keys.iter().map(|key| key.expose().to_owned()))
        .collect();
    keys.sort();
    keys
}

/// The flag sets with a segment `s`, the API keys of every flag set and the files `/info` lists.
fn seen(looked: &Looked) -> (Vec<String>, Vec<String>, Vec<String>) {
    let snapshot = looked.registry.load();
    let mut segmented: Vec<String> = snapshot
        .sets()
        .filter(|set| set.segments.as_ref().is_some_and(|h| h.0.defines("s")))
        .map(|set| set.name.clone())
        .collect();
    segmented.sort();
    let mut keys: Vec<String> = snapshot
        .sets()
        .flat_map(|set| set.api_keys.iter().map(|key| key.expose().to_owned()))
        .collect();
    keys.sort();
    let mut files: Vec<String> = looked.objects.clone();
    files.sort();
    (segmented, keys, files)
}

const fn as_it_is(_: &Bucket) {}

fn not_listed(files: &Bucket) {
    lock(&files.down).push("one/");
}

/// A read that fails.
fn down() -> SourceError {
    SourceError::failed("down")
}

fn strings(of: &[&str]) -> Vec<String> {
    of.iter().map(|&one| one.to_owned()).collect()
}

fn unparsable(files: &Bucket) {
    lock(&files.files).insert("one/a.yaml".to_owned(), "name: [".to_owned());
}

/// Passes of a relay that started from the copy, on the ticks of the test.
struct Restarted {
    status: Arc<Status>,
    registry: Arc<Registry>,
    schedule: Arc<ManualWaiter>,
    places: u64,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Restarted {
    async fn start(files: &Arc<Bucket>, cache: &Cache) -> Self {
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, places) = loader(files, cache, "", &registry, &status);
        let places = u64::try_from(places).unwrap_or_default();
        let (stop, stopped) = watch::channel(false);
        let schedule = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&schedule),
            Arc::new(ManualWaiter::new()),
        );
        let settings = Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        };
        let task = tokio::spawn(run_lanes(loader, settings, stopped, None, None));
        let relay = Self {
            status,
            registry,
            schedule,
            places,
            stop,
            task,
        };
        relay.passes(places).await;
        relay
    }

    async fn passes(&self, want: u64) {
        let mut seen = self.status.subscribe();
        let looked = tokio::time::timeout(test_timeout(), seen.wait_for(|passes| *passes >= want))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "no further pass");
    }

    /// A tick lets the lane that has waited longest pass: two rounds reach every place.
    async fn rounds(&self) {
        for _ in 0..self.places.saturating_mul(2) {
            let next = self.status.passes().saturating_add(1);
            self.schedule.tick();
            self.passes(next).await;
        }
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), self.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    }
}

fn put(files: &Bucket, name: &str, text: &str) {
    lock(&files.files).insert(name.to_owned(), text.to_owned());
}

fn set_key() -> String {
    key_of(SET_KEY)
}

fn key_of(encoded: &str) -> String {
    let key = String::from_utf8(BASE64.decode(encoded).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// `listing` is the prefix or key that the flag set file names for the file at `key`.
fn then(
    files: &Bucket,
    (listing, key): (&'static str, &'static str),
    what: Unchanged,
    rewritten: &str,
) {
    match what {
        Unchanged::Refused => {
            lock(&files.fails).insert(key, || SourceError::Denied);
        }
        Unchanged::Rewritten => put(files, key, rewritten),
        Unchanged::Unlisted => lock(&files.down).push(listing),
    }
}

/// The flag keys that answer under an API key.
fn answers(looked: &Looked, key: &str) -> Vec<String> {
    looked
        .registry
        .load()
        .resolve(key)
        .map_or_else(Vec::new, |set| set.flags.keys().cloned().collect())
}

/// The files that `/info` lists.
fn listed(status: &Status) -> Vec<String> {
    let objects = status.report().place.objects.clone();
    let mut keys: Vec<String> = objects.iter().map(|object| object.key.clone()).collect();
    keys.sort();
    keys
}

/// The key of the flag set file, base64.
const SET_KEY: &str = "c2V0LWtleQ==";

/// Two keys of the `flags` block, base64.
const KEY_AAA: &str = "a2V5LWFhYQ==";
const KEY_BBB: &str = "a2V5LWJiYg==";

/// What happens to a file that a keyed flag set read, in the pass in which its definition becomes public while the
/// listing marker of the file is the same.
#[derive(Clone, Copy)]
enum Unchanged {
    /// The store refuses the read now.
    Refused,
    /// The content changed, the marker did not.
    Rewritten,
    /// The file cannot be listed.
    Unlisted,
}
