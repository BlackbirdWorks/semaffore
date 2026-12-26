//! What a restart does with the flag sets of the cache directory (semaphore `Consumer.Seed` and `Consumer.ghosts`),
//! over a source double and a cache double. A run is one poll loop: it looks at every place once and stops.

use futures_util::FutureExt as _;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use semaffore_config::{ApiKey, Entry};
use semaffore_core::{
    BoxFuture, Child, Clock, ConnStates, DefaultSet, Loader, LoaderConfig, Object, ObjectInfo,
    PollSettings, Readiness, Registry, ReloadedPlaces, Schedule, SegmentConflict, SegmentSetup,
    SegmentsHandle, SetRecord, SetSource, SnapshotCache, Source, SourceError, Spread, Status,
    Store, Trace, Version, Waiter, evaluate_one_in, run_lanes, set_id,
};
use semaffore_eval::Context;
use semaffore_file::StateDir;
use semaffore_rules::{SegmentLookup as _, SegmentState};
use semaffore_testhelpers::{
    FixedClock, ManualTicker, ManualWaiter, MemoryStore, capture_logs, scaled,
};
use tokio::sync::watch;

/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);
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
        scaled(GUARD),
        seen.wait_for(|passes| *passes >= want && (source_down || status.flag_sources_read())),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    // a save that is to fail has failed before the stop, so that only a later one can write
    let mut failing = cache.1.subscribe();
    let failed = tokio::time::timeout(scaled(GUARD), failing.wait_for(|left| *left == 0))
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
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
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

#[tokio::test]
async fn a_restored_flag_set_stays_only_while_its_connection_cannot_say_it_is_gone() {
    struct Case {
        name: &'static str,
        both: bool,
        remove: &'static str,
        down: &'static [&'static str],
        want: &'static [&'static str],
        saved: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the last flag set is removed: gone, also from the copy",
            both: false,
            remove: "one/a.yaml",
            down: &[],
            want: &[],
            saved: &[],
        },
        Case {
            name: "the second source of the connection is down",
            both: true,
            remove: "",
            down: &["two/"],
            want: &["a:1", "b:1"],
            saved: &["a", "b"],
        },
        Case {
            name: "removed while another source of the connection is down",
            both: true,
            remove: "one/a.yaml",
            down: &["two/"],
            want: &["a:1", "b:1"],
            saved: &["a", "b"],
        },
        Case {
            name: "removed with every source listed",
            both: true,
            remove: "one/a.yaml",
            down: &[],
            want: &["b:1"],
            saved: &["b"],
        },
    ];
    for case in cases {
        let (files, cache) = source(case.both);
        run(&files, &cache, "").await;
        lock(&files.files).remove(case.remove);
        lock(&files.down).extend_from_slice(case.down);
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(served, case.want, "{}: served", case.name);
        assert_eq!(saved, case.saved, "{}: saved", case.name);
        let (served, _) = run(&files, &cache, "").await;
        assert_eq!(served, case.want, "{}: after one more restart", case.name);
    }
}

#[tokio::test]
async fn a_root_that_is_gone_empties_neither_the_relay_nor_the_copy() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    lock(&files.down).push(ROOT);
    for restart in ["first", "second"] {
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(served, ["a:1", "b:1"], "{restart}: served");
        assert_eq!(saved, ["a", "b"], "{restart}: saved");
    }
    lock(&files.down).clear();
    let (served, _) = run(&files, &cache, "").await;
    assert_eq!(served, ["a:1", "b:1"], "the root is back");
}

#[tokio::test]
async fn an_empty_copy_counts_no_generation() {
    let (files, cache) = source(true);
    let generation = look(&files, &cache, "").await.generation;
    // the two places answer in turn, as they do without a copy
    let again = look(&files, &Cache::default(), "").await.generation;
    assert_eq!((generation, again), (2, 2));
}

#[tokio::test]
async fn the_restored_files_of_the_default_flag_set_serve_while_the_source_cannot_give_them() {
    struct Case {
        name: &'static str,
        entry: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the file does not parse",
            entry: "d/g.yaml",
            break_it: |files| {
                lock(&files.files).insert("d/g.yaml".to_owned(), "f: [".to_owned());
            },
        },
        Case {
            name: "the file is removed",
            entry: "d/g.yaml",
            break_it: |files| {
                lock(&files.files).remove("d/g.yaml");
            },
        },
        Case {
            name: "the file cannot be listed",
            entry: "d/g.yaml",
            break_it: |files| lock(&files.down).push("d/"),
        },
        Case {
            name: "the prefix cannot be listed",
            entry: "d/",
            break_it: |files| lock(&files.down).push("d/"),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        run(&files, &cache, case.entry).await;
        (case.break_it)(&files);
        for restart in ["first", "second"] {
            let (served, saved) = run(&files, &cache, case.entry).await;
            assert_eq!(served, ["a:1", "default:1"], "{}: {restart}", case.name);
            assert_eq!(saved, ["a", "default"], "{}: {restart}", case.name);
        }
    }
}

#[tokio::test]
async fn the_copy_of_the_flags_block_is_not_restored_under_other_sources() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    // the key of the block after the change, and the connection its entry that names none resolves to
    let cases = [
        ("other files", "e/g.yaml", ""),
        ("the same entry under another connection", "d/g.yaml", "d"),
    ];
    for (name, path, fallback) in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![old.clone()]);
        run(&files, &cache, "d/g.yaml").await;

        // the block now names files that cannot be read, and has a key that never read the old ones
        lock(&files.down).push("e/");
        fallback.clone_into(&mut lock(&files.fallback));
        lock(&files.default_keys).clone_from(&vec![old.clone(), new.clone()]);
        for restart in ["first", "second"] {
            let (served, saved) = run(&files, &cache, path).await;
            assert_eq!(served, ["a:1"], "{name}: {restart}: served");
            // the refused copy stays on disk until a pass serves `default`
            assert_eq!(saved, ["a", "default"], "{name}: {restart}: saved");
        }
    }
}

/// A sender that is dropped without sending `true` is a stop too (semaphore: a context that ends).
#[tokio::test]
async fn the_run_ends_and_writes_the_copy_however_the_stop_arrives() {
    struct Case {
        name: &'static str,
        stop: fn(watch::Sender<bool>),
    }
    let cases = [
        Case {
            name: "true is sent",
            stop: |stop| {
                stop.send_replace(true);
            },
        },
        Case {
            name: "the sender is dropped",
            stop: drop,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        // the first save fails, so a later one has to write the copy
        cache.1.send_replace(1);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) =
            (Arc::<ManualWaiter>::clone(&waiter), waiter);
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
        let mut failing = cache.1.subscribe();
        let failed = tokio::time::timeout(scaled(GUARD), failing.wait_for(|left| *left == 0))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(failed, "{}: nothing was saved", case.name);

        (case.stop)(stop);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: the run ends", case.name);
        let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
        assert_eq!(saved, ["a"], "{}", case.name);
    }
}

struct Step {
    name: &'static str,
    change: fn(&Bucket),
    want: &'static [&'static str],
    readiness: Readiness,
}

#[tokio::test]
async fn a_source_that_cannot_be_listed_keeps_what_it_published_and_reads_nothing() {
    let (files, _) = source(true);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let shared: Arc<dyn Source> = Arc::<Bucket>::clone(&files);
    let cfg = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: ["one/", "two/"]
            .into_iter()
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: prefix.to_owned(),
            })
            .collect(),
        default_set: None,
    };
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("c".to_owned(), shared)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    let (stop, stopped) = watch::channel(false);
    let waiter = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&waiter),
        Arc::<ManualWaiter>::clone(&waiter),
    );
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

    let steps = [
        Step {
            name: "both listed",
            change: |_| {},
            want: &["a:1", "b:1"],
            readiness: Readiness::Ready("serving"),
        },
        Step {
            name: "one source down, the shared flag file changed",
            change: |files| {
                lock(&files.down).push("one/");
                let two = FLAG.to_owned() + &FLAG.replace("f:", "g:");
                lock(&files.files).insert("f.yaml".to_owned(), two);
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "its flag set file removed while it is down",
            change: |files| {
                lock(&files.files).remove("one/a.yaml");
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "listed again",
            change: |files| lock(&files.down).clear(),
            want: &["b:2"],
            readiness: Readiness::Ready("serving"),
        },
    ];
    let mut passes = 0_u64;
    for (number, step) in steps.iter().enumerate() {
        (step.change)(&files);
        if number > 0 {
            waiter.tick();
            waiter.tick();
        }
        passes = passes.saturating_add(2);
        let looked = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= passes))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "{}: no pass", step.name);
        let mut served: Vec<String> = registry
            .load()
            .sets()
            .map(|set| format!("{}:{}", set.name, set.flags.len()))
            .collect();
        served.sort();
        assert_eq!(served, step.want, "{}", step.name);
        assert_eq!(status.readiness(), step.readiness, "{}", step.name);
    }
    stop.send_replace(true);
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

/// Change what the source gives for the file of the flag set `a`.
type Break = fn(&Bucket);

fn unparsable(files: &Bucket) {
    lock(&files.files).insert("one/a.yaml".to_owned(), "name: [".to_owned());
}

fn empty(files: &Bucket) {
    lock(&files.files).insert("one/a.yaml".to_owned(), String::new());
}

fn refused(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::Denied);
}

fn over_the_request_limit(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::Throttled);
}

fn not_listed(files: &Bucket) {
    lock(&files.down).push("one/");
}

/// Who the flag set `a` shares its claim with.
#[derive(Clone, Copy)]
enum Claim {
    ApiKey,
    PublicFlagKey,
    Alone,
}

/// One restart: what is served and whose the shared key is.
async fn check(files: &Arc<Bucket>, cache: &Cache, claim: Claim, want: &str, at: &[&str]) {
    let seen = look(files, cache, "").await;
    assert_eq!(seen.served, [format!("{want}:1")], "{at:?}: served");
    if !matches!(claim, Claim::PublicFlagKey) {
        let answers = seen
            .registry
            .load()
            .resolve("shared")
            .map(|s| s.name.clone());
        assert_eq!(answers.as_deref(), Some(want), "{at:?}: the key");
    }
}

#[tokio::test]
async fn a_restored_flag_set_that_the_source_cannot_give_yields_to_a_live_one() {
    struct Case {
        name: &'static str,
        claim: Claim,
        break_it: Break,
    }
    let case = |name, claim, break_it: Break| Case {
        name,
        claim,
        break_it,
    };
    let cases = [
        case("does not parse, shared API key", Claim::ApiKey, unparsable),
        case("is refused, shared API key", Claim::ApiKey, refused),
        case("is empty, shared API key", Claim::ApiKey, empty),
        case(
            "waits for the request limit, shared API key",
            Claim::ApiKey,
            over_the_request_limit,
        ),
        case("is not listed, shared API key", Claim::ApiKey, not_listed),
        case(
            "does not parse, shared public flag key",
            Claim::PublicFlagKey,
            unparsable,
        ),
        case(
            "is refused, shared public flag key",
            Claim::PublicFlagKey,
            refused,
        ),
        case(
            "is empty, shared public flag key",
            Claim::PublicFlagKey,
            empty,
        ),
        case(
            "is not listed, shared public flag key",
            Claim::PublicFlagKey,
            not_listed,
        ),
        case("does not parse, alone", Claim::Alone, unparsable),
        case("is refused, alone", Claim::Alone, refused),
        case("is empty, alone", Claim::Alone, empty),
    ];
    for case in cases {
        let keys = match case.claim {
            Claim::PublicFlagKey => "public: true\n",
            Claim::ApiKey | Claim::Alone => "apiKeys: [shared]\n",
        };
        let set = format!("{keys}flags:\n  - key: f.yaml\n");
        let files = Arc::new(Bucket::default());
        lock(&files.files).insert("f.yaml".to_owned(), FLAG.to_owned());
        lock(&files.files).insert("one/a.yaml".to_owned(), set.clone());
        let cache = Cache::default();
        run(&files, &cache, "").await;

        (case.break_it)(&files);
        let alone = matches!(case.claim, Claim::Alone);
        if !alone {
            lock(&files.files).insert("two/b.yaml".to_owned(), set.clone());
        }
        let want = if alone { "a" } else { "b" };
        for restart in ["first", "second"] {
            check(&files, &cache, case.claim, want, &[case.name, restart]).await;
        }

        // the source gives the file again: the earlier source has the claim
        lock(&files.fails).clear();
        lock(&files.down).clear();
        lock(&files.files).insert("one/a.yaml".to_owned(), set);
        check(&files, &cache, case.claim, "a", &[case.name, "given again"]).await;
    }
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

fn saved_keys(cache: &Cache) -> Vec<String> {
    let mut keys: Vec<String> = lock(&cache.0)
        .iter()
        .flat_map(|set| set.api_keys.iter().map(|key| key.expose().to_owned()))
        .collect();
    keys.sort();
    keys
}

/// The provider of the flag set `a`.
fn provider(registry: &Registry) -> Option<SegmentsHandle> {
    let snapshot = registry.load();
    let mut sets = snapshot.sets();
    sets.find(|set| set.name == "a")
        .and_then(|set| set.segments.clone())
}

/// The provider that the restart restores, and the one that serves once every place was looked at.
async fn restart_providers(
    files: &Arc<Bucket>,
    cache: &Cache,
) -> (Option<SegmentsHandle>, Option<SegmentsHandle>) {
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(files, cache, "", &registry, &status);
    files.held.send_replace(true);
    let mut listed = files.listed.subscribe();
    listed.mark_unchanged();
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
    // the lanes list only after every place was restored
    let asked = tokio::time::timeout(GUARD, listed.changed()).await;
    assert!(matches!(asked, Ok(Ok(()))), "no place was listed");
    let restored = provider(&registry);
    files.held.send_replace(false);
    let want = u64::try_from(places).unwrap_or_default();
    let mut seen = status.subscribe();
    let looked = tokio::time::timeout(GUARD, seen.wait_for(|passes| *passes >= want))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    let serving = provider(&registry);
    stop.send_replace(true);
    let joined = tokio::time::timeout(GUARD, task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    (restored, serving)
}

#[tokio::test]
async fn a_restored_segment_provider_is_kept_while_its_file_cannot_be_used() {
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the read is denied",
            break_it: |files| {
                lock(&files.fails).insert("seg/s.yaml", || SourceError::Denied);
            },
        },
        Case {
            name: "the content is not valid",
            break_it: |files| {
                lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: [".to_owned());
            },
        },
        Case {
            name: "the file that the key names is not there",
            break_it: |files| {
                lock(&files.files).remove("seg/s.yaml");
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        let (restored, serving) = restart_providers(&files, &cache).await;
        let same = restored
            .zip(serving)
            .is_some_and(|(restored, serving)| Arc::ptr_eq(&restored.0, &serving.0));
        assert!(same, "{}: a new provider was made", case.name);
    }
}

// a name defined twice: what a restore serves is what the read served, the first definition of the list
#[tokio::test]
async fn a_restore_keeps_the_first_definition_of_a_name() {
    let (files, cache) = source(false);
    for (key, member) in [("seg/t.yaml", "u1"), ("seg/s.yaml", "u2")] {
        lock(&files.files).insert(
            key.to_owned(),
            format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, members: [{member}]}}\n"
            ),
        );
    }
    // the list order is not the key order
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/t.yaml\n  - key: seg/s.yaml\n"
            .to_owned(),
    );
    run(&files, &cache, "").await;
    // once when the sources answer after the restore
    let logs = capture_logs();
    restart_providers(&files, &cache).await;
    assert_eq!(
        logs.lines_with("a segment name is defined twice"),
        1,
        "{}",
        logs.text()
    );
    // with nothing listed, the restore alone tells of the conflict
    lock(&files.down).extend(["one/", "seg/"]);
    let logs = capture_logs();
    let (restored, _) = restart_providers(&files, &cache).await;
    assert_eq!(
        logs.lines_with("a segment name is defined twice"),
        1,
        "{}",
        logs.text()
    );
    let restored = restored.expect("a restored provider").0;
    let mut members = Vec::new();
    for id in ["u1", "u2"] {
        let got = restored.prefetch_traced(&[("s", id)], &Trace::off()).await;
        let state = got.state("s", Some(&serde_json::Value::String(id.to_owned())));
        members.push((id, state == SegmentState::Member));
    }
    assert_eq!(members, [("u1", true), ("u2", false)]);
    let want = SegmentConflict {
        name: "s".to_owned(),
        kept: "c/seg/t.yaml".to_owned(),
        skipped: "c/seg/s.yaml".to_owned(),
    };
    assert_eq!(restored.conflicts(), [want]);
}

#[tokio::test]
async fn a_save_that_failed_is_tried_again() {
    let (files, cache) = source(true);
    cache.1.send_replace(1);
    let (_, saved) = run(&files, &cache, "").await;
    assert_eq!(saved, ["a", "b"]);
}

#[tokio::test]
async fn the_segments_of_a_restored_flag_set_stay_while_their_file_cannot_be_given() {
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the file cannot be listed",
            break_it: |files| lock(&files.down).push("seg/"),
        },
        Case {
            name: "the file cannot be read",
            break_it: |files| {
                lock(&files.fails).insert("seg/s.yaml", || SourceError::Denied);
            },
        },
        Case {
            name: "the file does not parse",
            break_it: |files| {
                lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: [".to_owned());
            },
        },
        Case {
            name: "the file is removed",
            break_it: |files| {
                lock(&files.files).remove("seg/s.yaml");
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            assert_eq!(seen(&looked).0, ["a"], "{}: {restart}", case.name);
        }
    }
}

/// Across a restart the saved copy of a flag set file says who reaches it until the file is read again: one saved under
/// keys is not served without a key, one saved as public is.
#[tokio::test]
async fn a_flag_set_file_turned_public_or_keyed_is_restored_as_it_was_saved() {
    const KEYED: &str = "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n";
    const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";
    for (name, before, after) in [
        ("keyed to public", KEYED, OPEN),
        ("public to keyed", OPEN, KEYED),
    ] {
        let (files, cache) = source(false);
        let write = |text: &str| {
            lock(&files.files).insert("one/a.yaml".to_owned(), text.to_owned());
        };
        // whether the key and no key reach the flag set
        let reached = async || {
            let snapshot = look(&files, &cache, "").await.registry.load();
            (
                snapshot.resolve("set-a").is_some(),
                snapshot.public().is_some(),
            )
        };
        let of = |text: &str| (text == KEYED, text == OPEN);
        write(before);
        assert_eq!(reached().await, of(before), "{name}: saved");
        write(after);
        lock(&files.down).push("one/");
        assert_eq!(reached().await, of(before), "{name}: restored");
        lock(&files.down).clear();
        assert_eq!(reached().await, of(after), "{name}: read");
        lock(&files.down).push("one/");
        assert_eq!(reached().await, of(after), "{name}: restored again");
    }
}

/// semaphore `notePublic`: a public flag set is named once however it came to be served, also one of the saved copy
/// that the first pass takes away, and not again by a pass that changes nothing.
#[tokio::test]
async fn a_restored_public_flag_set_is_named_once() {
    const TOLD: &str = "flag set is served without an API key (public)";
    const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the first pass removes the set",
            break_it: |files| {
                lock(&files.files).remove("one/a.yaml");
            },
        },
        Case {
            name: "the first pass refuses the file",
            break_it: |files| {
                lock(&files.files).insert(
                    "one/a.yaml".to_owned(),
                    "flags:\n  - key: f.yaml\n".to_owned(),
                );
            },
        },
        Case {
            name: "nothing changed",
            break_it: |_| {},
        },
        Case {
            name: "the source cannot be listed",
            break_it: |files| lock(&files.down).push("one/"),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("one/a.yaml".to_owned(), OPEN.to_owned());
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        let logs = capture_logs();
        look(&files, &cache, "").await;
        assert_eq!(logs.lines_with(TOLD), 1, "{}: {}", case.name, logs.text());
    }
}

/// A saved flag set `default` that had API keys is not restored once the `flags` block has none: the first pass alone
/// may serve it without a key. One that was public and still is comes back as before.
#[tokio::test]
async fn a_restored_default_flag_set_is_public_only_if_it_was_saved_public() {
    type Break = fn(&Bucket);
    struct Case {
        name: &'static str,
        saved: Vec<String>,
        now: Vec<String>,
        served: &'static [&'static str],
        public: bool,
    }
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let cases = [
        Case {
            name: "every key removed",
            saved: vec![key.clone()],
            now: Vec::new(),
            served: &["a:1"],
            public: false,
        },
        Case {
            name: "public before and now",
            saved: Vec::new(),
            now: Vec::new(),
            served: &["a:1", "default:1"],
            public: true,
        },
        Case {
            name: "keys kept",
            saved: vec![key.clone()],
            now: vec![key],
            served: &["a:1", "default:1"],
            public: false,
        },
    ];
    // no pass of any place ends, or each ends and reads nothing of the block
    let downs: [(&str, Break); 2] = [
        ("no pass ends", |files| lock(&files.down).push(PANICS)),
        ("a pass that reads nothing", |files| {
            lock(&files.down).push("one/");
            lock(&files.fails).insert("d/g.yaml", || SourceError::failed("down"));
        }),
    ];
    for case in cases {
        for (store, take_down) in downs {
            let (files, cache) = source(false);
            lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
            lock(&files.default_keys).clone_from(&case.saved);
            run(&files, &cache, "d/g.yaml").await;

            lock(&files.default_keys).clone_from(&case.now);
            take_down(&files);
            for restart in ["first", "second"] {
                let at = format!("{}, {store}, {restart}", case.name);
                let looked = look(&files, &cache, "d/g.yaml").await;
                assert_eq!(looked.served, case.served, "{at}");
                let public = looked.registry.load().public().is_some();
                assert_eq!(public, case.public, "{at}: public");
            }
        }
    }
}

/// A copy that the `flags` block refuses for its sources stays on disk until a pass serves `default`: reverting the
/// edit, or the binary, while the store is down finds it again.
#[tokio::test]
async fn a_copy_refused_for_its_definition_stays_until_a_pass_serves_default() {
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    lock(&files.default_keys).push(key);
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.down).push("one/");
    for name in ["d/g.yaml", "d/typo.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    let typo = look(&files, &cache, "d/typo.yaml").await;
    assert_eq!(typo.served, ["a:1"], "mistyped: served");
    assert_eq!(typo.saved, ["a", "default"], "mistyped: saved");
    let reverted = look(&files, &cache, "d/g.yaml").await;
    assert_eq!(reverted.served, ["a:1", "default:1"], "reverted: served");
}

/// New content that is too large for the cache directory cannot replace the copy: a copy that holds a removed key
/// goes rather than stays.
#[tokio::test]
async fn a_removed_key_does_not_stay_in_a_copy_that_cannot_be_replaced() {
    let (files, cache) = source(false);
    run(&files, &cache, "").await;
    assert_eq!(saved_keys(&cache), ["set-a"], "the first copy");

    cache.3.store(FLAG.len(), Ordering::Relaxed);
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    lock(&files.files).insert("f.yaml".to_owned(), format!("{FLAG}# over the limit\n"));
    let looked = look(&files, &cache, "").await;
    assert_eq!(seen(&looked).1, ["set-new"], "live");
    assert_eq!(saved_keys(&cache), Vec::<String>::new(), "the copy");
}

/// A poll loop that goes on until the test stops it, so that what the writer does between passes is seen (a stop
/// saves once more, whatever failed before).
struct Running {
    status: Arc<Status>,
    waiter: Arc<ManualWaiter>,
    reload: watch::Sender<ReloadedPlaces>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    fn start(files: &Arc<Bucket>, cache: &Cache, default_key: &str) -> Self {
        Self::start_with(files, cache, default_key, |loader| loader)
    }

    fn start_with(
        files: &Arc<Bucket>,
        cache: &Cache,
        default_key: &str,
        change: impl FnOnce(Loader) -> Loader,
    ) -> Self {
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(files, cache, default_key, &registry, &status);
        let loader = change(loader);
        let (reload, changed) = watch::channel(ReloadedPlaces::default());
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
        let task = tokio::spawn(run_lanes(
            loader.with_reload(changed),
            Schedule {
                settings: PollSettings::default(),
                waits,
                spread: Spread::new(7),
            },
            stopped,
            None,
            None,
        ));
        Self {
            status,
            waiter,
            reload,
            stop,
            task,
        }
    }

    /// Let passes go by until `done` holds; false when it never did.
    async fn passes_until(&self, done: impl Fn(u64) -> bool + Send + Sync) -> bool {
        let seen = self.status.subscribe();
        semaffore_testhelpers::wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            self.waiter.tick();
            done(*seen.borrow())
        })
        .await
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), self.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    }
}

/// The smaller copy, made when new content is over the limit, is saved like any other: a save that fails or panics
/// ends no lane, and it is tried again while the copy holds a removed key.
#[tokio::test]
async fn a_smaller_copy_that_cannot_be_saved_is_tried_again() {
    for (name, wrong) in [("fails", SAVE_FAILS), ("panics", SAVE_PANICS)] {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        cache.3.store(FLAG.len(), Ordering::Relaxed);
        cache.5.store(wrong, Ordering::Relaxed);
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        lock(&files.files).insert("f.yaml".to_owned(), format!("{FLAG}# over the limit\n"));

        let running = Running::start(&files, &cache, "");
        let gone = running
            .passes_until(|_| saved_keys(&cache).is_empty())
            .await;
        assert!(gone, "{name}: the removed key stays in the copy");
        assert_eq!(cache.5.load(Ordering::Relaxed), 0, "{name}: it went wrong");
        running.stopped().await;
    }
}

/// The copy of the flag set `default` that is refused for its definition follows the keys of the `flags` block: a
/// reload that removes a key, or the whole block, removes it from the copy.
#[tokio::test]
async fn a_key_removed_by_a_reload_leaves_the_refused_copy() {
    let [first, second] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    for (name, after) in [("one key", Some(second.clone())), ("the whole block", None)] {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![first.clone(), second.clone()]);
        run(&files, &cache, "d/g.yaml").await;
        lock(&files.fails).insert("d/typo.yaml", || SourceError::failed("down"));
        // the keys of the saved copy of `default`, none when there is no such copy
        let copy = || {
            let saved = lock(&cache.0).clone();
            saved.iter().find(|set| set.name == "default").map(|set| {
                let keys = set.api_keys.iter().map(|key| key.expose().to_owned());
                keys.collect::<Vec<_>>()
            })
        };

        let running = Running::start(&files, &cache, "d/typo.yaml");
        let ready = running.passes_until(|passes| passes >= 3).await;
        assert!(ready, "{name}: not every place was looked at");
        assert_eq!(copy().map(|keys| keys.len()), Some(2), "{name}: before");

        let default_set = after.as_ref().map(|key| DefaultSet {
            connection: "c".to_owned(),
            api_keys: vec![ApiKey::from(key.clone())],
            segments: Vec::new(),
            sources: vec![Entry {
                connection: None,
                key: Some("d/typo.yaml".to_owned()),
                prefix: None,
            }],
        });
        running.reload.send_replace(ReloadedPlaces {
            set_sources: ["one/", "two/"]
                .map(|prefix| SetSource {
                    connection: "c".to_owned(),
                    prefix: prefix.to_owned(),
                })
                .to_vec(),
            default_set,
        });
        let want = after.map(|key| vec![key]);
        let followed = running.passes_until(|_| copy() == want).await;
        assert!(followed, "{name}: the removed key stays in the copy");
        running.stopped().await;
    }
}

/// A copy whose saves wait while the gate is shut; `entered` counts the saves that were asked for.
struct Gated {
    cache: Cache,
    open: Arc<watch::Sender<bool>>,
    entered: Arc<watch::Sender<usize>>,
}

impl SnapshotCache for Gated {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        self.cache.restore()
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.entered
                .send_modify(|entered| *entered = entered.saturating_add(1));
            assert!(self.open.subscribe().wait_for(|open| *open).await.is_ok());
            self.cache.save(sets).await
        })
    }
}

/// A reload that comes during a slow save is followed although no other reload can come afterwards: the removed key
/// leaves the refused copy, in the next save and in the last one.
#[tokio::test]
async fn a_reload_during_a_save_is_followed_after_its_sender_is_gone() {
    let [first, second] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    for (name, stopped_during_save) in [("the stop during the save", true), ("a later stop", false)]
    {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![first.clone(), second.clone()]);
        run(&files, &cache, "d/g.yaml").await;
        lock(&files.fails).insert("d/typo.yaml", || SourceError::failed("down"));
        // new content, so that the writer saves
        put(
            &files,
            "one/a.yaml",
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n",
        );
        let copy = || {
            let saved = lock(&cache.0).clone();
            saved.iter().find(|set| set.name == "default").map(|set| {
                let keys = set.api_keys.iter().map(|key| key.expose().to_owned());
                keys.collect::<Vec<_>>()
            })
        };

        let open = Arc::new(watch::Sender::new(false));
        let entered = Arc::new(watch::Sender::new(0));
        let running = Running::start_with(&files, &cache, "d/typo.yaml", |loader| {
            loader.with_cache(Box::new(Gated {
                cache: cache.clone(),
                open: Arc::clone(&open),
                entered: Arc::clone(&entered),
            }))
        });
        let ready = running.passes_until(|passes| passes >= 3).await;
        assert!(ready, "{name}: not every place was looked at");
        let saving = running.passes_until(|_| *entered.borrow() > 0).await;
        assert!(saving, "{name}: no save");

        let Running {
            status,
            waiter,
            reload,
            stop,
            task,
        } = running;
        reload.send_replace(ReloadedPlaces {
            set_sources: ["one/", "two/"]
                .map(|prefix| SetSource {
                    connection: "c".to_owned(),
                    prefix: prefix.to_owned(),
                })
                .to_vec(),
            default_set: Some(DefaultSet {
                connection: "c".to_owned(),
                api_keys: vec![ApiKey::from(second.clone())],
                segments: Vec::new(),
                sources: vec![Entry {
                    connection: None,
                    key: Some("d/typo.yaml".to_owned()),
                    prefix: None,
                }],
            }),
        });
        drop(reload);
        if stopped_during_save {
            stop.send_replace(true);
        }
        open.send_replace(true);
        let want = Some(vec![second.clone()]);
        if !stopped_during_save {
            let seen = status.subscribe();
            let followed = semaffore_testhelpers::wait_until(
                Duration::from_millis(1),
                scaled(GUARD),
                async || {
                    waiter.tick();
                    let passed = *seen.borrow();
                    passed > 0 && copy() == want
                },
            )
            .await;
            assert!(followed, "{name}: the removed key stays in the copy");
            stop.send_replace(true);
        }
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: the writer ends");
        assert_eq!(copy(), want, "{name}: the last copy");
    }
}

/// A public copy of the flag set `default` that is refused for its definition stays public: reverting the edit, which
/// gave the block keys and other files, finds it again.
#[tokio::test]
async fn a_public_copy_refused_for_its_definition_is_found_after_a_revert() {
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.down).push("one/");
    for name in ["d/g.yaml", "d/typo.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    lock(&files.default_keys).push(key);
    let edited = look(&files, &cache, "d/typo.yaml").await;
    assert_eq!(edited.served, ["a:1"], "edited: served");
    assert_eq!(edited.saved, ["a", "default"], "edited: saved");

    lock(&files.default_keys).clear();
    let reverted = look(&files, &cache, "d/g.yaml").await;
    assert_eq!(reverted.served, ["a:1", "default:1"], "reverted: served");
}

#[tokio::test]
async fn a_rotated_key_does_not_come_back_from_the_copy() {
    struct Case {
        name: &'static str,
        /// What goes wrong in the run that reads the new key.
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the flag file does not parse",
            break_it: |files| {
                lock(&files.files).insert("f.yaml".to_owned(), "f: [".to_owned());
            },
        },
        Case {
            name: "the request limit cuts the flag file",
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Throttled);
            },
        },
        Case {
            name: "a second connection has nothing saved and is never read",
            break_it: |files| files.apart.store(true, Ordering::Relaxed),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        (case.break_it)(&files);
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, ["set-new"], "{}: live", case.name);
        assert_eq!(saved_keys(&cache), ["set-new"], "{}: saved", case.name);
        lock(&files.down).push("one/");
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, ["set-new"], "{}: restored", case.name);
    }
}

/// A save that failed can leave a copy from before a key was removed. A restart serves it until the flag set file is
/// read and parses: that read refuses a key that is gone from it, whatever else cannot be read.
#[tokio::test]
async fn a_key_of_an_older_copy_is_refused_at_the_first_read_of_its_flag_set_file() {
    struct Case {
        name: &'static str,
        /// The flag set file when the relay starts again, none when it is gone.
        now: Option<&'static str>,
        /// What else is wrong at that start.
        break_it: fn(&Bucket),
        want: &'static [&'static str],
    }
    const NEW: &str = "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n";
    let cases = [
        Case {
            name: "all else reads",
            now: Some(NEW),
            break_it: |_| {},
            want: &["set-new"],
        },
        Case {
            name: "the flag file does not parse",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.files).insert("f.yaml".to_owned(), "f: [".to_owned());
            },
            want: &["set-new"],
        },
        Case {
            name: "the flag file is refused by the store",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Denied);
            },
            want: &["set-new"],
        },
        Case {
            name: "the request limit cuts the flag file",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Throttled);
            },
            want: &["set-new"],
        },
        Case {
            name: "the flag set file names a file that is not there",
            now: Some("apiKeys: [set-new]\nflags:\n  - key: gone.yaml\n"),
            break_it: |_| {},
            want: &["set-new"],
        },
        Case {
            name: "the flag set file does not parse: the copy stands, as before the restart",
            now: Some("apiKeys: ["),
            break_it: |_| {},
            want: &["set-a"],
        },
        Case {
            name: "the store refuses the flag set file",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("one/a.yaml", || SourceError::Denied);
            },
            want: &["set-a"],
        },
        Case {
            name: "the flag set file is gone",
            now: None,
            break_it: |_| {},
            want: &[],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        assert_eq!(saved_keys(&cache), ["set-a"], "{}: the copy", case.name);
        lock(&files.files).remove("one/a.yaml");
        if let Some(text) = case.now {
            lock(&files.files).insert("one/a.yaml".to_owned(), text.to_owned());
        }
        (case.break_it)(&files);
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, case.want, "{}: served", case.name);
    }
}

#[tokio::test]
async fn a_rotated_key_of_the_bootstrap_file_does_not_come_back_before_the_first_pass() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    lock(&files.default_keys).clone_from(&vec![old]);
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.default_keys).clone_from(&vec![new.clone()]);
    // no pass of any place ends, so what answers is what was restored
    lock(&files.down).push(PANICS);
    let mut want = vec![new, "set-a".to_owned()];
    want.sort();
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "d/g.yaml").await;
        assert_eq!(seen(&looked).1, want, "{restart}: served");
        assert_eq!(saved_keys(&cache), want, "{restart}: saved");
    }
}

#[tokio::test]
async fn the_content_checksum_takes_nothing_from_the_api_keys() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    let mut checksums = Vec::new();
    for keys in [vec![old.clone()], vec![old, new]] {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&keys);
        checksums.push(look(&files, &cache, "d/g.yaml").await.checksum);
    }
    assert_eq!(checksums.first(), checksums.last());
}

#[tokio::test]
async fn info_lists_no_restored_file_that_the_flag_set_no_longer_names() {
    struct Case {
        name: &'static str,
        /// The entry of the `flags` block before and after the restart.
        entry: (&'static str, &'static str),
        /// The flag file of the flag set file after the restart.
        named: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the source of the flags block changes",
            entry: ("d/a.yaml", "d/b.yaml"),
            named: "f.yaml",
            want: &["d/b.yaml", "f.yaml"],
        },
        Case {
            name: "the flag set file names another flag file",
            entry: ("d/a.yaml", "d/a.yaml"),
            named: "h.yaml",
            want: &["d/a.yaml", "h.yaml"],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/a.yaml".to_owned(), FLAG.replace("f:", "a:"));
        lock(&files.files).insert("d/b.yaml".to_owned(), FLAG.replace("f:", "b:"));
        lock(&files.files).insert("h.yaml".to_owned(), FLAG.to_owned());
        run(&files, &cache, case.entry.0).await;
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            format!("apiKeys: [set-a]\nflags:\n  - key: {}\n", case.named),
        );
        let looked = look(&files, &cache, case.entry.1).await;
        let flags: Vec<String> = seen(&looked)
            .2
            .into_iter()
            .filter(|key| !key.starts_with("flagsets/"))
            .collect();
        assert_eq!(flags, case.want, "{}", case.name);
    }
}

/// Every place of a connection knows the saved flag sets of it, and the segments of each are built, and read from
/// their store, once.
#[tokio::test]
async fn a_saved_flag_set_is_restored_once_however_many_places_share_its_connection() {
    let (files, cache) = source(false);
    lock(&files.files).insert(
        "seg/s.yaml".to_owned(),
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v, mode: snapshot}\n".to_owned(),
    );
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    let before = files.store.set_reads();
    // no pass of any place ends, so only the restore reads the store
    lock(&files.down).push(PANICS);
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(files.store.set_reads().saturating_sub(before), 1);
}

#[tokio::test]
async fn info_lists_no_file_of_a_flag_set_that_lost_its_key() {
    let (files, cache) = source(true);
    lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
    lock(&files.files).insert(
        "two/b.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(seen(&looked).2, ["f.yaml", "flagsets/25fcc77dbf8b.yaml"]);
}

#[tokio::test]
async fn a_first_pass_that_panics_keeps_the_restored_default_flag_set_in_the_copy() {
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;
    lock(&files.down).push(PANICS);
    let (served, saved) = run(&files, &cache, "d/g.yaml").await;
    assert_eq!(served, ["a:1", "default:1"], "served");
    assert_eq!(saved, ["a", "default"], "saved");
}

/// The files of every saved flag set, one line each.
fn saved_files(cache: &Cache) -> Vec<String> {
    lock(&cache.0)
        .iter()
        .flat_map(|set| {
            set.objects
                .iter()
                .map(|object| format!("{}:{}", set.name, object.key))
        })
        .collect()
}

#[tokio::test]
async fn a_failed_segments_listing_does_not_grow_the_copy() {
    let (files, cache) = source(false);
    let segments =
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
    lock(&files.files).insert("seg/s.yaml".to_owned(), segments.to_owned());
    lock(&files.files).insert("more/t.yaml".to_owned(), segments.replace("s,", "t,"));
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n  - key: more/t.yaml\n"
            .to_owned(),
    );
    run(&files, &cache, "").await;
    let want = ["a:f.yaml", "a:seg/s.yaml", "a:more/t.yaml"];
    assert_eq!(saved_files(&cache), want);
    let saves = cache.2.load(Ordering::Relaxed);
    lock(&files.down).push("more/");
    for restart in ["first", "second", "third"] {
        run(&files, &cache, "").await;
        assert_eq!(saved_files(&cache), want, "{restart}");
        assert_eq!(cache.2.load(Ordering::Relaxed), saves, "{restart}: saves");
    }
}

#[tokio::test]
async fn a_flag_set_refused_for_an_empty_api_key_entry_leaves_the_relay_and_the_copy() {
    struct Case {
        name: &'static str,
        /// The `apiKeys` line of the file when it is saved, and after.
        saved: &'static str,
        now: &'static str,
    }
    let case = |name, saved, now| Case { name, saved, now };
    let cases = [
        case("a null entry", "apiKeys: [set-a]\n", "apiKeys: [null]\n"),
        case("an empty entry", "apiKeys: [set-a]\n", "apiKeys: [\"\"]\n"),
        case(
            "a null entry beside a key",
            "apiKeys: [set-a]\n",
            "apiKeys: [set-a, null]\n",
        ),
        case("the keys are removed", "apiKeys: [set-a]\n", ""),
        case("public is removed", "public: true\n", ""),
        case(
            "a public set gets a null entry",
            "public: true\n",
            "apiKeys: [null]\n",
        ),
    ];
    for case in cases {
        let (files, cache) = source(false);
        let set = |keys: &str| format!("{keys}flags:\n  - key: f.yaml\n");
        lock(&files.files).insert("one/a.yaml".to_owned(), set(case.saved));
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(
            (served, saved),
            (vec!["a:1".to_owned()], vec!["a".to_owned()])
        );

        lock(&files.files).insert("one/a.yaml".to_owned(), set(case.now));
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let none = Vec::<String>::new();
            assert_eq!(looked.served, none, "{}: {restart}: served", case.name);
            assert_eq!(looked.saved, none, "{}: {restart}: saved", case.name);
            assert_eq!(answers(&looked, "set-a"), none, "{}: {restart}", case.name);
        }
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

#[tokio::test]
async fn a_flag_set_never_serves_what_was_saved_for_its_name_in_another_place() {
    struct Case {
        name: &'static str,
        /// Where the saved flag set file was, and whether it is still there after the restart.
        saved: (&'static str, bool),
    }
    let cases = [
        Case {
            name: "the saved file of another place is gone",
            saved: ("two/a.yaml", false),
        },
        Case {
            name: "the saved file of another place is still there",
            saved: ("two/a.yaml", true),
        },
        Case {
            name: "the saved file of the same place is gone",
            saved: ("one/old/a.yaml", false),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).remove("one/a.yaml");
        lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
        let (saved, stays) = case.saved;
        lock(&files.files).insert(
            saved.to_owned(),
            "apiKeys: [set-b]\nflags:\n  - key: g.yaml\n".to_owned(),
        );
        run(&files, &cache, "").await;
        if !stays {
            lock(&files.files).remove(saved);
        }
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        lock(&files.fails).insert("f.yaml", || SourceError::Denied);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let got = (answers(&looked, "set-a"), answers(&looked, "set-b"));
            // the new file claims the name and has nothing of its own to serve
            let none = (Vec::<String>::new(), Vec::<String>::new());
            assert_eq!(got, none, "{}: {restart}", case.name);
        }
    }
}

#[tokio::test]
async fn a_segments_file_the_store_refuses_leaves_the_relay_serving() {
    struct Case {
        name: &'static str,
        failure: Failure,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "denied",
            failure: || SourceError::Denied,
            want: "degraded",
        },
        Case {
            name: "too large",
            failure: || SourceError::TooLarge,
            want: "degraded",
        },
        Case {
            name: "the store fails",
            failure: || SourceError::failed("down"),
            want: "degraded",
        },
    ];
    for case in cases {
        let (files, cache) = source(true);
        lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: []".to_owned());
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        lock(&files.fails).insert("seg/s.yaml", case.failure);
        let looked = look(&files, &cache, "").await;
        assert_eq!(looked.served, ["b:1"], "{}", case.name);
        assert_eq!(
            looked.readiness,
            Readiness::Ready(case.want),
            "{}",
            case.name
        );
    }
}

/// semaphore `Consumer.apply`: the status lists the first 20 unusable flag set files.
#[tokio::test]
async fn info_lists_the_first_twenty_unusable_flag_set_files() {
    let (files, cache) = source(false);
    for number in 10..25 {
        for place in ["one", "two"] {
            lock(&files.files).insert(format!("{place}/b{number}.yaml"), "flags: [".to_owned());
        }
    }
    let looked = look(&files, &cache, "").await;
    let want: Vec<String> = (10..25)
        .map(|number| format!("c/one/b{number}.yaml"))
        .chain((10..15).map(|number| format!("c/two/b{number}.yaml")))
        .collect();
    assert_eq!(looked.invalid, want);
}

/// `/info` lists the files of what is served: not those of a flag set that lost its claim, nor those of a
/// definition that is not served yet.
#[tokio::test]
async fn info_lists_the_files_of_what_is_served() {
    struct Case {
        name: &'static str,
        start: fn(&Bucket),
        change: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the set that lost its claim reads a file of the one whose source is down",
            start: |files| {
                for set in ["one/a.yaml", "two/b.yaml"] {
                    lock(&files.files).insert(
                        set.to_owned(),
                        "apiKeys: [shared]\nflags:\n  - key: f.yaml\n".to_owned(),
                    );
                }
            },
            change: |files| {
                lock(&files.down).push("one/");
                lock(&files.files).insert(
                    "f.yaml".to_owned(),
                    FLAG.to_owned() + &FLAG.replace("f:", "g:"),
                );
            },
        },
        Case {
            name: "the new definition names a segments file that never loaded",
            start: |_| {},
            change: |files| {
                lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
                lock(&files.files).insert(
                    "one/a.yaml".to_owned(),
                    "apiKeys: [set-a]\nflags:\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n"
                        .to_owned(),
                );
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        (case.start)(&files);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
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
        let mut listed = Vec::new();
        for (passes, change) in [(2, false), (4, true)] {
            if change {
                (case.change)(&files);
                waiter.tick();
                waiter.tick();
            }
            let looked = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= passes))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(looked, "{}: no pass", case.name);
            let objects: Vec<String> = status
                .report()
                .place
                .objects
                .iter()
                .map(|object| object.name.clone())
                .collect();
            listed.push(objects);
        }
        assert_eq!(listed.first(), listed.get(1), "{}", case.name);
        assert_eq!(listed.first().map(Vec::len), Some(2), "{}", case.name);
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "{}: the loop is joined",
            case.name
        );
    }
}

/// Semaphore `assignClaims`: a saved set that stands in for a file that does not parse yields its name to a file that
/// is readable, also in the same prefix.
#[tokio::test]
async fn a_readable_file_takes_the_name_of_a_stand_in_beside_it() {
    let files = Arc::new(Bucket::default());
    let cache = Cache::default();
    lock(&files.files).insert("f.yaml".to_owned(), FLAG.to_owned());
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    unparsable(&files);
    lock(&files.files).insert(
        "g.yaml".to_owned(),
        FLAG.to_owned() + &FLAG.replace("f:", "g:"),
    );
    lock(&files.files).insert(
        "one/z.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    assert_eq!(look(&files, &cache, "").await.served, ["x:2"]);
}

/// The restore runs before the lanes: a segment store that never answers holds it only until the stop or the bound.
#[tokio::test]
async fn a_restore_does_not_wait_for_a_silent_segment_store() {
    struct Case {
        name: &'static str,
        stop_first: bool,
    }
    let cases = [
        Case {
            name: "the stop comes",
            stop_first: true,
        },
        Case {
            name: "the bound runs out",
            stop_first: false,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v, mode: snapshot}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        files.store.hang();
        lock(&files.down).push("one/");
        let reads = files.store.set_reads();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let bound = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::new(ManualWaiter::new()),
            Arc::<ManualWaiter>::clone(&bound),
        );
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
        let stuck = tokio::time::timeout(scaled(GUARD), async {
            while files.store.set_reads() == reads {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(stuck.is_ok(), "{}: the restore reads the store", case.name);
        if !case.stop_first {
            bound.tick();
            let served = tokio::time::timeout(scaled(GUARD), async {
                while registry.load().sets().count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(served.is_ok(), "{}: the restored set is served", case.name);
        }
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: the run ends", case.name);
        let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
        assert_eq!(saved, ["a"], "{}: the copy is kept", case.name);
    }
}

/// A clock that stands still.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A cache directory that is refused is not in use: `/info` does not show it, and nothing is counted as a failed save.
#[tokio::test]
async fn a_refused_cache_directory_is_not_shown_as_in_use() {
    let base = tempfile::tempdir().unwrap();
    let file = base.path().join("cache");
    std::fs::write(&file, "not a directory").unwrap();
    let (files, cache) = source(false);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(&files, &cache, "", &registry, &status);
    let loader = loader.with_cache(Box::new(StateDir::new(&file, Arc::new(Epoch))));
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
    let want = u64::try_from(places).unwrap_or_default();
    let looked = tokio::time::timeout(scaled(GUARD), status.subscribe().wait_for(|n| *n >= want))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "no pass");
    stop.send_replace(true);
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let state = status.cache_state();
    assert_eq!((state.enabled, state.save_errors), (false, 0));
}

/// As a first pass refuses it: a restored flag set with a segment connection that has no adapter is not served.
#[tokio::test]
async fn a_restored_flag_set_with_a_connection_without_adapter_is_not_served() {
    struct Case {
        name: &'static str,
        /// The type that connection `v` has at the restart, none when it can be used.
        kind: Option<&'static str>,
        /// The flag sets served after the restart, and the lines that refuse one.
        want: (&'static [&'static str], usize),
    }
    let cases = [
        Case {
            name: "the connection can be used",
            kind: None,
            want: (&["a:1"], 0),
        },
        Case {
            name: "the connection has no adapter",
            kind: Some("redis"),
            want: (&[], 1),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        if let Some(kind) = case.kind {
            lock(&files.unusable).insert("v".to_owned(), kind.to_owned());
        }
        // only the copy can give the flag set
        lock(&files.down).push("one/");
        let logs = capture_logs();
        let (served, _) = run(&files, &cache, "").await;
        assert_eq!(served, case.want.0, "{}: served", case.name);
        let told = logs.lines_with("of a type this relay cannot use");
        assert_eq!(told, case.want.1, "{}: told", case.name);
    }
}

/// A copy whose restore or save panics; it counts the saves that were tried.
struct Panics {
    restore: bool,
    /// The save panics when it is called, before there is a future.
    at_call: bool,
    saves: Arc<watch::Sender<usize>>,
}

impl SnapshotCache for Panics {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move {
            assert!(!self.restore, "the double panics");
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.saves
            .send_modify(|saves| *saves = saves.saturating_add(1));
        assert!(!self.at_call, "the double panics at the call");
        Box::pin(async move {
            // the count is over zero by now: this panics on every call
            assert_eq!(*self.saves.borrow(), 0, "the double panics");
            false
        })
    }
}

#[tokio::test]
async fn a_copy_that_panics_does_not_end_the_lanes() {
    struct Case {
        name: &'static str,
        restore: bool,
        at_call: bool,
    }
    let cases = [
        Case {
            name: "the save panics",
            restore: false,
            at_call: false,
        },
        Case {
            name: "the save panics when it is called",
            restore: false,
            at_call: true,
        },
        Case {
            name: "the restore panics",
            restore: true,
            at_call: false,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let saves = Arc::new(watch::Sender::new(0));
        let loader = loader.with_cache(Box::new(Panics {
            restore: case.restore,
            at_call: case.at_call,
            saves: Arc::clone(&saves),
        }));
        let (stop, stopped) = watch::channel(false);
        let schedule = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&schedule),
            Arc::new(ManualWaiter::new()),
        );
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
        // after a restore that panics nothing is saved
        if !case.restore {
            let mut tried = saves.subscribe();
            let first = tokio::time::timeout(scaled(GUARD), tried.wait_for(|saves| *saves >= 1))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(first, "{}: no save was tried", case.name);
        }
        lock(&files.files).insert(
            "one/c.yaml".to_owned(),
            "apiKeys: [set-c]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        let served = tokio::time::timeout(scaled(GUARD), async {
            while registry.load().sets().count() < 2 {
                schedule.tick();
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(served.is_ok(), "{}: the lanes go on", case.name);
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: joined", case.name);
        assert_eq!(*saves.borrow() == 0, case.restore, "{}: saves", case.name);
        let failed = status.cache_state().save_errors > 0;
        assert_eq!(failed, !case.restore, "{}: counted as failed", case.name);
    }
}

/// A copy whose restore panics, over a copy that holds flag sets.
struct PanicsOnRestore(Cache);

impl SnapshotCache for PanicsOnRestore {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async {
            assert!(self.0.0.is_poisoned(), "the double panics");
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.0.save(sets)
    }
}

/// What the relay could not restore it does not know, so it does not write over the copy: the flag sets of a source
/// that is down stay on disk.
#[tokio::test]
async fn a_restore_that_panics_leaves_the_copy_as_it_is() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    lock(&files.down).push("two/");
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let loader = loader.with_cache(Box::new(PanicsOnRestore(cache.clone())));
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
    let looked = tokio::time::timeout(scaled(GUARD), status.subscribe().wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "no pass");
    stop.send_replace(true);
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
    assert_eq!(saved, ["a", "b"]);
}

/// Go keeps everything that a place published while the place cannot be listed, also when one of its flag sets is the
/// restored one of a flag set file that is not usable.
#[tokio::test]
async fn a_restored_stand_in_does_not_make_an_unlistable_place_read_its_files() {
    let (files, cache) = source(false);
    lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
    lock(&files.files).insert(
        "one/c.yaml".to_owned(),
        "apiKeys: [set-c]\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    lock(&files.files).insert("one/a.yaml".to_owned(), "apiKeys: [".to_owned());
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let (stop, stopped) = watch::channel(false);
    let schedule = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&schedule),
        Arc::new(ManualWaiter::new()),
    );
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
    let served = || {
        let mut served: Vec<String> = registry
            .load()
            .sets()
            .map(|set| format!("{}:{}", set.name, set.flags.len()))
            .collect();
        served.sort();
        served
    };
    let mut seen = status.subscribe();
    let mut passed = async |count: u64| {
        let reached = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "pass {count} did not end");
    };
    // one pass of each of the two places
    passed(2).await;
    assert_eq!(served(), ["a:1", "c:1"], "restored and read");
    lock(&files.down).push("one/");
    let two = format!("{}{}", FLAG.replace("f:", "g:"), FLAG.replace("f:", "h:"));
    lock(&files.files).insert("g.yaml".to_owned(), two);
    // two ticks for each place: a tick may release a place that already passed in this round
    for next in 3..=6 {
        schedule.tick();
        passed(next).await;
    }
    assert_eq!(served(), ["a:1", "c:1"], "unlistable");
    lock(&files.down).clear();
    for next in 7..=10 {
        schedule.tick();
        passed(next).await;
    }
    assert_eq!(served(), ["a:1", "c:2"], "listed again");
    stop.send_replace(true);
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

/// The copy is read as the source is (semaphore `Consumer.Seed` loads it through the same engine).
#[tokio::test]
async fn a_restart_serves_from_the_copy_what_was_served_live() {
    struct Case {
        name: &'static str,
        utf16: bool,
        refused: &'static [&'static str],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "UTF-16 flag set, flag and segments files",
            utf16: true,
            refused: &[],
            want: &["a:2", "default:2"],
        },
        Case {
            name: "a flag the operator refuses stays out",
            utf16: false,
            refused: &["x-tenant"],
            want: &["a:1", "default:1"],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        files.utf16.store(case.utf16, Ordering::Relaxed);
        {
            let mut all = lock(&files.files);
            all.insert(
                "f.yaml".to_owned(),
                format!(
                    "{FLAG}g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes:\n    requestHeaders: [x-tenant]\n"
                ),
            );
            all.insert(
                "one/a.yaml".to_owned(),
                "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: s.yaml\n"
                    .to_owned(),
            );
            all.insert(
                "s.yaml".to_owned(),
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    connection: v\n".to_owned(),
            );
        }
        let live = look(&files, &cache, "f.yaml").await;
        assert_eq!(live.served, ["a:2", "default:2"], "{}: live", case.name);
        lock(&files.down).extend([ROOT]);
        *lock(&files.refused) = case.refused.iter().map(|&name| name.to_owned()).collect();
        let restored = look(&files, &cache, "f.yaml").await;
        assert_eq!(restored.served, case.want, "{}", case.name);
    }
}

/// A build that is not served drops nothing of the saved copy of a restored flag set: when the listing fails later,
/// the restored flags still stand in.
#[tokio::test]
async fn a_build_that_is_not_served_keeps_the_saved_copy_of_a_restored_flag_set() {
    let (files, cache) = source(false);
    {
        let mut all = lock(&files.files);
        let set = "apiKeys: [set-a]\nflags:\n  - prefix: p/\n";
        all.insert("one/a.yaml".to_owned(), set.to_owned());
        all.insert("p/f.yaml".to_owned(), FLAG.to_owned());
    }
    run(&files, &cache, "").await;
    lock(&files.files).remove("p/f.yaml");

    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(&files, &cache, "", &registry, &status);
    let places = u64::try_from(places).unwrap_or_default();
    let (stop, stopped) = watch::channel(false);
    let schedule = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&schedule),
        Arc::new(ManualWaiter::new()),
    );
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
    let looked = tokio::time::timeout(
        scaled(GUARD),
        seen.wait_for(|passes| *passes >= places && status.flag_sources_read()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    let flags = || {
        let sets = registry.load();
        sets.sets().map(|set| set.flags.len()).collect::<Vec<_>>()
    };
    assert_eq!(flags(), [1], "the emptied prefix is refused");

    lock(&files.down).push("p/");
    // a tick lets the lane of one place pass, the one that has waited longest: two rounds reach both
    for _ in 0..places.saturating_mul(2) {
        let next = status.passes().saturating_add(1);
        schedule.tick();
        let looked = tokio::time::timeout(scaled(GUARD), seen.wait_for(|passes| *passes >= next))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "no further pass");
    }
    assert_eq!(flags(), [1], "the listing fails");
    stop.send_replace(true);
    let joined = tokio::time::timeout(scaled(GUARD), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

/// The key of the flag set file, base64.
const SET_KEY: &str = "c2V0LWtleQ==";

fn set_key() -> String {
    let key = String::from_utf8(BASE64.decode(SET_KEY).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// One way the flag files fail when the flag set file turns public.
type Fail = fn(&Bucket);

const SECRET: &str = "secret-flag:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const SECRET_SEGMENT: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";

/// A keyed flag set file with `secret-flag` in one of its two flag files, the text that makes it public, and the key.
fn keyed_files() -> (Arc<Bucket>, Cache, String, String) {
    let key = set_key();
    let body = "flags:\n  - prefix: p/\nsegments:\n  - key: s.yaml\n";
    let files = Arc::new(Bucket::default());
    for (name, text) in [
        ("p/a.yaml", SECRET.to_owned()),
        ("p/b.yaml", OTHER.to_owned()),
        ("s.yaml", SECRET_SEGMENT.to_owned()),
        ("one/a.yaml", format!("apiKeys: [{key}]\n{body}")),
    ] {
        lock(&files.files).insert(name.to_owned(), text);
    }
    (
        files,
        Cache::default(),
        format!("public: true\n{body}"),
        key,
    )
}

fn put(files: &Bucket, name: &str, text: &str) {
    lock(&files.files).insert(name.to_owned(), text.to_owned());
}

/// The ways, by name, and whether the file that was not broken may be served without a key.
fn failures() -> [(&'static str, Fail); 7] {
    [
        ("the request limit cuts the pass", |files| {
            lock(&files.fails).insert("p/a.yaml", || SourceError::Throttled);
        }),
        ("the definition is over its bounds", |files| {
            let many = "  - key: p/a.yaml\n".repeat(1001);
            put(
                files,
                "one/a.yaml",
                &format!("public: true\nflags:\n{many}"),
            );
        }),
        ("every flag file unreadable", |files| {
            for name in ["p/a.yaml", "p/b.yaml"] {
                lock(&files.fails).insert(name, || SourceError::failed("down"));
            }
        }),
        ("the listing is refused", |files| {
            lock(&files.down).push("p/");
            for name in ["p/a.yaml", "p/b.yaml"] {
                lock(&files.fails).insert(name, || SourceError::failed("down"));
            }
        }),
        ("the prefix matches nothing", |files| {
            lock(&files.files).retain(|name, _| !name.starts_with("p/"));
        }),
        ("one of the flag files is broken", |files| {
            put(files, "p/a.yaml", "secret-flag: [");
        }),
        ("the segments file is broken", |files| {
            put(files, "s.yaml", "segments: [");
            lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
        }),
    ]
}

/// What a request without a key and one with the old key got that they must not.
fn behind_the_keys(registry: &Registry, key: &str, at: &str) -> Vec<String> {
    let snapshot = registry.load();
    let mut leaks = Vec::new();
    if snapshot.resolve(key).is_some() {
        leaks.push(format!("{at}: the old key"));
    }
    if let Some(public) = snapshot.public() {
        if public.flags.contains_key("secret-flag") {
            leaks.push(format!("{at}: the flag"));
        }
        // the segments file that was read now, under the public definition, is served
        let segment = public.segments.as_ref().is_some_and(|h| h.0.defines("s"));
        if segment && at.starts_with("the segments") {
            leaks.push(format!("{at}: the segment"));
        }
    }
    leaks
}

#[tokio::test]
async fn a_flag_set_file_turned_public_never_serves_what_was_read_under_its_keys() {
    const TOLD: &str = "a flag set is public now";
    let logs = capture_logs();
    let mut leaks = Vec::new();
    // also with keys that are refused in between
    for (refused, (name, fail)) in failures()
        .into_iter()
        .flat_map(|case| [(false, case), (true, case)])
    {
        let name = format!("{name}, keys refused in between: {refused}");
        let (files, cache, open, key) = keyed_files();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        let keyed = lock(&files.files).clone();
        assert!(registry.load().resolve(&key).is_some(), "{name}: keyed");
        if refused {
            put(&files, "one/a.yaml", &format!("apiKeys: ['']\n{open}"));
            steps.pass().await;
        }
        put(&files, "one/a.yaml", &open);
        fail(&files);
        let told = logs.lines_with(TOLD);
        for pass in ["first", "second"] {
            steps.pass().await;
            leaks.extend(behind_the_keys(&registry, &key, &format!("{name}, {pass}")));
        }
        assert_eq!(logs.lines_with(TOLD), told.saturating_add(1), "{name}");

        // what is read under the public definition is served without a key
        lock(&files.down).clear();
        lock(&files.fails).clear();
        put(&files, "one/a.yaml", &open);
        for (file, text) in keyed.iter().filter(|(file, _)| *file != "one/a.yaml") {
            put(&files, file, text);
        }
        steps.pass().await;
        let snapshot = registry.load();
        let served = snapshot.public().map(|set| set.flags.len());
        assert_eq!(served, Some(2), "{name}: read again");
    }
    assert_eq!(leaks, Vec::<String>::new());
    assert!(!logs.text().contains(SET_KEY), "no key in the log");
    let key = set_key();
    assert!(!logs.text().contains(&key), "no key in the log");
}

#[tokio::test]
async fn a_saved_keyed_flag_set_is_not_served_without_a_key_after_a_restart() {
    let mut leaks = Vec::new();
    for (name, fail) in failures() {
        let (files, cache, open, key) = keyed_files();
        let saved = look(&files, &cache, "").await;
        assert!(
            saved.registry.load().resolve(&key).is_some(),
            "{name}: keyed"
        );
        put(&files, "one/a.yaml", &open);
        fail(&files);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let at = format!("{name}, {restart} restart");
            leaks.extend(behind_the_keys(&looked.registry, &key, &at));
        }
        // the copy that is left, with the flag set file out of reach too
        lock(&files.down).push("one/");
        let looked = look(&files, &cache, "").await;
        let at = format!("{name}, restart without the store");
        leaks.extend(behind_the_keys(&looked.registry, &key, &at));
    }
    assert_eq!(leaks, Vec::<String>::new());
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
        let looked = tokio::time::timeout(scaled(GUARD), seen.wait_for(|passes| *passes >= want))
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
        let joined = tokio::time::timeout(scaled(GUARD), self.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    }
}

/// What was taken over from the copy was read under keys, also when no pass with valid keys ever saw it: keys that are
/// refused, then settings that revoke the file, then `public: true`.
#[tokio::test]
async fn a_taken_over_flag_set_is_never_served_without_a_key() {
    let mut leaks = Vec::new();
    for (name, fail) in failures() {
        let (files, cache, open, key) = keyed_files();
        look(&files, &cache, "").await;
        let body = open.strip_prefix("public: true\n").unwrap_or_default();
        put(
            &files,
            "one/a.yaml",
            &format!("apiKeys: [{key}, {key}]\n{body}"),
        );
        let relay = Restarted::start(&files, &cache).await;
        relay.rounds().await;
        put(&files, "one/a.yaml", &format!("apiKeys: ['']\n{open}"));
        relay.rounds().await;
        put(&files, "one/a.yaml", &open);
        fail(&files);
        relay.rounds().await;
        leaks.extend(behind_the_keys(&relay.registry, &key, name));
        relay.stopped().await;
        let looked = look(&files, &cache, "").await;
        let at = format!("{name}, restart");
        leaks.extend(behind_the_keys(&looked.registry, &key, &at));
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// Files that a keyed build read and never served, or that were served under a name that the flag set file gives up,
/// are read again by the public definition: the same version in the listing is not enough.
#[tokio::test]
async fn a_public_definition_reads_again_what_a_keyed_build_parsed() {
    let mut leaks = Vec::new();
    for (name, served, rename) in [
        ("never served", false, ""),
        ("renamed and made public", true, "name: y\n"),
    ] {
        let (files, cache, open, key) = keyed_files();
        if !served {
            put(&files, "s.yaml", "segments: [");
        }
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        assert_eq!(registry.load().resolve(&key).is_some(), served, "{name}");
        if !served {
            // the segments file loads now; the flag files that were read with the keys are unchanged
            put(&files, "s.yaml", SECRET_SEGMENT);
        }
        put(&files, "one/a.yaml", &format!("{rename}{open}"));
        lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
        steps.pass().await;
        leaks.extend(behind_the_keys(&registry, &key, name));
        let flags = registry.load().public().map(|set| set.flags.len());
        assert_eq!(flags, Some(1), "{name}: what is read now is served");
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// A build that lost its claim and waits to be served was made under keys: a cut pass of the public definition does
/// not take it for the last read.
#[tokio::test]
async fn a_cut_public_pass_does_not_take_a_waiting_keyed_build() {
    let (files, cache, open, key) = keyed_files();
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    put(
        &files,
        "one/0.yaml",
        &format!("apiKeys: [{key}]\nflags:\n  - key: z.yaml\n"),
    );
    put(&files, "z.yaml", OTHER);
    put(&files, "one/a.yaml", &format!("apiKeys: [{key}]\n{body}"));
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &open);
    lock(&files.fails).insert("p/a.yaml", || SourceError::Throttled);
    for pass in ["first", "second"] {
        steps.pass().await;
        let snapshot = registry.load();
        let leaked = snapshot
            .public()
            .is_some_and(|set| set.flags.contains_key("secret-flag"));
        assert!(!leaked, "{pass}");
    }
}

/// Two files of one place name one flag set. The keyed one that does not parse for a while yields to the public one and
/// keeps its content for when it is back.
#[tokio::test]
async fn a_keyed_file_that_yields_to_a_public_one_keeps_its_content() {
    let (files, cache, open, key) = keyed_files();
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    let keyed = format!("name: x\napiKeys: [{key}]\n{body}");
    put(&files, "one/a.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(
        &files,
        "one/b.yaml",
        "name: x\npublic: true\nflags:\n  - key: z.yaml\n",
    );
    steps.pass().await;
    put(&files, "one/a.yaml", "name: [");
    steps.pass().await;
    assert!(
        behind_the_keys(&registry, &key, "yielded")
            .iter()
            .all(|leak| leak.ends_with("the old key")),
        "nothing keyed without a key"
    );
    put(&files, "one/a.yaml", &keyed);
    for name in ["p/a.yaml", "p/b.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    steps.pass().await;
    let flags = registry.load().resolve(&key).map(|set| set.flags.len());
    assert_eq!(flags, Some(2), "the held content is back behind the key");
}

/// A flag whose rule names the segment `s`, of which `u` is a member in the keyed segments file only.
const MEMBERSHIP: &str = "seg:\n  variations: {a: in, b: out}\n  targeting:\n    - {name: in, query: '{\"inSegment\":[{\"var\":\"userId\"},\"s\"]}', variation: a}\n  defaultRule: {name: d, variation: b}\n";

/// Where a request without a key or the copy to save gets the segments that were read under keys.
async fn keyed_members(registry: &Registry, at: &str) -> Vec<String> {
    let snapshot = registry.load();
    let mut leaks = Vec::new();
    if let Some(public) = snapshot.public() {
        let context = Context {
            key: "k".into(),
            attributes: serde_json::Map::from_iter([("userId".to_owned(), "u".into())]),
            ..Context::default()
        };
        let clock = FixedClock(jiff::Timestamp::UNIX_EPOCH);
        let mut span = Child::default();
        let outcome = evaluate_one_in(&public, "seg", &context, &clock, &mut span).await;
        if outcome.is_some_and(|o| o.value.as_deref() == Some(&"in".into())) {
            leaks.push(format!("{at}: a member of the keyed segment matched"));
        }
    }
    let saved = snapshot
        .sets()
        .filter_map(|set| set.record.as_ref())
        .filter(|record| record.api_keys.is_empty())
        .flat_map(|record| &record.objects)
        .any(|object| object.segments && *object.body == *SECRET_SEGMENT.as_bytes());
    if saved {
        leaks.push(format!(
            "{at}: the keyed segments file is to be saved as public"
        ));
    }
    leaks
}

/// The keyed flag set `n` of `one/a.yaml`, with segments, and the files that a public one of that name will use.
fn named_files() -> (Arc<Bucket>, String) {
    let (files, _, _, key) = keyed_files();
    put(
        &files,
        "one/a.yaml",
        &format!(
            "name: n\napiKeys: [{key}]\nflags:\n  - key: p/a.yaml\nsegments:\n  - key: s.yaml\n"
        ),
    );
    put(&files, "z.yaml", MEMBERSHIP);
    (files, key)
}

const PUBLIC_SEGMENTED: &str =
    "name: n\npublic: true\nflags:\n  - key: z.yaml\n  - prefix: q/\nsegments:\n  - key: t.yaml\n";

fn fail_segments(files: &Bucket) {
    lock(&files.down).push("t.yaml");
    lock(&files.fails).insert("t.yaml", || SourceError::failed("down"));
}

#[tokio::test]
async fn a_public_file_that_takes_a_name_after_a_restart_never_gets_the_keyed_segments() {
    let (files, _) = named_files();
    let cache = Cache::default();
    look(&files, &cache, "").await;
    put(&files, "one/a.yaml", "name: [");
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    let mut leaks = Vec::new();
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "").await;
        leaks.extend(keyed_members(&looked.registry, restart).await);
    }
    lock(&files.down).push("one/");
    let looked = look(&files, &cache, "").await;
    leaks.extend(keyed_members(&looked.registry, "without the store").await);
    assert_eq!(leaks, Vec::<String>::new());
}

#[tokio::test]
async fn a_public_file_that_took_a_name_never_gets_the_keyed_segments() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.down).push("q/");
    put(
        &files,
        "one/b.yaml",
        "name: n\npublic: true\nflags:\n  - key: z.yaml\n  - prefix: q/\n",
    );
    steps.pass().await;
    put(&files, "one/a.yaml", "name: [");
    steps.pass().await;
    let mut leaks = keyed_members(&registry, "taken").await;
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    for pass in ["first", "second"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// The segments of the keyed file that lost the name stay with no one: the public file keeps what it read itself
/// through a later failed read, and never gets those segments.
#[tokio::test]
async fn a_public_file_that_took_a_name_keeps_its_content_without_the_keyed_segments() {
    let (files, _) = named_files();
    put(&files, "o.yaml", OTHER);
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.down).push("q.yaml");
    put(&files, "one/a.yaml", "name: [");
    put(
        &files,
        "one/b.yaml",
        "name: n\npublic: true\nflags:\n  - key: o.yaml\n  - key: q.yaml\n",
    );
    steps.pass().await;
    let mut leaks = keyed_members(&registry, "taken").await;
    let other = || {
        let public = registry.load().public();
        public.is_some_and(|set| set.flags.contains_key("other"))
    };
    assert!(other(), "the public file takes the name");
    lock(&files.fails).insert("o.yaml", || SourceError::failed("down"));
    for pass in ["first", "second"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
        assert!(other(), "{pass}: the public content stays");
    }
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    for pass in ["segments unlisted", "segments still unlisted"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
    }
    assert_eq!(leaks, Vec::<String>::new());
}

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

const UNCHANGED: [(&str, Unchanged); 3] = [
    ("the read is refused", Unchanged::Refused),
    ("the content changed", Unchanged::Rewritten),
    ("the listing fails", Unchanged::Unlisted),
];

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

/// The bytes that the loader keeps between passes are those of the keys they were read under: a public definition reads
/// the file itself, whatever its marker says.
#[tokio::test]
async fn a_public_definition_never_takes_a_kept_flag_file_of_a_keyed_one() {
    for (name, what) in UNCHANGED {
        let (files, cache, open, _) = keyed_files();
        lock(&files.markers).insert("p/a.yaml", "same");
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        then(&files, ("p/", "p/a.yaml"), what, OTHER);
        put(&files, "one/a.yaml", &open);
        for pass in ["first", "second"] {
            steps.pass().await;
            let public = registry.load().public();
            let leaked = public.is_some_and(|set| set.flags.contains_key("secret-flag"));
            assert!(!leaked, "{name}, {pass}");
        }
    }
}

#[tokio::test]
async fn a_public_definition_never_takes_a_kept_segments_file_of_a_keyed_one() {
    for (name, what) in UNCHANGED {
        let (files, _) = named_files();
        lock(&files.markers).insert("s.yaml", "same");
        let cache = Cache::default();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        let nobody = SECRET_SEGMENT.replace("[u]", "[nobody]");
        then(&files, ("s.yaml", "s.yaml"), what, &nobody);
        put(
            &files,
            "one/a.yaml",
            "name: n\npublic: true\nflags:\n  - key: z.yaml\nsegments:\n  - key: s.yaml\n",
        );
        for pass in ["first", "second"] {
            steps.pass().await;
            let leaks = keyed_members(&registry, pass).await;
            assert_eq!(leaks, Vec::<String>::new(), "{name}");
        }
    }
}

/// A parse that outlives its abandoned pass is of the bytes that pass read: it answers only for those bytes, never for
/// a later read of a file whose marker is the same.
#[tokio::test]
async fn a_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, cache, open, _) = keyed_files();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.markers).insert("p/a.yaml", "same");
    // large, so that its parse still runs after the first poll of the pass
    let large: String = (0..20_000)
        .map(|i| SECRET.replace("secret-flag", &format!("secret-flag-{i}")))
        .collect();
    put(&files, "p/a.yaml", &format!("{SECRET}{large}"));
    // the keyed pass ends while the file is parsed
    assert!(steps.pass().now_or_never().is_none(), "the pass is cut");
    // bytes that no parse is held of
    put(&files, "p/a.yaml", &OTHER.replace("other", "fresh"));
    put(&files, "one/a.yaml", &open);
    steps.pass().await;
    let public = registry.load().public();
    let leaked = public.is_some_and(|set| set.flags.contains_key("secret-flag"));
    assert!(!leaked, "the keyed content is not served");
}

#[tokio::test]
async fn a_segments_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.markers).insert("s.yaml", "same");
    let many = "m, ".repeat(100_000 / 5);
    put(
        &files,
        "s.yaml",
        &SECRET_SEGMENT.replace("[u]", &format!("[{many}u]")),
    );
    assert!(steps.pass().now_or_never().is_none(), "the pass is cut");
    put(&files, "s.yaml", &SECRET_SEGMENT.replace("[u]", "[nobody]"));
    put(
        &files,
        "one/a.yaml",
        "name: n\npublic: true\nflags:\n  - key: z.yaml\nsegments:\n  - key: s.yaml\n",
    );
    steps.pass().await;
    let leaks = keyed_members(&registry, "after the cut").await;
    assert_eq!(leaks, Vec::<String>::new());
    assert!(
        registry.load().public().is_some(),
        "the public set is served"
    );
}

/// The other direction drops nothing: what was read without keys is served behind them.
#[tokio::test]
async fn a_public_flag_set_turned_keyed_keeps_serving_through_a_failed_flag_file_read() {
    let (files, cache, open, key) = keyed_files();
    let keyed = lock(&files.files)
        .get("one/a.yaml")
        .cloned()
        .unwrap_or_default();
    put(&files, "one/a.yaml", &open);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &keyed);
    put(&files, "p/a.yaml", OTHER);
    lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
    for pass in ["first", "second"] {
        steps.pass().await;
        let snapshot = registry.load();
        let flags = snapshot.resolve(&key).map(|set| set.flags.len());
        assert_eq!(flags, Some(2), "{pass}");
        assert!(snapshot.public().is_none(), "{pass}: behind the keys");
    }
}

/// A copy whose every save fails, over a limit or not; it counts the saves that were tried.
struct Failing {
    saves: Arc<AtomicUsize>,
    over_limit: bool,
}

impl SnapshotCache for Failing {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.saves.fetch_add(1, Ordering::SeqCst);
            false
        })
    }

    fn over_limit(&self) -> bool {
        self.over_limit
    }
}

#[tokio::test]
async fn a_save_that_keeps_failing_is_tried_less_often_than_the_passes() {
    const PASSES: u64 = 20;
    for (name, over_limit, most) in [("a failure", false, 8), ("over a limit", true, 1)] {
        let (files, cache) = source(false);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let saves = Arc::new(AtomicUsize::new(0));
        let (mut loader, _) = loader(&files, &cache, "default", &registry, &status);
        loader = loader.with_cache(Box::new(Failing {
            saves: Arc::clone(&saves),
            over_limit,
        }));
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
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
        let seen = status.subscribe();
        let passed = semaffore_testhelpers::wait_until(
            Duration::from_millis(1),
            scaled(GUARD),
            async || {
                waiter.tick();
                *seen.borrow() >= PASSES
            },
        )
        .await;
        assert!(passed, "{name}: {} passes", *seen.borrow());
        let tried = saves.load(Ordering::SeqCst);
        assert!((1..=most).contains(&tried), "{name}: {tried} saves");
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: joined");
        assert!(
            saves.load(Ordering::SeqCst) > tried,
            "{name}: the stop tries once more"
        );
    }
}

/// The lane of the `flags` block is given every saved flag set of the bootstrap file and of flag set files; only its own
/// copy can be said not to be restored.
#[tokio::test]
async fn a_restored_default_flag_set_is_not_told_as_refused_for_the_other_copies() {
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;
    let logs = capture_logs();
    run(&files, &cache, "d/g.yaml").await;
    let told = "was read under other sources or segments";
    assert_eq!(logs.lines_with(told), 0, "{}", logs.text());
}

/// A copy whose saves fail while `failing` is set; it counts the saves that were tried.
struct Switched {
    saves: Arc<AtomicUsize>,
    failing: Arc<AtomicBool>,
}

impl SnapshotCache for Switched {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.saves.fetch_add(1, Ordering::SeqCst);
            !self.failing.load(Ordering::SeqCst)
        })
    }
}

/// While the copy on disk accepts a key that the relay refuses, a failing save is tried at every pass; other content
/// that keeps failing is tried less often.
#[tokio::test]
async fn a_copy_that_holds_a_removed_key_is_saved_at_every_pass() {
    const PASSES: u64 = 20;
    let keyed = |key: &str| format!("apiKeys: [{key}]\nflags:\n  - key: f.yaml\n");
    for (name, first_file, key, least, most) in [
        ("a removed key", None, Some("set-b"), PASSES - 2, PASSES + 4),
        (
            "public turned keyed",
            Some("public: true\nflags:\n  - key: f.yaml\n"),
            Some("set-b"),
            PASSES - 2,
            PASSES + 4,
        ),
        (
            "a public flag set removed",
            Some("public: true\nflags:\n  - key: f.yaml\n"),
            None,
            PASSES - 2,
            PASSES + 4,
        ),
        ("the same keys", None, Some("set-a, set-b"), 1, 9),
    ] {
        let (files, cache) = source(false);
        if let Some(text) = first_file {
            put(&files, "one/a.yaml", text);
        }
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let saves = Arc::new(AtomicUsize::new(0));
        let failing = Arc::new(AtomicBool::new(false));
        let (mut loader, _) = loader(&files, &cache, "", &registry, &status);
        loader = loader.with_cache(Box::new(Switched {
            saves: Arc::clone(&saves),
            failing: Arc::clone(&failing),
        }));
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
        let schedule = Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        };
        let task = tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
        let seen = status.subscribe();
        let until = async |done: &dyn Fn() -> bool| {
            semaffore_testhelpers::wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                waiter.tick();
                done()
            })
            .await
        };
        assert!(
            until(&|| saves.load(Ordering::SeqCst) > 0).await,
            "{name}: saved"
        );
        failing.store(true, Ordering::SeqCst);
        match key {
            Some(key) => put(&files, "one/a.yaml", &keyed(key)),
            None => {
                lock(&files.files).remove("one/a.yaml");
            }
        }
        let before = saves.load(Ordering::SeqCst);
        assert!(
            until(&|| saves.load(Ordering::SeqCst) > before).await,
            "{name}: the change is saved"
        );
        let (first, tried) = (*seen.borrow(), saves.load(Ordering::SeqCst));
        assert!(until(&|| *seen.borrow() >= first + PASSES).await, "{name}");
        let more = u64::try_from(saves.load(Ordering::SeqCst) - tried).unwrap();
        assert!((least..=most).contains(&more), "{name}: {more} saves");
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: joined");
    }
}

/// No flag.
const NONE: [&str; 0] = [];

const LOSER_KEY: &str = "bG9zZXIta2V5";

fn loser_key() -> String {
    let key = String::from_utf8(BASE64.decode(LOSER_KEY).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// A flag set file that names `x` and one flag file, with an API key or public.
fn file_of_x(key: Option<&str>, flags: &str) -> String {
    let access = key.map_or_else(
        || "public: true".to_owned(),
        |key| format!("apiKeys: [{key}]"),
    );
    format!("name: x\n{access}\nflags:\n  - key: {flags}\n")
}

fn flag_named(flag: &str) -> String {
    format!("{flag}:\n  variations: {{a: true}}\n  defaultRule: {{variation: a}}\n")
}

/// The flags that a request with the key, or without one, gets.
fn flags_behind(registry: &Registry, key: Option<&str>) -> Vec<String> {
    let snapshot = registry.load();
    let set = key.map_or_else(|| snapshot.public(), |key| snapshot.resolve(key));
    set.map_or_default(|set| set.flags.keys().cloned().collect())
}

/// The files that `/info` lists.
fn listed(status: &Status) -> Vec<String> {
    let objects = status.report().place.objects.clone();
    let mut keys: Vec<String> = objects.iter().map(|object| object.key.clone()).collect();
    keys.sort();
    keys
}

/// One way for two files of one name to lose their winner.
struct LostName {
    name: &'static str,
    /// Whether the file that loses has its API key at first, and whether it has one when the winner goes.
    keyed: (bool, bool),
    /// The winner has no API key.
    public_winner: bool,
    /// The loser is given its key again before the winner goes.
    again: bool,
    /// The flags behind the key of the loser and without a key, once the winner is gone.
    want: (&'static [&'static str], &'static [&'static str]),
}

const fn lost_name_cases() -> [LostName; 5] {
    [
        LostName {
            name: "keyed, as it was",
            public_winner: false,
            again: false,
            keyed: (true, true),
            want: (&["lo-flag"], &[]),
        },
        LostName {
            name: "public, as it was",
            public_winner: false,
            again: false,
            keyed: (false, false),
            want: (&[], &["lo-flag"]),
        },
        LostName {
            name: "read under its key, public now",
            public_winner: false,
            again: false,
            keyed: (true, false),
            want: (&[], &[]),
        },
        LostName {
            name: "read under its key, public for a while",
            keyed: (true, false),
            public_winner: false,
            again: true,
            want: (&[], &[]),
        },
        LostName {
            name: "keyed, the winner public",
            keyed: (true, true),
            public_winner: true,
            again: false,
            want: (&["lo-flag"], &[]),
        },
    ]
}

/// Two files of one place name one flag set (semaphore keeps the last good content of each file, `unit.good` and
/// `lastGood`): when the winner goes while the flag file of the other does not parse, what the other served before is
/// served again. Content read under API keys is never served without one.
#[tokio::test]
async fn a_file_that_lost_its_name_keeps_its_own_last_good_content() {
    let (winner_key, key) = (set_key(), loser_key());
    for case in lost_name_cases() {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        put(&files, "lo.yaml", &flag_named("lo-flag"));
        put(&files, "hi.yaml", &flag_named("hi-flag"));
        let access = |keyed: bool| keyed.then_some(key.as_str());
        put(
            &files,
            "one/b.yaml",
            &file_of_x(access(case.keyed.0), "lo.yaml"),
        );
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        assert_eq!(
            flags_behind(&registry, access(case.keyed.0)),
            ["lo-flag"],
            "{}: served first",
            case.name
        );

        let own_files = listed(&status);

        let by_winner = (!case.public_winner).then_some(winner_key.as_str());
        let winner = file_of_x(by_winner, "hi.yaml");
        put(&files, "one/a.yaml", &winner);
        steps.pass().await;
        let served = flags_behind(&registry, by_winner);
        assert_eq!(served, ["hi-flag"], "{}: the winner", case.name);

        if case.keyed.0 != case.keyed.1 {
            put(
                &files,
                "one/b.yaml",
                &file_of_x(access(case.keyed.1), "lo.yaml"),
            );
            steps.pass().await;
        }
        put(&files, "lo.yaml", "lo-flag: [");
        steps.pass().await;
        if case.again {
            let text = file_of_x(access(true), "lo.yaml");
            put(&files, "one/b.yaml", &text);
            steps.pass().await;
        }
        lock(&files.files).remove("one/a.yaml");
        for pass in ["first", "second"] {
            steps.pass().await;
            let got = (
                flags_behind(&registry, Some(&key)),
                flags_behind(&registry, None),
            );
            assert_eq!(got.0, case.want.0, "{}, {pass}: by key", case.name);
            assert_eq!(got.1, case.want.1, "{}, {pass}: no key", case.name);
            let gone = flags_behind(&registry, Some(&winner_key));
            assert_eq!(gone, NONE, "{}, {pass}: the winner's key", case.name);
            // `/info` lists the files of what is served, not those of the winner that went
            if case.want != (&[], &[]) {
                assert_eq!(listed(&status), own_files, "{}, {pass}: /info", case.name);
            }
        }

        put(&files, "one/a.yaml", &winner);
        steps.pass().await;
        let served = flags_behind(&registry, by_winner);
        assert_eq!(served, ["hi-flag"], "{}: the winner is back", case.name);
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{}", case.name);

        lock(&files.files).remove("one/a.yaml");
        lock(&files.files).remove("one/b.yaml");
        steps.pass().await;
        assert_eq!(
            registry.load().sets().count(),
            0,
            "{}: both gone",
            case.name
        );
    }
}

/// The cache directory saves what is served: after a restart two files of one name give the winner of a cold start,
/// also while the flag files cannot be read.
#[tokio::test]
async fn a_restart_with_two_files_of_one_name_keeps_the_winner() {
    let (winner_key, key) = (set_key(), loser_key());
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(&files, "one/b.yaml", &file_of_x(Some(&key), "lo.yaml"));
    look(&files, &cache, "").await;
    put(
        &files,
        "one/a.yaml",
        &file_of_x(Some(&winner_key), "hi.yaml"),
    );
    let cold = look(&files, &cache, "").await;
    assert_eq!(flags_behind(&cold.registry, Some(&winner_key)), ["hi-flag"]);
    lock(&files.down).push("hi.yaml");
    lock(&files.fails).insert("hi.yaml", || SourceError::failed("down"));
    let restored = look(&files, &cache, "").await;
    assert_eq!(
        flags_behind(&restored.registry, Some(&winner_key)),
        ["hi-flag"]
    );
    assert_eq!(flags_behind(&restored.registry, Some(&key)), NONE);
}

/// A restored flag set is of the file that it was saved from: a public file of the same name neither reads it, nor
/// drops it, nor empties its saved copy, and a keyed one does not take what was public.
#[tokio::test]
async fn a_restored_flag_set_stays_with_its_own_file_beside_another_of_its_name() {
    struct Case {
        name: &'static str,
        /// The file that was saved and the newcomer, and whether the saved one has the key.
        files: (&'static str, &'static str),
        keyed_saved: bool,
        /// Both files are there at the first run, not only the saved one.
        together: bool,
    }
    let case = |name, files, keyed_saved, together| Case {
        name,
        files,
        keyed_saved,
        together,
    };
    let cases = [
        case(
            "keyed saved, public beside it",
            ("one/a.yaml", "one/b.yaml"),
            true,
            true,
        ),
        case(
            "keyed saved, public added while down",
            ("one/a.yaml", "one/b.yaml"),
            true,
            false,
        ),
        case(
            "public saved, keyed added while down",
            ("one/a.yaml", "one/b.yaml"),
            false,
            false,
        ),
    ];
    let key = loser_key();
    for case in cases {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        put(&files, "lo.yaml", &flag_named("lo-flag"));
        put(&files, "hi.yaml", &flag_named("hi-flag"));
        let (saved, other) = case.files;
        let access = |keyed: bool| keyed.then_some(key.as_str());
        put(
            &files,
            saved,
            &file_of_x(access(case.keyed_saved), "hi.yaml"),
        );
        let newcomer = file_of_x(access(!case.keyed_saved), "lo.yaml");
        if case.together {
            put(&files, other, &newcomer);
        }
        look(&files, &cache, "").await;
        put(&files, other, &newcomer);
        lock(&files.fails).insert("hi.yaml", || SourceError::failed("down"));
        for restart in ["first", "second"] {
            let seen = look(&files, &cache, "").await;
            let got = (
                flags_behind(&seen.registry, Some(&key)),
                flags_behind(&seen.registry, None),
            );
            let want: (&[&str], &[&str]) = if case.keyed_saved {
                (&["hi-flag"], &[])
            } else {
                (&[], &["hi-flag"])
            };
            assert_eq!(got.0, want.0, "{}, {restart}: by key", case.name);
            assert_eq!(got.1, want.1, "{}, {restart}: no key", case.name);
            assert_eq!(seen.saved, ["x"], "{}, {restart}: the copy", case.name);
        }
    }
}

/// Invalid key settings of a file that lost its name revoke only what is its own: the public file that has the name
/// keeps serving while its flag file cannot be read.
#[tokio::test]
async fn revoking_a_file_that_lost_its_name_leaves_the_winner() {
    let key = loser_key();
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(
        &files,
        "seg/s.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n",
    );
    let keyed = file_of_x(Some(&key), "lo.yaml") + "segments:\n  - key: seg/s.yaml\n";
    put(&files, "one/b.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &file_of_x(None, "hi.yaml"));
    steps.pass().await;
    assert_eq!(flags_behind(&registry, None), ["hi-flag"]);
    let invalid = "name: x\napiKeys: []\nflags:\n  - key: lo.yaml\n";
    put(&files, "one/b.yaml", invalid);
    put(&files, "hi.yaml", "hi-flag: [");
    for pass in ["first", "second"] {
        steps.pass().await;
        assert_eq!(flags_behind(&registry, None), ["hi-flag"], "{pass}");
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{pass}");
    }
}

/// A file that has lost its name, has its key settings revoked and is made public forgets the segments that were kept
/// of it: with its key back and its segments not listed, they do not serve.
#[tokio::test]
async fn a_losing_file_made_public_forgets_the_segments_kept_at_its_revocation() {
    let (winner_key, key) = (set_key(), loser_key());
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    put(&files, "lo.yaml", &flag_named("lo-flag"));
    put(&files, "hi.yaml", &flag_named("hi-flag"));
    put(
        &files,
        "seg/s.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n",
    );
    let segments = "segments:\n  - key: seg/s.yaml\n";
    let keyed = file_of_x(Some(&key), "lo.yaml") + segments;
    put(&files, "one/b.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    assert_eq!(flags_behind(&registry, Some(&key)), ["lo-flag"]);
    put(
        &files,
        "one/a.yaml",
        &file_of_x(Some(&winner_key), "hi.yaml"),
    );
    steps.pass().await;
    let invalid = "name: x\napiKeys: []\nflags:\n  - key: lo.yaml\n";
    put(&files, "one/b.yaml", invalid);
    steps.pass().await;
    put(
        &files,
        "one/b.yaml",
        &(file_of_x(None, "lo.yaml") + segments),
    );
    steps.pass().await;
    lock(&files.down).push("seg/");
    put(&files, "one/b.yaml", &keyed);
    steps.pass().await;
    lock(&files.files).remove("one/a.yaml");
    for pass in ["first", "second"] {
        steps.pass().await;
        assert_eq!(flags_behind(&registry, Some(&key)), NONE, "{pass}");
    }
}

const SECOND_KEY: &str = "c2Vjb25kLWtleQ==";
const THIRD_KEY: &str = "dGhpcmQta2V5";

fn key_of(encoded: &str) -> String {
    let key = String::from_utf8(BASE64.decode(encoded).unwrap_or_default()).unwrap_or_default();
    assert!(!key.is_empty(), "the key decodes");
    key
}

/// Three files of one name, in the order of their claims: the flag file and the flag of each, and its key.
const OF_X: [(&str, &str, &str, &str); 3] = [
    ("one/a.yaml", "hi.yaml", "hi-flag", LOSER_KEY),
    ("one/b.yaml", "lo.yaml", "lo-flag", SECOND_KEY),
    ("one/c.yaml", "mid.yaml", "mid-flag", THIRD_KEY),
];

/// A restart where the saved file cannot be read, beside other files of its name.
struct Unread {
    name: &'static str,
    /// The files at the first run: whether each is public. None: not there yet.
    first: [Option<bool>; 3],
    /// The same at the restart, for the files after the first.
    then: [Option<bool>; 2],
    /// How the first file stops to read.
    broken: fn(&Bucket),
    /// What cannot be read at the restart besides it.
    fails: &'static [&'static str],
    /// The flags behind the three keys and without a key after the restart.
    want: [&'static [&'static str]; 4],
}

fn not_read(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::failed("down"));
}

fn not_parsed(files: &Bucket) {
    put(files, "one/a.yaml", "name: x\napiKeys: [");
}

fn seen_behind(registry: &Registry) -> [Vec<String>; 4] {
    let keys = OF_X.map(|(.., key)| key_of(key));
    let [a, b, c] = keys.each_ref().map(|key| flags_behind(registry, Some(key)));
    [a, b, c, flags_behind(registry, None)]
}

fn put_of_x(files: &Bucket, access: [Option<bool>; 3]) {
    for ((set_file, flags, _, key), public) in OF_X.into_iter().zip(access) {
        if let Some(public) = public {
            let key = key_of(key);
            put(
                files,
                set_file,
                &file_of_x((!public).then_some(key.as_str()), flags),
            );
        }
    }
}

/// What is restored of a file is its own: a file of the same name that cannot serve takes nothing of it, and the file
/// serves it again, under its key, once it is the only one left (semaphore `restoredVariants` and `touch`: last good
/// content is kept by flag set file).
#[tokio::test]
async fn a_restored_flag_set_that_cannot_be_read_is_never_claimed_by_another_file_of_its_name() {
    const NOTHING: [&[&str]; 4] = [&[], &[], &[], &[]];
    const KEYED: Option<bool> = Some(false);
    const PUBLIC: Option<bool> = Some(true);
    let both = |name, b, broken: fn(&Bucket)| Unread {
        name,
        first: [KEYED, b, None],
        then: [b, None],
        broken,
        fails: &["lo.yaml"],
        want: NOTHING,
    };
    let added = |name, b| Unread {
        first: [KEYED, None, None],
        ..both(name, b, not_read)
    };
    let three = |name, b, c| Unread {
        name,
        first: [KEYED, b, c],
        then: [b, c],
        broken: not_read,
        fails: &["lo.yaml", "mid.yaml"],
        want: NOTHING,
    };
    let cases = [
        both("keyed beside it", KEYED, not_read),
        both("keyed beside an unparsable one", KEYED, not_parsed),
        added("keyed added while down", KEYED),
        both("public beside it", PUBLIC, not_read),
        both("public beside an unparsable one", PUBLIC, not_parsed),
        added("public added while down", PUBLIC),
        three("three keyed", KEYED, KEYED),
        three("a public one of three", KEYED, PUBLIC),
        Unread {
            fails: &["absent.yaml"],
            want: [&[], &["lo-flag"], &[], &[]],
            ..both("a keyed one that reads", KEYED, not_read)
        },
        Unread {
            fails: &["absent.yaml"],
            want: [&[], &[], &[], &["lo-flag"]],
            ..both("a public one that reads", PUBLIC, not_read)
        },
    ];
    let mut wrong = Vec::new();
    for case in cases {
        let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
        for (_, flags, flag, _) in OF_X {
            put(&files, flags, &flag_named(flag));
        }
        put_of_x(&files, case.first);
        look(&files, &cache, "").await;
        let [b, c] = case.then;
        put_of_x(&files, [None, b, c]);
        (case.broken)(&files);
        for name in case.fails {
            lock(&files.fails).insert(name, || SourceError::failed("down"));
        }
        let relay = Restarted::start(&files, &cache).await;
        for round in ["first", "second"] {
            relay.rounds().await;
            let got = seen_behind(&relay.registry);
            if got != case.want {
                wrong.push(format!("{}, {round}: {got:?}", case.name));
            }
        }
        for (set_file, ..) in OF_X.into_iter().skip(1) {
            lock(&files.files).remove(set_file);
        }
        relay.rounds().await;
        relay.rounds().await;
        let got = seen_behind(&relay.registry);
        let alone: [&[&str]; 4] = [&["hi-flag"], &[], &[], &[]];
        if got != alone {
            wrong.push(format!("{}, alone: {got:?}", case.name));
        }
        relay.stopped().await;
        let saved = saved_of(&cache);
        if saved != [("one/a.yaml".to_owned(), vec!["hi.yaml".to_owned()])] {
            wrong.push(format!("{}, the copy: {saved:?}", case.name));
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

/// The saved flag sets: the flag set file of each, with the flag files saved for it.
fn saved_of(cache: &Cache) -> Vec<(String, Vec<String>)> {
    lock(&cache.0)
        .iter()
        .map(|record| {
            let file = OF_X
                .iter()
                .find(|(file, ..)| record.id == set_id(Some(("c", file))))
                .map_or_else(|| record.id.clone(), |(file, ..)| (*file).to_owned());
            let objects = record.objects.iter().map(|o| o.key.clone()).collect();
            (file, objects)
        })
        .collect()
}

/// One of two files of a name at a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtRestart {
    KeyedRead,
    KeyedUnread,
    KeyedGone,
    PublicRead,
    PublicUnread,
}

/// Every state of two files of one name, and of their flag files, across a restart: what a key, or no key, gets is only
/// of a file that has that key, or of a file that is public and was read as public.
#[tokio::test]
async fn no_state_of_two_files_of_one_name_gives_restored_content_to_another_key() {
    use AtRestart::{KeyedGone, KeyedRead, KeyedUnread, PublicRead, PublicUnread};
    let states = [KeyedRead, KeyedUnread, KeyedGone, PublicRead, PublicUnread]
        .into_iter()
        .flat_map(|state| [(state, true), (state, false)])
        .collect::<Vec<_>>();
    // which of the two files were there at the first run, so which one was saved
    let firsts = [[true, true], [true, false], [false, true]];
    let mut leaks = Vec::new();
    let mut rows = 0_usize;
    for first in firsts {
        for a in &states {
            for b in &states {
                rows = rows.saturating_add(1);
                leaks.extend(leaks_of(first, [*a, *b]).await);
            }
        }
    }
    assert_eq!((rows, leaks), (300, Vec::<String>::new()));
}

async fn leaks_of(first: [bool; 2], then: [(AtRestart, bool); 2]) -> Vec<String> {
    use AtRestart::{KeyedGone, KeyedUnread, PublicRead, PublicUnread};
    let (files, cache) = (Arc::new(Bucket::default()), Cache::default());
    let public = then.map(|(state, _)| matches!(state, PublicRead | PublicUnread));
    let access = |there: [bool; 2]| {
        let [a, b] = [0, 1]
            .map(|at: usize| (there.get(at) == Some(&true)).then(|| public.get(at) == Some(&true)));
        [a, b, None]
    };
    for (_, flags, flag, _) in OF_X {
        put(&files, flags, &flag_named(flag));
    }
    put_of_x(&files, access(first));
    look(&files, &cache, "").await;
    put_of_x(&files, access([true, true]));
    for ((set_file, flags, ..), (state, readable)) in OF_X.into_iter().zip(then) {
        if state == KeyedGone {
            lock(&files.files).remove(set_file);
        }
        if matches!(state, KeyedUnread | PublicUnread) {
            lock(&files.fails).insert(set_file, || SourceError::failed("down"));
        }
        if !readable {
            lock(&files.fails).insert(flags, || SourceError::failed("down"));
        }
    }
    let mut leaks = Vec::new();
    for restart in ["first", "second"] {
        // a file that nothing was saved for and that cannot be read leaves its place unread: passes are waited for
        let relay = Restarted::start(&files, &cache).await;
        let [a, b, _, none] = seen_behind(&relay.registry);
        relay.stopped().await;
        for (who, got) in [(Some(0), a), (Some(1), b), (None, none)] {
            let may: Vec<&str> = OF_X
                .iter()
                .zip(public)
                .enumerate()
                .filter(|(at, (_, public))| who.map_or(*public, |who| who == *at && !public))
                .map(|(_, ((_, _, flag, _), _))| *flag)
                .collect();
            if got.iter().any(|flag| !may.contains(&flag.as_str())) {
                leaks.push(format!(
                    "{first:?} {then:?} {restart}: {who:?} gets {got:?}"
                ));
            }
        }
        // a saved copy is of one file, with that file's keys and content
        for record in lock(&cache.0).iter() {
            let owned = OF_X
                .iter()
                .zip(public)
                .any(|((file, flags, _, key), public)| {
                    let keys = (!public).then(|| key_of(key));
                    record.id == set_id(Some(("c", file)))
                        && record.objects.iter().all(|o| o.key == *flags)
                        && record
                            .api_keys
                            .iter()
                            .map(ApiKey::expose)
                            .eq(keys.as_deref())
                });
            if !owned {
                leaks.push(format!("{first:?} {then:?} {restart}: a copy of another"));
            }
        }
    }
    leaks
}
