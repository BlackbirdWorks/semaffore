//! What a restart does with the flag sets of the cache directory (semaphore `Consumer.Seed` and `Consumer.ghosts`),
//! over a source double and a cache double. A run is one poll loop: it looks at every place once and stops.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_config::{ApiKey, Entry};
use semaffore_core::cache::{SetRecord, SnapshotCache};
use semaffore_core::loader::{DefaultSet, Loader, LoaderConfig, SetSource};
use semaffore_core::poll::{PollSettings, Spread, Waiter, run_lanes};
use semaffore_core::ratelimit::REFUSED;
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::watch;

/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);
const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// In `down`: the root itself is gone.
const ROOT: &str = "/";

/// Makes the error of a read that fails.
type Failure = fn() -> SourceError;

/// Files by key; a prefix in `down` cannot be listed, a key in `fails` cannot be read.
#[derive(Default)]
struct Bucket {
    files: Mutex<BTreeMap<String, String>>,
    down: Mutex<Vec<&'static str>>,
    fails: Mutex<BTreeMap<&'static str, Failure>>,
}

impl Source for Bucket {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if lock(&self.down).contains(&ROOT) {
                return Err(SourceError::RootUnavailable);
            }
            if lock(&self.down).iter().any(|down| prefix.starts_with(down)) {
                return Err(SourceError::Failed("down".to_owned()));
            }
            Ok(lock(&self.files)
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(text.clone()),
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
                version: Version::new(text.clone()),
                body: text.into_bytes(),
            })
        })
    }
}

#[derive(Clone, Default)]
struct Cache(Arc<Mutex<Vec<Arc<SetRecord>>>>);

impl SnapshotCache for Cache {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move { lock(&self.0).clone() })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            *lock(&self.0) = sets.to_vec();
            true
        })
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
    registry: Arc<Registry>,
}

/// As [`run`], with the generation the loader reports and what it serves.
async fn look(files: &Arc<Bucket>, cache: &Cache, default_key: &str) -> Looked {
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let source: Arc<dyn Source> = Arc::<Bucket>::clone(files);
    let default_set = (!default_key.is_empty()).then(|| {
        let (key, prefix) = if default_key.ends_with('/') {
            (None, Some(default_key.to_owned()))
        } else {
            (Some(default_key.to_owned()), None)
        };
        DefaultSet {
            connection: "c".to_owned(),
            api_keys: Vec::<ApiKey>::new(),
            segments: Vec::new(),
            sources: vec![Entry {
                connection: None,
                key,
                prefix,
            }],
        }
    });
    let places = 2_usize.saturating_add(usize::from(default_set.is_some()));
    let cfg = LoaderConfig {
        unusable: std::collections::BTreeMap::new(),
        set_sources: ["one/", "two/"]
            .into_iter()
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: Some(prefix.to_owned()),
                key: None,
            })
            .collect(),
        default_set,
    };
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_cache(Box::new(cache.clone()));
    let (stop, stopped) = watch::channel(false);
    let waiter = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (Arc::<ManualWaiter>::clone(&waiter), waiter);
    let task = tokio::spawn(run_lanes(
        loader,
        PollSettings::default(),
        waits,
        Spread::new(7),
        stopped,
        None,
        None,
    ));
    let mut seen = status.subscribe();
    let want = u64::try_from(places).unwrap_or_default();
    let looked = tokio::time::timeout(GUARD, seen.wait_for(|passes| *passes >= want))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    let mut served: Vec<String> = registry
        .load()
        .sets()
        .map(|set| format!("{}:{}", set.name, set.flags.len()))
        .collect();
    served.sort();
    stop.send_replace(true);
    let joined = tokio::time::timeout(GUARD, task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    let mut saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
    saved.sort();
    Looked {
        served,
        saved,
        generation: status.report().tally.generation,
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
        unusable: std::collections::BTreeMap::new(),
        set_sources: ["one/", "two/"]
            .into_iter()
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: Some(prefix.to_owned()),
                key: None,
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
        PollSettings::default(),
        waits,
        Spread::new(7),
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
        let looked = tokio::time::timeout(GUARD, seen.wait_for(|n| *n >= passes))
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
    let joined = tokio::time::timeout(GUARD, task).await;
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
    lock(&files.fails).insert("one/a.yaml", || SourceError::Failed(REFUSED.to_owned()));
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
            Claim::PublicFlagKey => "",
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
