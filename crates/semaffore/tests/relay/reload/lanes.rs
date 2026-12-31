//! Reloads against requests, lanes, shared files and the places a loader forgets.

use super::{
    BOTH, KEY, Mem, REFUSED_WITH_OTHER_SEGMENTS, Rig, SEGMENTS_SET, SET, STATIC_SEGMENTS,
    defines_beta, flag_file, named, rig_over, segments_bucket, segments_rig, two_files, value,
};
use crate::common_serve::serve;
use crate::decode;
use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{
    LaneKey, Loader, LoaderConfig, LoaderStats, PassReport, Readiness, Registry, SegmentSetup,
    SetSource, Source, Status, Store,
};
use semaffore_eval::Clock;
use semaffore_http::{AppState, Settings, router};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const FLAGS_PER_FILE: i64 = 5;

const GENERATIONS: i64 = 300;

const READERS: usize = 4;

fn generation_files(generation: i64) -> Vec<(String, String)> {
    ["a", "b"]
        .iter()
        .map(|file| {
            let mut body = String::new();
            for i in 0..FLAGS_PER_FILE {
                let _ = writeln!(
                    body,
                    "{file}{i}:\n  variations: {{v: {generation}}}\n  defaultRule: {{name: d, variation: v}}"
                );
            }
            (format!("{file}.yaml"), body)
        })
        .collect()
}

/// Reloads in a loop against the real HTTP routes (single and bulk) of a bound listener: every flag carries the
/// generation, a bulk answer holds one generation (the handler resolves one snapshot per request), and no reader sees
/// a generation older than one it already saw (newest wins).
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reloads_against_http_requests_never_mix_or_go_back() {
    let mem = Arc::new(Mem::default());
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [reload-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n",
    );
    mem.put_all(&generation_files(1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let state = AppState {
        registry: Arc::clone(&rig.registry),
        status: Arc::clone(&rig.status),
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(Settings::default()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, router(state), async move {
        let _ = stopped.await;
    }));
    let done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..READERS {
        let (base, done) = (base.clone(), Arc::clone(&done));
        readers.push(tokio::spawn(async move {
            let client = reqwest::Client::new();
            let body = r#"{"context":{"targetingKey":"user"}}"#;
            let (mut last, mut answers) = (0_i64, 0_u64);
            loop {
                let single: serde_json::Value = client
                    .post(format!("{base}/ofrep/v1/evaluate/flags/a0"))
                    .header("X-Api-Key", KEY)
                    .header("Content-Type", "application/json")
                    .body(body)
                    .send()
                    .await
                    .map_err(|e| e.to_string())?
                    .bytes()
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))?;
                let seen = single["value"].as_i64().ok_or("no single answer")?;
                if seen < last {
                    return Err(format!("single went back from {last} to {seen}"));
                }
                last = seen;
                let bulk: serde_json::Value = client
                    .post(format!("{base}/ofrep/v1/evaluate/flags"))
                    .header("X-Api-Key", KEY)
                    .header("Content-Type", "application/json")
                    .body(body)
                    .send()
                    .await
                    .map_err(|e| e.to_string())?
                    .bytes()
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))?;
                let flags = bulk["flags"].as_array().ok_or("no bulk answer")?;
                let generations: BTreeSet<i64> =
                    flags.iter().filter_map(|f| f["value"].as_i64()).collect();
                if flags.len() != 10 || generations.len() != 1 {
                    return Err(format!("a bulk answer mixes generations: {generations:?}"));
                }
                let all = generations.iter().copied().next().unwrap_or_default();
                if all < last {
                    return Err(format!("bulk went back from {last} to {all}"));
                }
                last = all;
                answers = answers.saturating_add(1);
                // checked after a full round: a reader that starts after the last reload still answers once
                if done.load(Ordering::Acquire) {
                    break;
                }
            }
            Ok((last, answers))
        }));
    }
    for generation in 2..=GENERATIONS {
        mem.put_all(&generation_files(generation));
        rig.loader.pass().await;
        tokio::task::yield_now().await;
    }
    done.store(true, Ordering::Release);
    for reader in readers {
        let (last, answers) = reader.await.unwrap().unwrap();
        assert!(answers > 0, "a reader answered");
        assert!(last <= GENERATIONS);
    }
    assert_eq!(value(&rig, "b4").await, Some(GENERATIONS));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    let _ = stop.send(());
    let _ = server.await;
}

/// The version of a flag set follows the content it serves (`Consumer.add`: the object name of a served file carries
/// the checksum of its served content): while a changed file is unreadable and its last good content stands in, the
/// set is not versioned by the new object, so the pass that reads it gives another version.
#[rstest]
#[tokio::test]
async fn the_version_follows_the_served_content_of_a_file() {
    let mem = Arc::new(Mem::default());
    for (key, body) in two_files() {
        mem.put(key, &body);
    }
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let version = |rig: &Rig| rig.registry.load().resolve(KEY).map(|s| s.version.clone());
    mem.put("a.yaml", &named("fa", 2));
    mem.put("b.yaml", &named("fb", 5));
    mem.down.lock().unwrap().insert("a.yaml".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fa").await, Some(1), "old a stands in");
    assert_eq!(value(&rig, "fb").await, Some(5));
    let held = version(&rig);
    mem.down.lock().unwrap().clear();
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fa").await, Some(2), "a recovers");
    assert_ne!(version(&rig), held, "the version changes with the content");
}

/// A scheduled step of a file that two flag sets hold is advanced once: they go on sharing its flags.
#[rstest]
#[tokio::test]
async fn a_due_step_of_a_shared_flag_file_is_advanced_once() {
    // more dates than are made ready when the file is loaded
    let mut stepped = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n  scheduledRollout:\n".to_owned();
    for month in 1..=8 {
        writeln!(
            stepped,
            "    - date: 2024-0{month}-01T00:00:00Z\n      defaultRule: {{name: d, variation: b}}"
        )
        .unwrap();
    }
    let other_key = format!("other-{KEY}");
    let mem = Arc::new(Mem::default());
    // a second file that stays readable: a set with no readable file keeps its state as a whole
    mem.put("sets/s.yaml", BOTH);
    mem.put(
        "sets/t.yaml",
        &format!("name: t\napiKeys: [{other_key}]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n"),
    );
    mem.put("g.yaml", &named("g", 1));
    mem.put("f.yaml", &stepped);
    let clock = Arc::new(Movable(AtomicI64::new(0)));
    let mut rig = rig_over(&mem);
    rig.loader = rig
        .loader
        .with(|loader| loader.with_clock(Arc::<Movable>::clone(&clock)));
    rig.loader.pass().await;
    let after: Timestamp = "2025-01-01T00:00:00Z".parse().unwrap();
    clock.0.store(after.as_second(), Ordering::SeqCst);
    // both sets then stand in with their own copy of what they served
    mem.put("f.yaml", &stepped);
    mem.down.lock().unwrap().insert("f.yaml".to_owned());
    rig.loader.pass().await;
    let registry = rig.registry.load();
    let one = registry.resolve(KEY).unwrap();
    let two = registry.resolve(&other_key).unwrap();
    assert!(
        Arc::ptr_eq(&one.flags["f"].prepared, &two.flags["f"].prepared),
        "advanced once"
    );
}

/// A clock that the test sets, in seconds.
struct Movable(AtomicI64);

impl Clock for Movable {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap()
    }
}

/// The stores are told the commands of what is served: a refused build does not replace them.
#[rstest]
#[tokio::test]
async fn a_refused_build_does_not_replace_the_commands_a_store_was_told() {
    let lookup = |key: &str| {
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: beta, connection: mem, mode: lookup, key: {key}}}\n"
        )
    };
    let mem = segments_bucket();
    mem.put("segs.yaml", &lookup("served"));
    mem.put("other.yaml", &lookup("refused"));
    let store = Arc::new(MemoryStore::new());
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
    let mut rig = rig_over(&mem);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    let told = || {
        let plans = store.declared_plans();
        let sets = plans.iter().flat_map(|plan| &plan.sets);
        sets.map(|(key, _)| key.clone()).collect::<Vec<_>>()
    };
    rig.loader.pass().await;
    let served = told();
    assert_eq!(served.len(), 1, "first load: {served:?}");
    mem.put("sets/s.yaml", REFUSED_WITH_OTHER_SEGMENTS);
    rig.loader.pass().await;
    assert_eq!(told(), served, "refused");
    mem.put("sets/s.yaml", SEGMENTS_SET);
    rig.loader.pass().await;
    assert_eq!(told(), served, "reverted");
}

/// Two segments files of two connections with one key and one version are two files: the set follows the one it names.
#[rstest]
#[tokio::test]
async fn the_segments_of_another_connection_are_not_taken_for_the_served_ones() {
    let set = |connection: &str| {
        format!("{SET}segments:\n  - {{connection: {connection}, key: segs.yaml}}\n")
    };
    let (mem, other) = (segments_bucket(), Arc::new(Mem::default()));
    // the same version as `segs.yaml` of the first bucket
    other.put("x", "");
    other.put("y", "");
    other.put("segs.yaml", &STATIC_SEGMENTS.replace("beta", "gamma"));
    mem.put("sets/s.yaml", &set("mem"));
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
    sources.insert("mem".to_owned(), Arc::<Mem>::clone(&mem));
    sources.insert("other".to_owned(), Arc::<Mem>::clone(&other));
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    let loader = Loader::new(cfg, sources, Arc::clone(&registry), Arc::clone(&status));
    let mut rig = segments_rig(&mem);
    rig.loader = semaffore_testhelpers::Steps::new(loader.with_segments(SegmentSetup {
        call: semaffore_core::CallBound::default(),
        states: semaffore_core::ConnStates::default(),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    }));
    (rig.registry, rig.status) = (registry, status);
    rig.loader.pass().await;
    assert!(defines_beta(&rig), "first load");
    mem.put("sets/s.yaml", &set("other"));
    rig.loader.pass().await;
    assert!(!defines_beta(&rig), "the file of the other connection");
}

/// A build that lost a claim is kept by its lane as soon as a pass of another place releases it, before its own next
/// pass, as a lane that waits in the relay is told to: the provider of the build it served before is dropped.
#[rstest]
#[tokio::test]
async fn a_released_build_is_kept_before_the_next_pass_of_its_lane() {
    let mem = Arc::new(Mem::default());
    let set = |name: &str, key: &str, segments: &str| {
        format!(
            "name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}.yaml\n"
        )
    };
    mem.put("f.yaml", &flag_file(1));
    for name in ["before", "after"] {
        mem.put(&format!("{name}.yaml"), STATIC_SEGMENTS);
    }
    mem.put("one/s.yaml", &set("first", KEY, "before"));
    mem.put("two/s.yaml", &set("second", "second-key", "before"));
    let source: Arc<dyn Source> = Arc::<Mem>::clone(&mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: ["one/", "two/"]
            .map(|prefix| SetSource {
                connection: "mem".to_owned(),
                prefix: prefix.to_owned(),
            })
            .into(),
        default_set: None,
    };
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::new(Status::new()),
    );
    let mut loader = semaffore_testhelpers::Steps::new(loader.with_segments(SegmentSetup {
        call: semaffore_core::CallBound::default(),
        states: semaffore_core::ConnStates::default(),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    }));
    loader.pass().await;
    // the new build of the second claims the key of the first, which keeps it
    mem.put("two/s.yaml", &set("second", KEY, "after"));
    loader.pass_of(1).await.unwrap();
    assert_eq!(
        loader.stats().segment_providers_held,
        3,
        "the loser is not kept: the served one and its own are held"
    );
    mem.put("one/s.yaml", &set("first", "another-key", "before"));
    loader.pass_of(0).await.unwrap();
    assert!(registry.load().resolve(KEY).is_some(), "released");
    assert_eq!(loader.stats().segment_providers_held, 2, "and kept");
}

/// Every lane reads the one registry: a parse that the lanes share is counted once.
#[rstest]
#[tokio::test]
async fn the_stats_of_the_lanes_count_a_shared_parse_once() {
    let mem = Arc::new(Mem::default());
    mem.put("f.yaml", &flag_file(1));
    mem.put("one/s.yaml", &SET.replace("reload-key", "one-key"));
    mem.put(
        "two/s.yaml",
        &SET.replace("name: s", "name: t")
            .replace("reload-key", "two-key"),
    );
    let source: Arc<dyn Source> = Arc::<Mem>::clone(&mem);
    let spec = |prefix: &str| SetSource {
        connection: "mem".to_owned(),
        prefix: prefix.to_owned(),
    };
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![spec("one/"), spec("two/")],
        default_set: None,
    };
    let mut steps = semaffore_testhelpers::Steps::new(Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::new(Status::new()),
    ));
    assert_eq!(steps.pass().await.sets, 2);
    assert_eq!(steps.stats().flag_parses_held, 1);
}

/// A loader that is not a lane has nowhere to publish: its pass reads nothing and holds nothing.
#[rstest]
#[tokio::test]
async fn a_pass_of_a_loader_that_is_not_a_lane_holds_nothing() {
    let mem = Arc::new(Mem::default());
    mem.put("f.yaml", &flag_file(1));
    mem.put("sets/s.yaml", SET);
    let mut loader = rig_over(&mem).loader.into_loader();
    for _ in 0..2 {
        let report = loader.marked_pass(&AtomicBool::new(false)).await;
        assert_eq!(report, PassReport::default());
    }
    assert_eq!(loader.stats(), LoaderStats::default());
}

/// Lanes share their sources: a place is forgotten only when no lane names it any more.
#[rstest]
#[tokio::test]
async fn a_place_that_another_lane_names_is_not_forgotten() {
    let mem = Arc::new(Mem::default());
    mem.put("shared/f.yaml", &flag_file(1));
    mem.put("own/f.yaml", &flag_file(1));
    let set = |name: &str, prefix: &str| {
        format!("name: {name}\napiKeys: [{name}-{KEY}]\nflags:\n  - prefix: {prefix}\n")
    };
    mem.put("one/s.yaml", &set("one", "shared/"));
    mem.put("two/s.yaml", &set("two", "shared/"));
    let rig = rig_over(&mem);
    let lane = |place: usize, prefix: &str| {
        let spec = SetSource {
            connection: "mem".to_owned(),
            prefix: prefix.to_owned(),
        };
        rig.loader.loader().lane_of(LaneKey::Source(spec), place)
    };
    let (mut one, mut two) = (lane(0, "one/"), lane(1, "two/"));
    one.marked_pass(&AtomicBool::new(false)).await;
    two.marked_pass(&AtomicBool::new(false)).await;
    let told = || std::mem::take(&mut *mem.forgotten.lock().unwrap());
    mem.put("one/s.yaml", &set("one", "own/"));
    one.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!(told(), Vec::<String>::new(), "the other lane names it");
    drop(one);
    let mut left = told();
    left.sort();
    assert_eq!(left, ["one/", "own/"], "the first lane ends");
    drop(two);
    let mut left = told();
    left.sort();
    assert_eq!(left, ["shared/", "two/"], "no lane names it");
}

/// The source is told of a place that no flag set names any more, so it drops what it kept of a listing of it.
#[rstest]
#[tokio::test]
async fn a_place_that_no_flag_set_names_is_forgotten() {
    let mem = Arc::new(Mem::default());
    mem.put("f.yaml", &flag_file(1));
    mem.put("g/f.yaml", &flag_file(1));
    mem.put(
        "sets/s.yaml",
        "apiKeys: [reload-key]\nflags:\n  - prefix: g/\n",
    );
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let told = || std::mem::take(&mut *mem.forgotten.lock().unwrap());
    assert_eq!(told(), Vec::<String>::new(), "first load");
    mem.put("sets/s.yaml", SET);
    rig.loader.pass().await;
    assert_eq!(told(), ["g/"], "the entry changed");
    drop(rig);
    let mut left = told();
    left.sort();
    assert_eq!(left, ["f.yaml", "sets/"], "the loader ends");
}

/// `pass.go` (`strings.HasSuffix(item.Key, "/")`): a prefix listing skips a key that ends in `/` (the folder marker
/// that S3 lists), for flag set files and for flag files. The file connection cannot hold such a key, so the bucket is in
/// memory; the dot rule has its own row in `loader.rs`.
#[rstest]
#[tokio::test]
async fn a_key_ending_in_a_slash_of_a_prefix_listing_is_not_read() {
    let (key, folder) = (decode("cmVsb2FkLWtleQ=="), decode("Zm9sZGVy"));
    let mem = Arc::new(Mem::default());
    mem.put(
        "sets/s.yaml",
        &format!("name: s\napiKeys: [{key}]\nflags:\n  - prefix: fl/\n"),
    );
    mem.put(
        "sets/folder.yaml/",
        &format!("name: folder\napiKeys: [{folder}]\nflags:\n  - key: fl/shown.yaml\n"),
    );
    mem.put("fl/shown.yaml", &flag_file(1));
    mem.put(
        "fl/folder.yaml/",
        "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
    );
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let flags: Vec<String> = rig
        .registry
        .load()
        .resolve(&key)
        .map_or_else(Vec::new, |set| set.flags.keys().cloned().collect());
    assert_eq!(flags, ["f"], "the flag file with a slash is not read");
    assert!(
        rig.registry.load().resolve(&folder).is_none(),
        "the flag set file with a slash is not read"
    );
}
