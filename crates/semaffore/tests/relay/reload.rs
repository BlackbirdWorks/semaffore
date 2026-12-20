//! Reload rows over an in-memory source: readiness after a first read that failed, what a bad file tells and when, and
//! a reload loop against evaluations (newest state wins, nothing mixes two generations).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};

use semaffore_core::evaluation::evaluate_one;
use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::ratelimit::REFUSED;
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_eval::Context;
use semaffore_http::server::{AppState, Settings, router, serve};
use semaffore_testhelpers::FixedClock;
use tokio::net::TcpListener;
use tracing_subscriber::fmt::MakeWriter;

const KEY: &str = "reload-key";
const TOLD: &str = "is not usable";

/// A bucket in memory: put, delete, make reads fail, stop listings as the request limit does.
#[derive(Default)]
struct Mem {
    files: Mutex<BTreeMap<String, (u64, Vec<u8>)>>,
    stamp: AtomicU64,
    gets: AtomicU64,
    refuse_list: AtomicBool,
    down: Mutex<BTreeSet<String>>,
    fail_prefix: Mutex<Option<String>>,
}

impl Mem {
    fn put(&self, key: &str, body: &str) {
        let stamp = self.stamp.fetch_add(1, Ordering::SeqCst);
        self.files
            .lock()
            .unwrap()
            .insert(key.to_owned(), (stamp, body.as_bytes().to_vec()));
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
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if self.refuse_list.load(Ordering::SeqCst) {
                return Err(SourceError::Failed(REFUSED.to_owned()));
            }
            if self.fail_prefix.lock().unwrap().as_deref() == Some(prefix) {
                return Err(SourceError::Failed("service".to_owned()));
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
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            let down = self.down.lock().unwrap().contains(key);
            if down {
                return Err(SourceError::Failed("service".to_owned()));
            }
            let found = self.files.lock().unwrap().get(key).cloned();
            let (stamp, body) = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(stamp.to_string()),
                body,
            })
        })
    }
}

struct Rig {
    loader: Loader,
    registry: Arc<Registry>,
    status: Arc<Status>,
}

fn rig_over(mem: &Arc<Mem>) -> Rig {
    let source: Arc<dyn Source> = mem.clone();
    let cfg = LoaderConfig {
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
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

thread_local! {
    static SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
}

/// The lines of the test thread. One subscriber serves the whole test binary (a per-thread subscriber would let the
/// callsite cache of another test decide what is seen) and hands each line to the sink of the thread that logged it.
#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

struct ToSink;

impl Write for ToSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        SINK.with(|sink| {
            if let Some(sink) = sink.borrow().as_ref() {
                sink.0.lock().unwrap().extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for ToSink {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        Self
    }
}

impl Sink {
    fn told(&self) -> usize {
        self.count(TOLD)
    }

    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }
}

fn capture() -> Sink {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(ToSink)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let sink = Sink::default();
    SINK.with(|slot| *slot.borrow_mut() = Some(sink.clone()));
    sink
}

/// What a step does to the bucket before one pass.
enum Step {
    Put(&'static str, String),
    Delete(&'static str),
    Refuse(bool),
}

use Step::{Delete, Put, Refuse};

const BROKEN: &str = "f: [not a flag";
const BROKEN_OTHER: &str = "g: {also not";
const NOT_FAILING: &str = "is not failing any more";
const VALID_AGAIN: &str = "is valid again";
const CAP_SUMMARY: &str = "more flag set files are not usable than this log names";

fn put(key: &'static str, body: &str) -> Step {
    Put(key, body.to_owned())
}

/// `TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`, `TestLogs_ABadFlagSetFileIsToldOnceAfterItSettles` (invalid
/// content and a missing file wait for a second complete pass), `problemKey` (a changed reason is told again) and
/// `noteSetsValidAgain` / `noteRecoveredFiles` (one line when a problem ends).
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of rows")]
async fn what_a_bad_file_tells_and_when() {
    struct Row {
        name: &'static str,
        steps: Vec<Step>,
        told: usize,
        recovered: usize,
        valid_again: usize,
    }
    let good = flag_file(1);
    let rows = vec![
        Row {
            name: "broken stays broken over three polls",
            steps: vec![
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
            ],
            told: 1,
            recovered: 0,
            valid_again: 0,
        },
        Row {
            name: "broken for one pass only is never told (settling)",
            steps: vec![put("f.yaml", BROKEN), put("f.yaml", &good)],
            told: 0,
            recovered: 0,
            valid_again: 0,
        },
        Row {
            name: "broken, fixed, broken again: told again, one recovery line",
            steps: vec![
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
                put("f.yaml", &good),
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
            ],
            told: 2,
            recovered: 1,
            valid_again: 0,
        },
        Row {
            name: "another reason of the same kind is told again",
            steps: vec![
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN_OTHER),
                put("f.yaml", BROKEN_OTHER),
            ],
            told: 2,
            recovered: 1, // as semaphore's noteRecoveredFiles: the old key ends while the new one settles
            valid_again: 0,
        },
        Row {
            name: "a listing the limit stopped judges nobody",
            steps: vec![
                Refuse(true),
                put("f.yaml", BROKEN),
                Refuse(true),
                Refuse(false),
                Refuse(false),
            ],
            told: 1,
            recovered: 0,
            valid_again: 0,
        },
        Row {
            name: "a problem that stays is not told again after a partial pass",
            steps: vec![
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
                Refuse(true),
                Refuse(false),
            ],
            told: 1,
            recovered: 0,
            valid_again: 0,
        },
        Row {
            name: "missing then invalid is a new problem",
            steps: vec![
                Delete("f.yaml"),
                Delete("f.yaml"),
                put("f.yaml", BROKEN),
                put("f.yaml", BROKEN),
            ],
            told: 2,
            recovered: 1, // the same quirk
            valid_again: 0,
        },
        Row {
            name: "a missing file that comes back is one recovery",
            steps: vec![Delete("f.yaml"), Delete("f.yaml"), put("f.yaml", &good)],
            told: 1,
            recovered: 1,
            valid_again: 0,
        },
        Row {
            name: "an invalid flag set file is told once and reported valid again",
            steps: vec![
                put("sets/s.yaml", "not: [a set"),
                put("sets/s.yaml", "not: [a set"),
                put("sets/s.yaml", SET),
            ],
            told: 1,
            recovered: 0,
            valid_again: 1,
        },
    ];
    for row in rows {
        let sink = capture();
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET);
        mem.put("f.yaml", &good);
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        assert_eq!(sink.told(), 0, "{}: a good start tells nothing", row.name);
        let mut partial_told = None;
        for step in row.steps {
            match step {
                Put(key, body) => mem.put(key, &body),
                Delete(key) => mem.delete(key),
                Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
            }
            rig.loader.pass().await;
            if mem.refuse_list.load(Ordering::SeqCst) {
                partial_told = Some(sink.told());
            }
        }
        if row.name == "a listing the limit stopped judges nobody" {
            assert_eq!(
                partial_told,
                Some(0),
                "{}: no line before the read is complete",
                row.name
            );
        }
        let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
        assert_eq!(sink.told(), row.told, "{}: {all}", row.name);
        assert_eq!(
            sink.count(NOT_FAILING),
            row.recovered,
            "{}: {all}",
            row.name
        );
        assert_eq!(
            sink.count(VALID_AGAIN),
            row.valid_again,
            "{}: {all}",
            row.name
        );
    }
}

/// `TestLogs_ManyBadFilesAreSummarised`, `TestLogs_FilesPastTheCapAreNamedWhenSlotsFree`,
/// `TestLogs_AnUnchangedPassNamesNothingNew`: at most twenty files are named, one summary line says how many are not,
/// an unchanged pass names nothing new, and a file past the cap is named when a slot is free.
#[tokio::test]
async fn many_bad_files_are_summarised_and_named_when_slots_free() {
    const SETS: usize = 25;
    let sink = capture();
    let mem = Arc::new(Mem::default());
    for i in 0..SETS {
        mem.put(
            &format!("sets/s{i:02}.yaml"),
            &format!("name: s{i:02}\napiKeys: [key-{i:02}]\nflags:\n  - key: f{i:02}.yaml\n"),
        );
        mem.put(&format!("f{i:02}.yaml"), &flag_file(1));
    }
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    for i in 0..SETS {
        mem.put(&format!("f{i:02}.yaml"), BROKEN);
    }
    rig.loader.pass().await;
    assert_eq!(
        sink.told(),
        0,
        "the first pass that sees a problem tells nothing"
    );
    rig.loader.pass().await;
    assert_eq!(sink.told(), 20, "twenty are named");
    assert_eq!(sink.count(CAP_SUMMARY), 1, "one summary line");
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(sink.told(), 20, "an unchanged pass names nothing new");
    assert_eq!(sink.count(CAP_SUMMARY), 1, "the summary is not repeated");
    for i in 0..3 {
        mem.put(&format!("f{i:02}.yaml"), &flag_file(2));
    }
    rig.loader.pass().await;
    assert_eq!(sink.count(NOT_FAILING), 3, "three recoveries");
    assert_eq!(
        sink.told(),
        23,
        "the three that were past the cap take the free slots at once"
    );
    assert_eq!(sink.count(CAP_SUMMARY), 2, "the summary says the new count");
    rig.loader.pass().await;
    assert_eq!(
        sink.told(),
        23,
        "the last two stay unnamed while no slot is free"
    );
    assert_eq!(sink.count(CAP_SUMMARY), 2);
}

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
    let set = rig.registry.load().resolve(KEY)?;
    let ctx = Context {
        key: "user".to_owned(),
        anonymous: false,
        attributes: serde_json::Map::new(),
    };
    let clock = FixedClock("2025-06-15T12:00:00Z".parse().unwrap());
    evaluate_one(&set, flag, &ctx, &clock)
        .await
        .and_then(|o| o.value)
        .and_then(|v| v.as_i64())
}

/// A bad flag file holds only itself: the other files serve what they read now, a file that never loaded is left out,
/// and the flag set fails as a whole only when none of its files is readable and valid now (it serves its last good
/// version then, or nothing). `Consumer.variantOf` / `Consumer.serve`; `TestConsumer_Handle_FailedFileOfASet`,
/// `TestFileStore_HalfWrittenFlagFileKeepsTheLastGoodVersion`, `TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`,
/// `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of rows")]
async fn a_bad_flag_file_holds_only_itself() {
    struct Row {
        name: &'static str,
        first: Vec<(&'static str, String)>,
        passes: Vec<Vec<Step>>,
        want_a: Option<i64>,
        want_b: Option<i64>,
        want: Readiness,
        recovered: usize,
    }
    let broken = |key| Put(key, BROKEN.to_owned());
    let rows = vec![
        Row {
            name: "a changes to good while b breaks: new a, old b",
            first: two_files(),
            passes: vec![vec![Put("a.yaml", named("fa", 2)), broken("b.yaml")]],
            want_a: Some(2),
            want_b: Some(1),
            want: Readiness::Ready("degraded"),
            recovered: 0,
        },
        Row {
            name: "first read with one of two files broken: the other serves",
            first: vec![
                ("sets/s.yaml", SET_AB.to_owned()),
                ("a.yaml", named("fa", 1)),
                ("b.yaml", BROKEN.to_owned()),
            ],
            passes: vec![],
            want_a: Some(1),
            want_b: None,
            want: Readiness::Ready("degraded"),
            recovered: 0,
        },
        Row {
            name: "first read with every file broken: nothing is served, the relay is ready",
            first: vec![
                ("sets/s.yaml", SET_AB.to_owned()),
                ("a.yaml", BROKEN.to_owned()),
                ("b.yaml", BROKEN.to_owned()),
            ],
            passes: vec![],
            want_a: None,
            want_b: None,
            want: Readiness::Ready("empty"),
            recovered: 0,
        },
        Row {
            name: "a broken file recovers: its new content, one recovery line",
            first: two_files(),
            passes: vec![
                vec![broken("b.yaml")],
                vec![broken("b.yaml")],
                vec![Put("b.yaml", named("fb", 3))],
            ],
            want_a: Some(1),
            want_b: Some(3),
            want: Readiness::Ready("serving"),
            recovered: 1,
        },
        Row {
            name: "a file is deleted while another changes: old b stays, new a serves",
            first: two_files(),
            passes: vec![vec![Delete("b.yaml"), Put("a.yaml", named("fa", 2))]],
            want_a: Some(2),
            want_b: Some(1),
            want: Readiness::Ready("degraded"),
            recovered: 0,
        },
        Row {
            name: "every file breaks after a good read: the last good version serves",
            first: two_files(),
            passes: vec![vec![broken("a.yaml"), Delete("b.yaml")]],
            want_a: Some(1),
            want_b: Some(1),
            want: Readiness::Ready("degraded"),
            recovered: 0,
        },
        Row {
            name: "the only file is missing on a first read: nothing is served",
            first: vec![("sets/s.yaml", SET_AB.to_owned())],
            passes: vec![],
            want_a: None,
            want_b: None,
            want: Readiness::Ready("empty"),
            recovered: 0,
        },
    ];
    for row in rows {
        let sink = capture();
        let mem = Arc::new(Mem::default());
        for (key, body) in &row.first {
            mem.put(key, body);
        }
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        for edits in row.passes {
            for step in edits {
                match step {
                    Put(key, body) => mem.put(key, &body),
                    Delete(key) => mem.delete(key),
                    Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
                }
            }
            rig.loader.pass().await;
        }
        assert_eq!(value(&rig, "fa").await, row.want_a, "{}: a", row.name);
        assert_eq!(value(&rig, "fb").await, row.want_b, "{}: b", row.name);
        assert_eq!(rig.status.readiness(), row.want, "{}", row.name);
        assert_eq!(sink.count(NOT_FAILING), row.recovered, "{}", row.name);
    }
}

/// A flag file named by its key whose LISTING failed is not a missing object (the store was down): the other file
/// serves, the relay is ready and degraded, and the next complete pass tells nothing about a missing file.
#[tokio::test]
async fn a_failed_listing_of_a_flag_file_is_not_a_missing_object() {
    let sink = capture();
    let mem = Arc::new(Mem::default());
    for (key, body) in two_files() {
        mem.put(key, &body);
    }
    *mem.fail_prefix.lock().unwrap() = Some("a.yaml".to_owned());
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fa").await, None);
    assert_eq!(value(&rig, "fb").await, Some(1));
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(sink.count("does not exist"), 0);
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fa").await, Some(1));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
}

/// `TestConsumer_Run_UnreadSources`: the listing works and every flag set file is refused by the store: not read, so
/// not ready; one file of several unreadable: read. `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`:
/// content that does not parse was read.
#[tokio::test]
async fn readiness_after_a_first_read_that_failed() {
    // every flag set file is unreadable
    let mem = Arc::new(Mem::default());
    mem.put("sets/a.yaml", SET);
    mem.down.lock().unwrap().insert("sets/a.yaml".to_owned());
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
    // the store answers: ready and serving
    mem.down.lock().unwrap().clear();
    mem.put("f.yaml", &flag_file(1));
    rig.loader.pass().await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // one of two unreadable on a first read: read
    let mem = Arc::new(Mem::default());
    mem.put("sets/a.yaml", SET);
    mem.put(
        "sets/b.yaml",
        "name: b\napiKeys: [other-key]\nflags:\n  - key: f.yaml\n",
    );
    mem.put("f.yaml", &flag_file(1));
    mem.down.lock().unwrap().insert("sets/b.yaml".to_owned());
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    // content that does not parse: read, nothing served
    let mem = Arc::new(Mem::default());
    mem.put("sets/a.yaml", "not: [a set");
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
}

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
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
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
            while !done.load(Ordering::Acquire) {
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
                answers += 1;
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

/// A flag set file that is not usable now holds its flag set whole, even when a flag file of the set changes in the
/// same pass: `Consumer.onSet` (a document that does not decode leaves no current version) and `Consumer.onUnreadable`
/// (refused or unreadable) leave the unit without one, and `Consumer.choose` serves its last good version. A healthy
/// flag set next to it keeps updating.
#[tokio::test]
async fn an_unusable_flag_set_file_holds_its_flag_set_whole() {
    const OTHER: &str = "name: o\napiKeys: [other-key]\nflags:\n  - key: o.yaml\n";
    const BAD_SET: &str = "name: s\napiKeys: [reload-key]\nflags: [not a list";
    for (name, down) in [("invalid document", false), ("unreadable document", true)] {
        let mem = Arc::new(Mem::default());
        for (key, body) in two_files() {
            mem.put(key, &body);
        }
        mem.put("sets/o.yaml", OTHER);
        mem.put("o.yaml", &named("fo", 1));
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1), "{name}");
        if down {
            mem.put("sets/s.yaml", &format!("{SET_AB}# touched\n"));
            mem.down.lock().unwrap().insert("sets/s.yaml".to_owned());
        } else {
            mem.put("sets/s.yaml", BAD_SET);
        }
        mem.put("a.yaml", &named("fa", 2));
        mem.put("o.yaml", &named("fo", 2));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1), "{name}: held whole");
        assert_eq!(value(&rig, "fb").await, Some(1), "{name}");
        let other = rig.registry.load().resolve("other-key");
        assert!(other.is_some(), "{name}: the other flag set is served");
        mem.down.lock().unwrap().clear();
        mem.put("sets/s.yaml", SET_AB);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(2), "{name}: valid again");
    }
}
