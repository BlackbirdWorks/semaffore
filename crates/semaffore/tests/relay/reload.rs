//! Reload rows over an in-memory source: readiness after a first read that failed, what a bad file tells and when, and
//! a reload loop against evaluations (newest state wins, nothing mixes two generations).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};

use semaffore_core::evaluation::{evaluate_many, evaluate_one};
use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::ratelimit::REFUSED;
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_eval::Context;
use semaffore_testhelpers::FixedClock;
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
    mem: Arc<Mem>,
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
        mem: Arc::clone(mem),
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
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(TOLD))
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
    Put(&'static str, &'static str),
    Delete(&'static str),
    Refuse(bool),
}

const BROKEN: &str = "f: [not a flag";
const BROKEN_OTHER: &str = "g: {also not";

/// `TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`: a problem is told once while it lasts, again when it returns,
/// and only after a pass that read everything.
#[tokio::test]
async fn a_bad_file_is_told_once_after_a_full_read() {
    let good = flag_file(1);
    let good: &'static str = Box::leak(good.into_boxed_str());
    let tests: Vec<(&str, Vec<Step>, usize)> = vec![
        (
            "broken stays broken over three polls",
            vec![
                Step::Put("f.yaml", BROKEN),
                Step::Put("f.yaml", BROKEN),
                Step::Put("f.yaml", BROKEN),
            ],
            1,
        ),
        (
            "broken, fixed, broken again",
            vec![
                Step::Put("f.yaml", BROKEN),
                Step::Put("f.yaml", good),
                Step::Put("f.yaml", BROKEN),
            ],
            2,
        ),
        (
            "other broken content of the same kind is told once",
            vec![
                Step::Put("f.yaml", BROKEN),
                Step::Put("f.yaml", BROKEN_OTHER),
            ],
            1,
        ),
        (
            "a listing the limit stopped judges nobody",
            vec![
                Step::Refuse(true),
                Step::Put("f.yaml", BROKEN),
                Step::Refuse(true),
                Step::Refuse(false),
            ],
            1,
        ),
        (
            "a problem that stays is not told again after a partial pass",
            vec![
                Step::Put("f.yaml", BROKEN),
                Step::Refuse(true),
                Step::Refuse(false),
            ],
            1,
        ),
        (
            "missing then invalid is a new problem",
            vec![Step::Delete("f.yaml"), Step::Put("f.yaml", BROKEN)],
            2,
        ),
    ];
    for (name, steps, want) in tests {
        let sink = capture();
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET);
        mem.put("f.yaml", good);
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        assert_eq!(sink.told(), 0, "{name}: a good start tells nothing");
        let mut partial_told = None;
        for step in steps {
            match step {
                Step::Put(key, body) => mem.put(key, body),
                Step::Delete(key) => mem.delete(key),
                Step::Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
            }
            rig.loader.pass().await;
            if mem.refuse_list.load(Ordering::SeqCst) {
                partial_told = Some(sink.told());
            }
        }
        if name == "a listing the limit stopped judges nobody" {
            assert_eq!(
                partial_told,
                Some(0),
                "{name}: no line before the read is complete"
            );
        }
        assert_eq!(
            sink.told(),
            want,
            "{name}: {}",
            String::from_utf8_lossy(&sink.0.lock().unwrap())
        );
    }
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

/// Reloads in a loop against evaluations of one flag and of every flag: every flag carries the generation, a bulk
/// answer holds one generation, and no task sees a generation older than one it already saw (newest wins).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reloads_against_evaluations_never_mix_or_go_back() {
    let mem = Arc::new(Mem::default());
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [reload-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n",
    );
    mem.put_all(&generation_files(1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let registry = Arc::clone(&rig.registry);
    let done = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap()));
    let mut readers = Vec::new();
    for _ in 0..READERS {
        let (registry, done, clock) =
            (Arc::clone(&registry), Arc::clone(&done), Arc::clone(&clock));
        readers.push(tokio::spawn(async move {
            let ctx = Context {
                key: "user".to_owned(),
                anonymous: false,
                attributes: serde_json::Map::new(),
            };
            let (mut last, mut answers) = (0_i64, 0_u64);
            while !done.load(Ordering::Acquire) {
                let Some(set) = registry.load().resolve(KEY) else {
                    return Err("the set vanished".to_owned());
                };
                let single = evaluate_one(&set, "a0", &ctx, clock.as_ref()).await;
                let seen = single
                    .and_then(|o| o.value)
                    .and_then(|v| v.as_i64())
                    .ok_or("no single answer")?;
                if seen < last {
                    return Err(format!("single went back from {last} to {seen}"));
                }
                last = seen;
                let set = registry.load().resolve(KEY).ok_or("the set vanished")?;
                let all = evaluate_many(&set, &BTreeSet::new(), &ctx, clock.as_ref()).await;
                let generations: BTreeSet<i64> = all
                    .iter()
                    .filter_map(|(_, o)| o.value.as_ref().and_then(serde_json::Value::as_i64))
                    .collect();
                if all.len() != 10 || generations.len() != 1 {
                    return Err(format!("a bulk answer mixes generations: {generations:?}"));
                }
                let bulk = generations.iter().copied().next().unwrap_or_default();
                if bulk < last {
                    return Err(format!("bulk went back from {last} to {bulk}"));
                }
                last = bulk;
                answers += 1;
                tokio::task::yield_now().await;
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
    let set = rig.registry.load().resolve(KEY).unwrap();
    let ctx = Context {
        key: "user".to_owned(),
        anonymous: false,
        attributes: serde_json::Map::new(),
    };
    let last = evaluate_one(&set, "b4", &ctx, clock.as_ref())
        .await
        .unwrap();
    assert_eq!(last.value.and_then(|v| v.as_i64()), Some(GENERATIONS));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    let _ = &rig.mem;
}
