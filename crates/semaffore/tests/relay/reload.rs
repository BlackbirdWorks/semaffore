//! Reload rows over an in-memory source: readiness after a first read that failed, what a bad file tells and when, and
//! a reload loop against evaluations (newest state wins, nothing mixes two generations).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use crate::{capture, common_serve::serve, decode};
use jiff::Timestamp;
use semaffore_core::{
    Awaited, BoxFuture, CHECK_RETRY_EVERY, Check, Child, Class, LaneKey, Loader, LoaderConfig,
    LoaderStats, Object, ObjectInfo, PassReport, PollSettings, Polling, Readiness, Registry,
    SegmentSetup, SetSource, Source, SourceError, Spread, StartGate, Status, Store, Version,
    Waiter, default_key, evaluate_one_in, run_after_connections_refreshable,
};
use semaffore_eval::{Clock, Context};
use semaffore_http::{AppState, Settings, router};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

const KEY: &str = "reload-key";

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
    rig_at(mem, "sets/")
}

fn rig_at(mem: &Arc<Mem>, prefix: &str) -> Rig {
    let source: Arc<dyn Source> = Arc::<Mem>::clone(mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: prefix.to_owned(),
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::new());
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

/// What a step does to the bucket before one pass.
enum Step {
    Put(&'static str, String),
    Delete(&'static str),
    Refuse(bool),
}

use Step::{Delete, Put, Refuse};

const BROKEN: &str = "f: [not a flag";
// a text that is YAML and does not fit the model: its reason has no line, unlike the syntax error of BROKEN
const BROKEN_OTHER: &str = "g: {variations: [not, a, map]}";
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
            want: Readiness::Ready("degraded"),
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
            want: Readiness::Ready("degraded"),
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

/// A flag set file is read up to 1 MiB (`polling.DefaultMaxSetFileBytes`): at exactly the limit it is served, one byte
/// over and at 1.5 MiB it is refused like an unusable file. A refused file is ready and `degraded` at the first load,
/// and at a reload the last good set stays and the relay says `degraded` (semaphore `Readiness.state`).
#[tokio::test]
async fn a_flag_set_file_over_one_mib_is_refused_like_an_unusable_one() {
    struct Row {
        name: &'static str,
        size: usize,
        first: Option<i64>,
        first_readiness: Readiness,
        reload: Option<i64>,
        reload_readiness: Readiness,
    }
    const MIB: usize = 1 << 20;
    let padded = |size: usize| {
        let head = format!("{SET}# ");
        let tail = size - head.len() - 1;
        format!("{head}{}\n", "x".repeat(tail))
    };
    let rows = [
        Row {
            name: "exactly the limit",
            size: MIB,
            first: Some(1),
            first_readiness: Readiness::Ready("serving"),
            reload: Some(1),
            reload_readiness: Readiness::Ready("serving"),
        },
        Row {
            name: "one byte over",
            size: MIB + 1,
            first: None,
            first_readiness: Readiness::Ready("degraded"),
            reload: Some(1),
            reload_readiness: Readiness::Ready("degraded"),
        },
        Row {
            name: "1.5 MiB",
            size: MIB + MIB / 2,
            first: None,
            first_readiness: Readiness::Ready("degraded"),
            reload: Some(1),
            reload_readiness: Readiness::Ready("degraded"),
        },
    ];
    for row in rows {
        let set = padded(row.size);
        assert_eq!(set.len(), row.size, "{}: the file has its size", row.name);
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", &set);
        mem.put("f.yaml", &flag_file(1));
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        assert_eq!(
            value(&rig, "f").await,
            row.first,
            "{}: first load",
            row.name
        );
        assert_eq!(
            rig.status.readiness(),
            row.first_readiness,
            "{}: first load",
            row.name
        );

        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET);
        mem.put("f.yaml", &flag_file(1));
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        mem.put("sets/s.yaml", &set);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, row.reload, "{}: reload", row.name);
        assert_eq!(
            rig.status.readiness(),
            row.reload_readiness,
            "{}: reload",
            row.name
        );
    }
}

/// The reasons and the wording of the warning for a refused file, as the Go relay logs them (run on Go: the reason with
/// the kind and the `flags <place>:` prefix, the key errors, a set whose only flag file is refused is not served).
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of rows")]
async fn a_refused_file_tells_the_words_of_the_go_relay() {
    struct Row {
        name: &'static str,
        files: Vec<(&'static str, String)>,
        want: Vec<&'static str>,
    }
    let bad = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n";
    let four = (1..=4).fold(String::new(), |mut all, i| {
        let _ = write!(
            all,
            "b{i}:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n"
        );
        all
    });
    let query = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n  targeting:\n    - query: \"(((\"\n      variation: a\n";
    let set = |keys: &str, files: &[&str]| {
        let flags = files.iter().fold(String::new(), |mut all, f| {
            let _ = writeln!(all, "  - key: {f}");
            all
        });
        format!("name: s\napiKeys: [{keys}]\nflags:\n{flags}")
    };
    let rows = [
        Row {
            name: "the only flag file is refused: the set is not served, the reason names kind and place",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", bad.to_owned()),
            ],
            want: vec![
                "flags mem/bad.yaml: the object is not valid: 1 problems, first problem: undeclared-variation, in flags \"f\"",
                "the flag set is not served until the file is fixed",
            ],
        },
        Row {
            name: "four flags are named three and one more",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", four),
            ],
            want: vec![
                "the object is not valid: 4 problems, first problem: undeclared-variation, in flags \"b1\", \"b2\", \"b3\" and 1 more",
            ],
        },
        Row {
            name: "a query that does not parse is a flag check failure",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", query.to_owned()),
            ],
            want: vec!["the object is not valid: 1 flags do not pass the flag check: \"f\""],
        },
        Row {
            name: "one of two flag files is refused: the other is served",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml", "good.yaml"])),
                ("bad.yaml", bad.to_owned()),
                ("good.yaml", flag_file(1).replace("f:", "g:")),
            ],
            want: vec![
                "the file is not served until it is fixed, the other files of the flag set are served",
            ],
        },
        Row {
            name: "a bad date is told with its path, the expected form and the line",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                (
                    "bad.yaml",
                    "f:\n  variations:\n    a: 1\n    b: 2\n  defaultRule:\n    variation: a\n  scheduledRollout:\n    - date: notadate\n".to_owned(),
                ),
            ],
            want: vec![
                "the object is not a valid document: f.scheduledRollout[0].date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 8",
            ],
        },
        Row {
            name: "a date as a variation value names the flag",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                (
                    "bad.yaml",
                    "f:\n  variations:\n    a: 2001-01-01\n  defaultRule:\n    variation: a\n".to_owned(),
                ),
            ],
            want: vec![
                "the object is not valid: 1 problems, first problem: invalid-value, in flags \"f\"",
            ],
        },
        Row {
            name: "a repeated key",
            files: vec![
                ("sets/s.yaml", set("k1, k1", &["f.yaml"])),
                ("f.yaml", flag_file(1)),
            ],
            want: vec![
                "flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: duplicate of documents[0].flagSets[0].apiKeys[0]",
            ],
        },
        Row {
            name: "an empty key",
            files: vec![
                ("sets/s.yaml", set("k1, \"\"", &["f.yaml"])),
                ("f.yaml", flag_file(1)),
            ],
            want: vec![
                "apiKeys must not contain an empty key",
            ],
        },
    ];
    for row in rows {
        let sink = capture();
        let mem = Arc::new(Mem::default());
        for (key, body) in &row.files {
            mem.put(key, body);
        }
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        rig.loader.pass().await;
        let logged = sink.text().replace("\\\"", "\"");
        for want in row.want {
            assert!(
                logged.contains(want),
                "{}: {want} is not in {logged}",
                row.name
            );
        }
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
    // semaphore, `Readiness.state`: an invalid flag set file is `degraded`, before `empty`
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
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
                answers += 1;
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
        assert_eq!(
            value_in(&rig, "other-key", "fo").await,
            Some(2),
            "{name}: the other flag set serves its update"
        );
        mem.down.lock().unwrap().clear();
        mem.put("sets/s.yaml", SET_AB);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(2), "{name}: valid again");
    }
}

const START_LIMIT: Duration = Duration::from_secs(30);

/// A `startup: wait` store that the test brings up (`up`), or that never answers (`never`).
struct Switch {
    up: watch::Receiver<bool>,
}

impl Awaited for Switch {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            if *self.up.borrow() {
                Check::Passed
            } else {
                Check::Failed(Class::Timeout, "")
            }
        })
    }

    fn target(&self) -> semaffore_core::Target {
        store_target()
    }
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

/// A waiter that the test drives: the pause between two tries of the check returns at once, the bound of the check
/// ends at once when `limit_ends` and never otherwise, and each other wait (the pause of the poll loop) takes one tick.
struct Release {
    ticks: tokio::sync::Mutex<mpsc::Receiver<()>>,
    limit_ends: bool,
}

impl Waiter for Release {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if delay == CHECK_RETRY_EVERY {
                tokio::task::yield_now().await;
            } else if delay == START_LIMIT {
                if self.limit_ends {
                    tokio::task::yield_now().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } else {
                let _ = self.ticks.lock().await.recv().await;
            }
        })
    }
}

/// The relay as `app::run_with` wires it: the loader and the poll loop with a start gate over the real status and registry,
/// and the real routes on a bound listener. The test drives time through the store and the ticks only.
struct Wired {
    status: Arc<Status>,
    registry: Arc<Registry>,
    base: String,
    up: watch::Sender<bool>,
    tick: mpsc::Sender<()>,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<(), semaffore_core::StartFailed>>,
    server: Option<oneshot::Sender<()>>,
}

fn wire(loader: Loader, registry: &Arc<Registry>, status: &Arc<Status>, never: bool) -> Wired {
    let (up, up_rx) = watch::channel(false);
    let (tick, ticks) = mpsc::channel(4);
    let (stop, stopped) = watch::channel(false);
    status.waiting_for_connections(true);
    let awaited: Arc<dyn Awaited> = Arc::new(Switch { up: up_rx });
    let gate = StartGate {
        waits: vec![("store".to_owned(), awaited)],
        limit: START_LIMIT,
        status: Arc::clone(status),
        tally: Arc::new(semaffore_core::CheckTally::new(1)),
    };
    let task = tokio::spawn(async move {
        let waiter: Arc<dyn Waiter> = Arc::new(Release {
            ticks: tokio::sync::Mutex::new(ticks),
            limit_ends: never,
        });
        let polling = Polling {
            loader,
            settings: PollSettings::default(),
            waiter,
            spread: Spread::new(7),
            stop: stopped,
        };
        run_after_connections_refreshable(gate, polling, None).await
    });
    Wired {
        status: Arc::clone(status),
        registry: Arc::clone(registry),
        base: String::new(),
        up,
        tick,
        stop,
        task,
        server: None,
    }
}

impl Wired {
    async fn serve(mut self) -> Self {
        let state = AppState {
            registry: Arc::clone(&self.registry),
            status: Arc::clone(&self.status),
            clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
            settings: Arc::new(Settings::default()),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(serve(listener, router(state), async move {
            let _ = stopped.await;
        }));
        self.server = Some(stop);
        self
    }

    async fn probe(&self, path: &str) -> (u16, String) {
        let response = reqwest::Client::new()
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        let body: serde_json::Value =
            serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        let word = body["reason"]
            .as_str()
            .or_else(|| body["state"].as_str())
            .unwrap_or_default()
            .to_owned();
        (code, word)
    }

    async fn passes(&self, at_least: u64) {
        self.status
            .subscribe()
            .wait_for(|n| *n >= at_least)
            .await
            .unwrap();
    }

    /// The store comes up and the wait of the probes is cleared (a yield, never a sleep).
    async fn bring_up(&self) {
        self.up.send(true).unwrap();
        while self.status.is_waiting() {
            tokio::task::yield_now().await;
        }
    }

    async fn end(self) {
        self.stop.send(true).unwrap();
        assert_eq!(self.task.await.unwrap(), Ok(()));
    }
}

fn wired_rig(mem: &Arc<Mem>) -> (Loader, Arc<Registry>, Arc<Status>) {
    let rig = rig_over(mem);
    (rig.loader.into_loader(), rig.registry, rig.status)
}

/// The start gate against the first pass (semaphore: `Readiness.Ready` and `firstPullWait`, `TestStartup_GatedConnection`
/// row "before: waiting", `connectcheck.Gate`): the passes run while a `startup: wait` store is down, flags are loaded
/// meanwhile, and `/readyz` says `waiting-for-connections` until the store answers.
#[tokio::test]
async fn a_wait_store_that_is_down_holds_readiness_while_the_flags_are_already_loaded() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    assert_eq!(
        registry.load().resolve(KEY).map(|s| s.flags.len()),
        Some(1),
        "the flags are loaded while the store is down"
    );
    for (path, want) in [
        ("/readyz", (503, "waiting-for-connections")),
        ("/livez", (503, "waiting-for-connections")),
        ("/startupz", (503, "waiting-for-connections")),
    ] {
        let (code, word) = wired.probe(path).await;
        assert_eq!((code, word.as_str()), want, "{path}");
    }
    wired.bring_up().await;
    assert_eq!(wired.probe("/readyz").await, (200, "serving".to_owned()));
    assert_eq!(wired.probe("/livez").await.0, 200);
    assert_eq!(wired.probe("/startupz").await.0, 200);
    wired.end().await;
}

/// A source that cannot be read while the store is down: the reason of the flag source wins (`Readiness.Ready`: the
/// wait is named only once the first pull is complete), and a failed first pass is retried by the poll loop, so the relay
/// is ready after a later pass that reads (no ordering is needed).
#[tokio::test]
async fn a_failed_first_pass_is_retried_and_readiness_needs_both() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    *mem.fail_prefix.lock().unwrap() = Some("sets/".to_owned());
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    assert_eq!(
        wired.probe("/readyz").await,
        (503, "flag-source-unread".to_owned()),
        "unread wins over the wait"
    );
    assert_eq!(wired.probe("/startupz").await.1, "waiting-for-connections");
    wired.bring_up().await;
    assert_eq!(
        wired.probe("/readyz").await,
        (503, "flag-source-unread".to_owned()),
        "the store is up, the source still is not read"
    );
    *mem.fail_prefix.lock().unwrap() = None;
    wired.tick.send(()).await.unwrap();
    wired.passes(2).await;
    assert_eq!(wired.probe("/readyz").await, (200, "serving".to_owned()));
    assert_eq!(registry.load().resolve(KEY).map(|s| s.flags.len()), Some(1));
    wired.end().await;
}

/// A store that never answers fails the start with its name (`connectcheck.Gate.Record`), the poll task ends, and a
/// stop ends the wait at once (it is not left running until the limit).
#[tokio::test]
async fn a_store_that_never_answers_fails_the_start_and_a_stop_ends_the_wait() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, true);
    assert_eq!(
        wired.task.await.unwrap(),
        Err(store_failed("store", Class::Timeout))
    );
    assert!(!matches!(status.readiness(), Readiness::Ready(_)));
    // a store that is still awaited when the stop comes: the task ends at once with no error
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false);
    wired.passes(1).await;
    wired.end().await;
}

const ENTRY_SET: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - prefix: ";

/// A prefix that the set file newly names and that cannot be listed is a problem of the whole flag set file
/// (semaphore `resolvePrefix`, `failf`): the set keeps what it served, and the listing of another entry does not stand
/// in for the prefix, so a changed object below the old one is not read.
#[tokio::test]
async fn a_new_prefix_that_cannot_be_listed_keeps_what_was_served() {
    let rows = [
        ("the prefix moves", "b/\n", None),
        ("a prefix is added", "a/\n  - prefix: b/\n", Some(2)),
    ];
    for (name, entries, a_after) in rows {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", &format!("{ENTRY_SET}a/\n"));
        mem.put("a/f.yaml", &named("fa", 1));
        mem.put("b/f.yaml", &named("fb", 5));
        let mut rig = rig_over(&mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1), "{name}: good");
        mem.put("sets/s.yaml", &format!("{ENTRY_SET}{entries}"));
        mem.put("a/f.yaml", &named("fa", 2));
        *mem.fail_prefix.lock().unwrap() = Some("b/".to_owned());
        for pass in ["first", "second"] {
            rig.loader.pass().await;
            assert_eq!(value(&rig, "fa").await, Some(1), "{name}: {pass}");
            assert_eq!(value(&rig, "fb").await, None, "{name}: {pass}");
        }
        *mem.fail_prefix.lock().unwrap() = None;
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fb").await, Some(5), "{name}: listed");
        assert_eq!(value(&rig, "fa").await, a_after, "{name}: listed");
    }
}

/// semaphore keeps no listing of a prefix: one that cannot be listed keeps the last good version also when it held
/// nothing, so a changed file named by key is not taken until the prefix lists.
#[tokio::test]
async fn an_empty_prefix_that_cannot_be_listed_keeps_what_was_served() {
    let mem = Arc::new(Mem::default());
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - prefix: extra/\n",
    );
    mem.put("f.yaml", &flag_file(1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "good");
    mem.put("f.yaml", &flag_file(2));
    *mem.fail_prefix.lock().unwrap() = Some("extra/".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "not listed");
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "listed");
}

/// semaphore keeps the whole last good version while any prefix cannot be listed, also one whose last listing named
/// files: no new version is made of the files it remembers and what did change.
#[tokio::test]
async fn a_listed_prefix_that_cannot_be_listed_keeps_the_last_good_version() {
    let mem = Arc::new(Mem::default());
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - prefix: extra/\n",
    );
    mem.put("f.yaml", &flag_file(1));
    mem.put("extra/g.yaml", &named("g", 1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "good");
    mem.put("f.yaml", &flag_file(2));
    *mem.fail_prefix.lock().unwrap() = Some("extra/".to_owned());
    for pass in ["first", "second"] {
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{pass}: not listed");
        assert_eq!(value(&rig, "g").await, Some(1), "{pass}: not listed");
    }
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "listed");
}

/// The same for a new segments prefix: new flags are not published over the old segments (semaphore `resolvePrefix`,
/// `failf`).
#[tokio::test]
async fn a_new_segments_prefix_that_cannot_be_listed_keeps_the_last_good_version() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("segs.yaml", STATIC_SEGMENTS);
    mem.put("f.yaml", &flag_file(1));
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "good");
    mem.put("sets/s.yaml", &format!("{SEGMENTS_SET}  - prefix: more/\n"));
    mem.put("f.yaml", &flag_file(2));
    *mem.fail_prefix.lock().unwrap() = Some("more/".to_owned());
    for pass in ["first", "second"] {
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{pass}: not listed");
    }
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "listed");
}

/// A problem of a flag set file says that the previous version is kept only when one is served (semaphore
/// `servingOf`), not because an earlier version of the file parsed.
#[tokio::test]
async fn a_flag_set_that_was_never_served_keeps_no_previous_version() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", &format!("{ENTRY_SET}gone/\n"));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [reload-key]\nflags: [not a list",
    );
    rig.loader.pass().await;
    let report = rig.status.report();
    let kept: Vec<bool> = report
        .place
        .invalid
        .iter()
        .filter(|file| file.file.ends_with("sets/s.yaml"))
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [false]);
}

/// The version of a flag set follows the content it serves (`Consumer.add`: the object name of a served file carries
/// the checksum of its served content): while a changed file is unreadable and its last good content stands in, the
/// set is not versioned by the new object, so the pass that reads it gives another version.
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

const SEGMENTS_SET: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";
const STATIC_BODY: &str = "segments:\n  - name: beta\n    members: [alice]\n";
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
    rig.registry
        .load()
        .resolve(KEY)
        .and_then(|s| s.segments.clone())
        .is_some_and(|h| h.0.defines("beta"))
}

fn segments_bucket() -> Arc<Mem> {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("f.yaml", &flag_file(1));
    mem.put("segs.yaml", STATIC_SEGMENTS);
    mem
}

/// A segments file that the flag set names by its key and that is deleted keeps its last good document, as a flag
/// file does (`Consumer.serve` falls back for any problem of a file, flag or segments).
#[tokio::test]
async fn a_deleted_segments_file_keeps_its_last_good_document() {
    let mem = segments_bucket();
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert!(defines_beta(&rig));
    mem.delete("segs.yaml");
    mem.put("f.yaml", &flag_file(2));
    rig.loader.pass().await;
    assert!(defines_beta(&rig), "the segment is still defined");
    assert_eq!(value(&rig, "f").await, Some(2), "the flags update");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
}

/// A segments file that no longer decodes keeps its last good document, and the readiness says `degraded` on every
/// pass: its flag set file is not served as it is (semaphore `Readiness.state`).
#[tokio::test]
async fn a_refused_segments_file_leaves_the_readiness_degraded_on_every_pass() {
    let mem = segments_bucket();
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    mem.put("segs.yaml", "segments: [not, a, document]");
    for pass in 1..=3 {
        rig.loader.pass().await;
        assert!(
            defines_beta(&rig),
            "pass {pass}: the segment is still defined"
        );
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "pass {pass}"
        );
    }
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

/// A removed or renamed flag set, and one that names no segments file any more, leaves nothing behind (semaphore
/// keeps only what the last listing named); while the listing fails, what is held stays.
#[tokio::test]
async fn a_flag_set_that_left_is_not_held() {
    const PLAIN: &str = "apiKeys: [reload-key]\nflags:\n  - key: f.yaml\n";
    let with_segments = SEGMENTS_SET.replace("name: s\n", "");
    let mem = Arc::new(Mem::default());
    mem.put("f.yaml", &flag_file(1));
    mem.put("segs.yaml", STATIC_SEGMENTS);
    mem.put("sets/a.yaml", &with_segments);
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 1, 1), "first load");
    for (old, new) in [
        ("sets/a.yaml", "sets/b.yaml"),
        ("sets/b.yaml", "sets/c.yaml"),
    ] {
        mem.delete(old);
        mem.put(new, &with_segments);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 1, 1), "renamed to {new}");
    }
    *mem.fail_prefix.lock().unwrap() = Some("sets/".to_owned());
    mem.delete("sets/c.yaml");
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 1, 1), "the listing fails");
    assert!(defines_beta(&rig), "the listing fails");
    *mem.fail_prefix.lock().unwrap() = None;
    mem.put("sets/d.yaml", PLAIN);
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 0, 1), "another set, without segments");
    mem.put("sets/d.yaml", &with_segments);
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 1, 1), "it names segments");
    mem.put("sets/d.yaml", PLAIN);
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 0, 1), "it names segments no more");
    mem.delete("sets/d.yaml");
    rig.loader.pass().await;
    assert_eq!(held(&rig), (0, 0, 0), "no flag set is left");
}

/// A build that removes `segments` and is not served keeps the segment provider: the served state still uses it, and a
/// later listing that fails must find it.
#[tokio::test]
async fn a_build_that_is_not_served_keeps_the_segment_provider() {
    struct Case {
        name: &'static str,
        // the flags entry of the edit, and the read that the request limit refuses in that pass
        flags: &'static str,
        throttled: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "the flags are not usable",
            flags: "gone.yaml",
            throttled: None,
        },
        Case {
            name: "the request limit cuts the build",
            flags: "cut.yaml",
            throttled: Some("cut.yaml"),
        },
    ];
    for case in cases {
        let mem = segments_bucket();
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert!(defines_beta(&rig), "{}: first load", case.name);

        mem.put(
            "sets/s.yaml",
            &format!(
                "name: s\napiKeys: [reload-key]\nflags:\n  - key: {}\n",
                case.flags
            ),
        );
        mem.put("f.yaml", &flag_file(2));
        // valid, so a pass that reads it serves another value
        mem.put("cut.yaml", &flag_file(2));
        *mem.throttled.lock().unwrap() = case.throttled.map(str::to_owned);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{}: refused", case.name);
        if mem.throttled.lock().unwrap().take().is_some() {
            // the round of a cut pass keeps its listings: a pass that reads the rest ends it, so the next one lists anew
            mem.put("cut.yaml", BROKEN);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: read", case.name);
        }

        mem.put("sets/s.yaml", SEGMENTS_SET);
        *mem.fail_prefix.lock().unwrap() = Some("segs.yaml".to_owned());
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "{}: served", case.name);
        assert!(defines_beta(&rig), "{}: the listing fails", case.name);
    }
}

/// Refuses one build of the flag set `s` of `mem` with the edit `edit`, then takes the edit back and lets the listing
/// of `failing` fail in the pass that sees it.
async fn refuse_then_revert_while_listing_fails(
    mem: &Arc<Mem>,
    rig: &mut Rig,
    edit: &str,
    set: &str,
    failing: &str,
) {
    mem.put("sets/s.yaml", edit);
    rig.loader.pass().await;
    mem.put("sets/s.yaml", set);
    *mem.fail_prefix.lock().unwrap() = Some(failing.to_owned());
    rig.loader.pass().await;
}

const REFUSED_WITH_OTHER_SEGMENTS: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: gone.yaml\nsegments:\n  - key: other.yaml\n";

/// The provider of a build that is not served never stands in: a segment rule keeps the answer of the served files.
#[tokio::test]
async fn a_build_that_is_not_served_does_not_replace_the_segment_provider() {
    let mem = segments_bucket();
    mem.put("f.yaml", RULED);
    mem.put("segs.yaml", &members("user"));
    mem.put("other.yaml", &members("someone-else"));
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "first load");
    refuse_then_revert_while_listing_fails(
        &mem,
        &mut rig,
        REFUSED_WITH_OTHER_SEGMENTS,
        SEGMENTS_SET,
        "segs.yaml",
    )
    .await;
    assert_eq!(value(&rig, "f").await, Some(2), "the listing fails");
}

/// The listing of a build that is not served never replaces the listing of the served entry at the same place.
#[tokio::test]
async fn a_build_that_is_not_served_does_not_replace_the_listing_of_an_entry() {
    let set = format!("{ENTRY_SET}a/\n");
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", &set);
    mem.put("a/f.yaml", &flag_file(1));
    mem.put("b/f.yaml", BROKEN);
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "first load");
    let edit = format!("{ENTRY_SET}b/\n");
    refuse_then_revert_while_listing_fails(&mem, &mut rig, &edit, &set, "a/").await;
    assert_eq!(value(&rig, "f").await, Some(1), "the listing fails");
}

/// Semaphore keeps the last good content of a file only when what holds it is served (`Consumer.variantOf` sets
/// `pending`, `assignClaims` promotes it): the content that only a refused build read never stands in.
#[tokio::test]
async fn the_content_that_a_refused_build_read_never_stands_in() {
    #[derive(Clone, Copy)]
    enum Fault {
        ReadFails,
        Invalid,
        Deleted,
    }
    struct Case {
        name: &'static str,
        fault: Fault,
    }
    let cases = [
        Case {
            name: "the read fails",
            fault: Fault::ReadFails,
        },
        Case {
            name: "the file is invalid",
            fault: Fault::Invalid,
        },
        Case {
            name: "the file is deleted",
            fault: Fault::Deleted,
        },
    ];
    for case in cases {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", BOTH);
        mem.put("f.yaml", &flag_file(1));
        mem.put("g.yaml", &named("g", 1));
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{}: first load", case.name);

        mem.put(
            "sets/s.yaml",
            &format!("{BOTH}segments:\n  - key: gone.yaml\n"),
        );
        mem.put("f.yaml", &flag_file(2));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{}: refused", case.name);

        mem.put("sets/s.yaml", BOTH);
        mem.put("f.yaml", &flag_file(1));
        match case.fault {
            Fault::ReadFails => {
                mem.down.lock().unwrap().insert("f.yaml".to_owned());
            }
            Fault::Invalid => mem.put("f.yaml", BROKEN),
            Fault::Deleted => mem.delete("f.yaml"),
        }
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{}: reverted", case.name);
    }
}

/// As above for a segments file.
#[tokio::test]
async fn the_segments_that_a_refused_build_read_never_stand_in() {
    let mem = segments_bucket();
    mem.put("f.yaml", RULED);
    mem.put("segs.yaml", &members("user"));
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "first load");

    mem.put("sets/s.yaml", &SEGMENTS_SET.replace("f.yaml", "gone.yaml"));
    mem.put("segs.yaml", &members("someone-else"));
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "refused");

    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("segs.yaml", &members("user"));
    mem.down.lock().unwrap().insert("segs.yaml".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "the read fails");
}

/// Nothing of a refused build stands in for a flag set that was never served (the Go relay serves nothing there).
#[tokio::test]
async fn a_set_that_was_never_served_takes_nothing_of_a_refused_build() {
    let mem = segments_bucket();
    let mut rig = segments_rig(&mem);
    mem.put(
        "sets/s.yaml",
        &format!("{SET}segments:\n  - key: gone.yaml\n"),
    );
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, None, "refused");
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    mem.down.lock().unwrap().insert("f.yaml".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, None, "the flag file cannot be read");

    let mem = segments_bucket();
    mem.put("f.yaml", RULED);
    mem.put("other.yaml", &members("user"));
    let mut rig = segments_rig(&mem);
    refuse_then_revert_while_listing_fails(
        &mem,
        &mut rig,
        REFUSED_WITH_OTHER_SEGMENTS,
        SEGMENTS_SET,
        "segs.yaml",
    )
    .await;
    assert_eq!(
        value(&rig, "f").await,
        None,
        "never served without its segments"
    );
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, None, "nor one pass later");
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "listed again");
    assert!(defines_beta(&rig), "the segments of the file that is named");

    // nor does the listing of the refused build, and with it the content it read
    let mem = Arc::new(Mem::default());
    mem.put("a/f.yaml", &flag_file(1));
    let mut rig = segments_rig(&mem);
    let set = format!("{ENTRY_SET}a/\n");
    let edit = format!("{set}segments:\n  - key: gone.yaml\n");
    refuse_then_revert_while_listing_fails(&mem, &mut rig, &edit, &set, "a/").await;
    assert_eq!(value(&rig, "f").await, None, "the prefix cannot be listed");
}

/// A flag set that holds nothing is not served from a part of its files (semaphore `resolveLoc`: an entry that cannot
/// be listed is a problem of the flag set file).
#[tokio::test]
async fn a_set_never_served_is_not_served_while_an_entry_cannot_be_listed() {
    struct Case {
        name: &'static str,
        set: String,
        failing: &'static str,
    }
    let cases = [
        Case {
            name: "one of two flag prefixes",
            set: format!("{ENTRY_SET}a/\n  - prefix: b/\n"),
            failing: "b/",
        },
        Case {
            name: "a segments file",
            set: format!("{ENTRY_SET}a/\nsegments:\n  - key: segs.yaml\n"),
            failing: "segs.yaml",
        },
    ];
    for case in cases {
        let mem = segments_bucket();
        mem.put("a/f.yaml", &flag_file(1));
        mem.put("b/g.yaml", &named("g", 1));
        mem.put("sets/s.yaml", &case.set);
        *mem.fail_prefix.lock().unwrap() = Some(case.failing.to_owned());
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "{}", case.name);
        *mem.fail_prefix.lock().unwrap() = None;
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{}: listed", case.name);
    }
}

/// A served set whose segments prefix is empty has no provider, and keeps what it held when the prefix cannot be
/// listed: the whole set file has a problem (semaphore `resolvePrefix`, `failPrefix`).
#[tokio::test]
async fn a_served_set_with_no_segments_keeps_what_it_held_while_the_prefix_cannot_be_listed() {
    let mem = segments_bucket();
    mem.put(
        "sets/s.yaml",
        &format!("{SET}segments:\n  - prefix: seg/\n"),
    );
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "served");
    *mem.fail_prefix.lock().unwrap() = Some("seg/".to_owned());
    mem.put("f.yaml", &flag_file(2));
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "the old flags");
    *mem.fail_prefix.lock().unwrap() = None;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "listed again");
}

/// A flag file that two flag sets name stands in for each with what that set served of it.
#[tokio::test]
async fn a_shared_flag_file_stands_in_for_each_set_with_what_it_served() {
    let other = |segments: &str| {
        format!("name: t\napiKeys: [other-{KEY}]\nflags:\n  - key: f.yaml\n{segments}")
    };
    let other_key = format!("other-{KEY}");
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("sets/t.yaml", &other(""));
    mem.put("f.yaml", &flag_file(1));
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    mem.put("sets/t.yaml", &other("segments:\n  - key: gone.yaml\n"));
    mem.put("f.yaml", &flag_file(2));
    rig.loader.pass().await;
    let both = (
        value(&rig, "f").await,
        value_in(&rig, &other_key, "f").await,
    );
    assert_eq!(both, (Some(2), Some(1)), "one reads it, one is refused");
    mem.put("sets/t.yaml", &other(""));
    mem.put("f.yaml", &flag_file(3));
    mem.down.lock().unwrap().insert("f.yaml".to_owned());
    rig.loader.pass().await;
    let both = (
        value(&rig, "f").await,
        value_in(&rig, &other_key, "f").await,
    );
    assert_eq!(both, (Some(2), Some(1)), "the read fails");
}

/// A scheduled step of a file that two flag sets hold is advanced once: they go on sharing its flags.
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

/// The rejected definitions of a flag set that left are forgotten: they are told again when the set comes back.
#[tokio::test]
async fn rejected_definitions_are_told_again_for_a_flag_set_that_came_back() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put("f.yaml", RULED);
    mem.put(
        "segs.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    connection: nowhere\n",
    );
    mem.put("sets/s.yaml", SEGMENTS_SET);
    let mut rig = segments_rig(&mem);
    let told = || sink.count("dynamic segment definitions rejected");
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(told(), 1, "while it is there");
    mem.delete("sets/s.yaml");
    rig.loader.pass().await;
    mem.put("sets/s.yaml", SEGMENTS_SET);
    rig.loader.pass().await;
    assert_eq!(told(), 2, "after it left and came back");
}

/// The Go relay builds only what it serves: a refused build says nothing of its rules and definitions.
#[tokio::test]
async fn a_refused_build_warns_of_no_rule_and_no_definition() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put("f.yaml", RULED);
    mem.put(
        "segs.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: gamma\n    connection: nowhere\n",
    );
    mem.put(
        "sets/s.yaml",
        &format!("{SEGMENTS_SET}  - key: gone.yaml\n"),
    );
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    let told = || {
        (
            sink.count("the rule uses a segment that is not defined"),
            sink.count("dynamic segment definitions rejected"),
        )
    };
    assert_eq!(told(), (0, 0), "refused");
    mem.put("sets/s.yaml", SEGMENTS_SET);
    rig.loader.pass().await;
    assert_eq!(told(), (1, 1), "served");
    mem.put("f.yaml", RULED);
    rig.loader.pass().await;
    assert_eq!(told(), (1, 1), "built again");
}

const BOTH: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

const RULED: &str = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n  defaultRule: {name: d, variation: a}\n";

fn members(member: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [{member}]\n"
    )
}

/// What was told of a flag set is kept for its last build alone: a problem that was fixed, or left with its set, is
/// told again when it comes back.
#[tokio::test]
async fn an_undefined_segment_that_comes_back_is_told_again() {
    let sink = capture();
    let mem = segments_bucket();
    let defined = members("alice");
    let without = defined.replace("name: beta", "name: gamma");
    mem.put("f.yaml", RULED);
    mem.put("segs.yaml", &without);
    let mut rig = segments_rig(&mem);
    let told = || sink.count("the rule uses a segment that is not defined");
    for (name, segments, want) in [
        ("undefined", &without, 1),
        ("still undefined", &without, 1),
        ("defined", &defined, 1),
        ("undefined again", &without, 2),
    ] {
        mem.put("segs.yaml", segments);
        rig.loader.pass().await;
        assert_eq!(told(), want, "{name}");
    }
    mem.delete("sets/s.yaml");
    rig.loader.pass().await;
    mem.put("sets/s.yaml", SEGMENTS_SET);
    rig.loader.pass().await;
    assert_eq!(told(), 3, "the set left and came back");
}

/// The connection that a flag set needs and this relay cannot use is told once while the flag set is there, and again
/// when the flag set left and came back.
#[tokio::test]
async fn an_unusable_connection_is_told_again_for_a_flag_set_that_came_back() {
    let sink = capture();
    let mem = Arc::new(Mem::default());
    let set = "name: s\napiKeys: [reload-key]\nflags:\n  - {connection: other, key: f.yaml}\n";
    mem.put("sets/s.yaml", set);
    let source: Arc<dyn Source> = Arc::<Mem>::clone(&mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::from([("other".to_owned(), "redis".to_owned())]),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    ));
    let told = || sink.count("a flag set needs a connection of a type this relay cannot use");
    loader.pass().await;
    loader.pass().await;
    assert_eq!(told(), 1, "while it is there");
    mem.delete("sets/s.yaml");
    loader.pass().await;
    mem.put("sets/s.yaml", set);
    loader.pass().await;
    assert_eq!(told(), 2, "after it left and came back");
}

/// A build that the request limit cut does not lose the served segments file: new flags are served when the file
/// cannot be read after the edit is taken back.
#[tokio::test]
async fn a_cut_build_keeps_the_served_segments_file() {
    let mem = segments_bucket();
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    mem.put("sets/s.yaml", &SET.replace("f.yaml", "cut.yaml"));
    mem.put("f.yaml", &flag_file(2));
    // valid, so a pass that reads it serves another value
    mem.put("cut.yaml", &flag_file(2));
    *mem.throttled.lock().unwrap() = Some("cut.yaml".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "cut");
    *mem.throttled.lock().unwrap() = None;
    // the round of the cut pass keeps its listings: a pass that reads the rest ends it, so the next one lists anew
    mem.put("cut.yaml", BROKEN);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "the rest is refused");
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.down.lock().unwrap().insert("segs.yaml".to_owned());
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "the read fails");
    assert!(defines_beta(&rig), "the segment is still defined");
}

/// The stores are told the commands of what is served: a refused build does not replace them.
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
    let registry = Arc::new(Registry::new());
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
    let registry = Arc::new(Registry::new());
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

/// The listing of an entry that a served set file no longer has is not held.
#[tokio::test]
async fn the_listing_of_a_removed_entry_is_not_held() {
    let mem = Arc::new(Mem::default());
    for prefix in ["a", "b", "c"] {
        mem.put(&format!("{prefix}/f.yaml"), &named(prefix, 1));
    }
    mem.put(
        "sets/s.yaml",
        &format!("{ENTRY_SET}a/\n  - prefix: b/\n  - prefix: c/\n"),
    );
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 0, 3), "three entries");
    mem.put("sets/s.yaml", &format!("{ENTRY_SET}a/\n"));
    rig.loader.pass().await;
    assert_eq!(held(&rig), (1, 0, 1), "one entry");
}

/// Every lane reads the one registry: a parse that the lanes share is counted once.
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
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    ));
    assert_eq!(steps.pass().await.sets, 2);
    assert_eq!(steps.stats().flag_parses_held, 1);
}

/// A loader that is not a lane has nowhere to publish: its pass reads nothing and holds nothing.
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

/// `flagspec.UnmarshalSegments`: a segments file names its `apiVersion` and its `kind`; without either the file is
/// refused and, as nothing was ever read from it, the flag set is not served (Go answers 401 and `degraded`). A document built in memory may leave them empty; a file may not.
#[tokio::test]
async fn a_segments_file_without_its_header_is_refused() {
    struct Case {
        name: &'static str,
        text: &'static str,
        served: bool,
    }
    let cases = [
        Case {
            name: "both keys",
            text: "apiVersion: semaphore/v1\nkind: Segments\n",
            served: true,
        },
        Case {
            name: "neither key",
            text: "",
            served: false,
        },
        Case {
            name: "apiVersion only",
            text: "apiVersion: semaphore/v1\n",
            served: false,
        },
        Case {
            name: "kind only",
            text: "kind: Segments\n",
            served: false,
        },
    ];
    for case in cases {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENTS_SET);
        mem.put("f.yaml", &flag_file(1));
        mem.put("segs.yaml", &format!("{}{STATIC_BODY}", case.text));
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert_eq!(
            rig.registry.load().resolve(KEY).is_some(),
            case.served,
            "{}",
            case.name
        );
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready(if case.served { "serving" } else { "degraded" }),
            "{}",
            case.name
        );
    }
}

/// Segments files as the Go relay read them (run on each): the header may come through a merge key, what no field asks
/// for does not refuse the file, and a member or a name is a string and nothing else.
#[tokio::test]
async fn a_segments_file_is_read_as_the_go_relay_reads_it() {
    struct Case {
        name: &'static str,
        input: String,
        want: bool,
    }
    const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";
    let body = |extra: &str| format!("{HEADER}{STATIC_BODY}{extra}");
    let definition = |text: &str| format!("{HEADER}segments:\n  - name: beta\n    {text}\n");
    let merged = "<<: {apiVersion: semaphore/v1, kind: Segments}\n";
    let nested = format!("extra: {}{}\n", "[".repeat(200), "]".repeat(200));
    let aliases = (1..5).fold("x0: &a0 [1,1,1,1,1,1,1,1,1]\n".to_owned(), |text, n| {
        let of = vec![format!("*a{}", n - 1); 9].join(",");
        format!("{text}x{n}: &a{n} [{of}]\n")
    });
    let served = [
        ("header by a merge key", format!("{merged}{STATIC_BODY}")),
        (
            "header by a merged alias",
            format!("x: &h {{apiVersion: semaphore/v1, kind: Segments}}\n<<: *h\n{STATIC_BODY}"),
        ),
        ("unknown: a repeated key", body("extra: {a: 1, a: 2}\n")),
        (
            "unknown: a huge integer",
            body("extra: 123456789012345678901234567890\n"),
        ),
        ("unknown: two nan keys", body("extra: {.nan: 1, .NaN: 2}\n")),
        ("unknown: deep nesting", body(&nested)),
        ("unknown: a bad int", body("extra: !!int abc\n")),
        ("unknown: a bad bool", body("extra: !!bool maybe\n")),
        ("unknown: many aliases", body(&aliases)),
        ("a byte order mark", format!("\u{feff}{}", body(""))),
        ("no segments key", HEADER.to_owned()),
        (
            "members by a merge key",
            format!("{HEADER}x: &m {{members: [u]}}\nsegments:\n  - name: beta\n    <<: *m\n"),
        ),
    ];
    let refused = [
        (
            "a YAML 1.2 directive",
            format!("%YAML 1.2\n---\n{}", body("")),
        ),
        ("a null member", definition("members: [u, ~]")),
        ("a number as member", definition("members: [u, 12]")),
        ("a null name", body("  - name: null\n    members: [u]\n")),
        ("a number as key", body("1: x\n")),
        ("only a comment", "# nothing\n".to_owned()),
    ];
    let cases = served
        .into_iter()
        .map(|row| (row, true))
        .chain(refused.into_iter().map(|row| (row, false)))
        .map(|((name, input), want)| Case { name, input, want });
    for case in cases {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENTS_SET);
        mem.put("f.yaml", &flag_file(1));
        mem.put("segs.yaml", &case.input);
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert_eq!(
            rig.registry.load().resolve(KEY).is_some(),
            case.want,
            "{}",
            case.name
        );
    }
}

/// `Consumer.finish`: a flag set with no flag file to serve is not served, however good its segments file is (Go answers
/// 401 and `empty` for each).
#[tokio::test]
async fn a_flag_set_without_a_readable_flag_file_is_not_served() {
    struct Case {
        name: &'static str,
        input: &'static str,
    }
    let cases = [
        Case {
            name: "an empty flag file",
            input: "",
        },
        Case {
            name: "a flag file that does not parse",
            input: "f: [",
        },
        Case {
            name: "a flag file that does not pass the flag check",
            input: "f: {variations: {a: 1}}\n",
        },
    ];
    for Case { name, input } in cases {
        let sink = capture();
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENTS_SET);
        mem.put("f.yaml", input);
        mem.put(
            "segs.yaml",
            &format!("apiVersion: semaphore/v1\nkind: Segments\n{STATIC_BODY}"),
        );
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert!(rig.registry.load().resolve(KEY).is_none(), "{name}");
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "{name}"
        );
        let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
        assert!(
            all.contains("the flag set is not served until the file is fixed"),
            "{name}: {all}"
        );
    }
}

/// `relaycore.unknownFields` for a segments file: the unknown keys are told once, with the kind `segments`, the count,
/// and the paths under the name of the object, the keys of each mapping sorted. The line and the name are what the Go
/// relay logged for this file; a pass that reads the same file again tells nothing.
#[tokio::test]
async fn unknown_keys_of_a_segments_file_are_told_once() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put(
        "segs.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nextra: 1\nsegments:\n  - {name: beta, members: [alice], onEror: member}\n  - {name: two, members: [b], zed: 1, aa: 2}\n",
    );
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    rig.loader.pass().await;
    let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
    let lines: Vec<&str> = all
        .lines()
        .filter(|line| line.contains("unknown fields"))
        .collect();
    assert_eq!(lines.len(), 1, "{all}");
    for piece in [
        "kind=\"segments\"".to_owned(),
        "count=4".to_owned(),
        "files=mem/segs.yaml".to_owned(),
        format!(
            "fields={}",
            serde_json::to_string(
                &[
                    "<name on line 3 column 1>",
                    "segments[0].<name on line 5 column 36>",
                    "segments[1].<name on line 6 column 39>",
                    "segments[1].<name on line 6 column 31>"
                ]
                .map(|path| format!("mem/segs.yaml: {path}"))
            )
            .unwrap()
        ),
    ] {
        assert!(lines[0].contains(&piece), "{piece}: {}", lines[0]);
    }
}

/// A segments file that never loaded refuses the whole flag set, and the log says so: the flag set is not served, not
/// "the other files are served" (`Consumer.variantOf` returns the first problem as the problem of the flag set file).
#[tokio::test]
async fn a_never_loaded_segments_file_is_told_as_the_whole_flag_set_not_served() {
    let sink = capture();
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("f.yaml", &flag_file(1));
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    rig.loader.pass().await;
    let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
    assert_eq!(sink.told(), 1, "{all}");
    assert!(
        all.contains("the flag set is not served until the file is fixed"),
        "{all}"
    );
    assert!(!all.contains("the other files of the flag set"), "{all}");
    assert!(rig.registry.load().resolve(KEY).is_none(), "not served");
}

/// A segments listing that fails does not drop the documents it showed: when the listing is back and the document
/// is unchanged but a read would fail, the cached document is used and the flag files keep updating (the flag set is
/// not held for a document the relay already knows).
#[tokio::test]
async fn a_failed_segments_listing_keeps_the_known_documents() {
    let mem = segments_bucket();
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    *mem.fail_prefix.lock().unwrap() = Some("segs.yaml".to_owned());
    rig.loader.pass().await;
    *mem.fail_prefix.lock().unwrap() = None;
    mem.down.lock().unwrap().insert("segs.yaml".to_owned());
    mem.put("f.yaml", &flag_file(2));
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(2), "the flags update");
    assert!(defines_beta(&rig));
}

/// A store that does not answer fails the start only while no signal has arrived: after SIGTERM the connection timeout
/// does not cut the drain delay short (the gate never resolves, the end stays clean).
#[tokio::test]
async fn a_store_timeout_after_a_signal_does_not_fail_the_start() {
    struct Row {
        name: &'static str,
        signalled: bool,
        want_failure: bool,
    }
    let rows = [
        Row {
            name: "no signal: the start fails",
            signalled: false,
            want_failure: true,
        },
        Row {
            name: "signal first: the drain is kept",
            signalled: true,
            want_failure: false,
        },
    ];
    for row in rows {
        let (failed_tx, failed_rx) = oneshot::channel::<semaffore_core::StartFailed>();
        let (signal_tx, signal_rx) = watch::channel(false);
        if row.signalled {
            signal_tx.send(true).unwrap();
        }
        failed_tx
            .send(store_failed("store", Class::Timeout))
            .unwrap();
        let gate = tokio::spawn(semaffore::app::start_failure(failed_rx, signal_rx));
        // the task runs on this thread: a few turns are enough for it to resolve when it does
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.is_finished(), row.want_failure, "{}", row.name);
        if row.want_failure {
            assert!(
                matches!(
                    gate.await.unwrap(),
                    Err(semaffore::app::RunError::ConnectionFailed(text))
                        if text == store_failed("store", Class::Timeout).text()
                ),
                "{}",
                row.name
            );
        } else {
            gate.abort();
        }
    }
}

/// The watchdog and a store that did not answer end the start in one poll: the log names the store.
#[tokio::test]
async fn a_failed_store_is_named_when_the_watchdog_is_ready_too() {
    let sink = capture();
    let (failed_tx, failed_rx) = oneshot::channel::<semaffore_core::StartFailed>();
    let (_signal_tx, signal_rx) = watch::channel(false);
    failed_tx
        .send(store_failed("store-one", Class::Timeout))
        .unwrap();
    let gate = semaffore::app::start_failure(failed_rx, signal_rx);
    let watchdog = std::future::ready(Err(semaffore::app::RunError::StartTimeout));
    let ended = semaffore::app::first_start_end(gate, watchdog).await;
    assert!(
        matches!(&ended, Err(semaffore::app::RunError::ConnectionFailed(text)) if text.contains("\"store-one\" (valkey at db:6379) did not connect, error=timeout")),
        "{ended:?}"
    );
    assert_eq!(sink.count("store-one"), 1);
}

const SEGMENT_SET: &str =
    "name: s\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";
const SNAPSHOT: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: snap, connection: mem, mode: snapshot, version: {key: snap-version}}\n";
const GATED: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in, query: 'userId in segment(\"snap\")', variation: a}\n  defaultRule: {name: d, variation: b}\n";

/// A store that a segment needs is down at the first pass, which still loads the flags; the store comes up, the next
/// pass reads the snapshot, and the relay is ready and answers from it.
#[tokio::test]
async fn a_segment_store_that_was_down_at_the_first_pass_is_read_by_the_next() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", SNAPSHOT);
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
    let (loader, registry, status) = wired_rig(&mem);
    let loader = loader.with_segments(SegmentSetup {
        call: semaffore_core::CallBound::default(),
        states: semaffore_core::ConnStates::default(),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    });
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    let answer = |user: &'static str| {
        let url = format!("{}/ofrep/v1/evaluate/flags/gated", wired.base);
        async move {
            let body = format!("{{\"context\":{{\"userId\":\"{user}\"}}}}");
            let reply = reqwest::Client::new()
                .post(url)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            let json: serde_json::Value =
                serde_json::from_slice(&reply.bytes().await.unwrap()).unwrap();
            json["variant"].as_str().map(str::to_owned)
        }
    };
    assert!(
        answer("alice").await.as_deref() != Some("a"),
        "the snapshot is not loaded yet"
    );
    assert_eq!(wired.probe("/readyz").await.1, "waiting-for-connections");
    store.set_down(false);
    store.put_set(
        &default_key("", "snap", semaffore_config::Layout::Set),
        &["alice"],
    );
    store.put_version("snap-version", "1");
    wired.bring_up().await;
    wired.tick.send(()).await.unwrap();
    wired.passes(2).await;
    assert_eq!(wired.probe("/readyz").await, (200, "serving".to_owned()));
    assert_eq!(answer("alice").await.as_deref(), Some("a"));
    wired.end().await;
}

/// Refused content is judged once per version: a flag file or a segments file that never loaded and is invalid is not
/// read again while it stays the same (semaphore: `TestSource_Poll_UnchangedObjectsAreNotRead`; the source reads an object once per version and
/// the consumer judges the bytes, so three polls of unchanged bad content cost the three reads of the first).
#[tokio::test]
async fn unchanged_bad_content_that_never_loaded_is_read_once() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", BROKEN);
    let mut rig = rig_over(&mem);
    for _ in 0..3 {
        rig.loader.pass().await;
    }
    assert_eq!(mem.gets.load(Ordering::SeqCst), 3, "set file, a, b: once");
    assert_eq!(value(&rig, "fa").await, Some(1));
    // a change of the bad content is read again
    mem.put("b.yaml", BROKEN_OTHER);
    rig.loader.pass().await;
    assert_eq!(mem.gets.load(Ordering::SeqCst), 4);
    // the same for a segments file
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", BROKEN);
    let store = Arc::new(MemoryStore::new());
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), store);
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
    for _ in 0..3 {
        rig.loader.pass().await;
    }
    assert_eq!(
        mem.gets.load(Ordering::SeqCst),
        3,
        "set file, flags, segments: once"
    );
}

/// `redact` keeps the class, the count and the first problem of a rule that is broken, and the line of a document that
/// does not decode: a segments file that moves from one broken rule to another is told again, as `problemKey` does
/// (`TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`), and no value reaches the log.
#[tokio::test]
async fn two_different_reasons_of_one_file_are_told_twice_and_no_value_is_logged() {
    const SECRET_LOOKING: &str = "c2VjcmV0LWxvb2tpbmc=";
    let sink = capture();
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", SNAPSHOT);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), Arc::new(MemoryStore::new()));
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
    rig.loader.pass().await;
    let value_text = String::from_utf8(
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, SECRET_LOOKING).unwrap(),
    )
    .unwrap();
    let bodies = [
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: \"{value_text}!\", members: [x]}}\n"
        ),
        "kind: Wrong\nsegments: []\n".to_owned(),
        "segments: [not a list".to_owned(),
    ];
    for body in &bodies {
        mem.put("segs.yaml", body);
        // the first pass that sees a problem tells nothing, the second tells it
        rig.loader.pass().await;
        rig.loader.pass().await;
    }
    let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
    assert_eq!(sink.told(), 3, "{all}");
    assert!(
        all.contains("1 problems, first problem: segments[0].name"),
        "{all}"
    );
    assert!(
        all.contains("first problem: kind: kind must be Segments"),
        "{all}"
    );
    assert!(all.contains("decode error"), "{all}");
    assert!(!all.contains(&value_text), "no value in the log: {all}");
}

/// A flag set file that becomes valid with other API keys while every flag file is invalid: the last good flags go
/// under the new keys and the dropped key is free (`TestConsumer_LastGoodContentGoesUnderTheNewKeys`; sequence (viii)).
#[tokio::test]
async fn last_good_flags_go_under_the_new_keys_when_every_flag_file_breaks() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", &named("fb", 1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    assert_eq!(
        rig.registry.load().resolve(KEY).map(|s| s.flags.len()),
        Some(2)
    );
    mem.put(
        "sets/s.yaml",
        "name: s\napiKeys: [other-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n",
    );
    mem.put("a.yaml", BROKEN);
    mem.put("b.yaml", BROKEN);
    rig.loader.pass().await;
    let snapshot = rig.registry.load();
    assert_eq!(
        snapshot.resolve("other-key").map(|s| s.flags.len()),
        Some(2)
    );
    assert!(snapshot.resolve(KEY).is_none(), "the dropped key is free");
}

/// (ix) One flag file cannot be read in the store while the other changes: the new a and the old b are served, the
/// failure counts, and an unreadable file is told at once (`Consumer.serve` falls back for any problem of a file; no Go
/// test pins the told-at-once of an unreadable file, `stillSettling` reads only invalid and missing).
#[tokio::test]
async fn a_transport_error_on_one_flag_file_while_another_changes() {
    let sink = capture();
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", &named("fb", 1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    mem.put("a.yaml", &named("fa", 2));
    mem.put("b.yaml", &named("fb", 5));
    mem.down.lock().unwrap().insert("b.yaml".to_owned());
    let report = rig.loader.pass().await;
    assert_eq!(report.failures, 1);
    assert_eq!(value(&rig, "fa").await, Some(2), "a is new");
    assert_eq!(value(&rig, "fb").await, Some(1), "b is the old one");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(sink.told(), 1, "told at once");
    mem.down.lock().unwrap().clear();
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fb").await, Some(5));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
}

/// (x) What is SERVED across a partial pass and then a full one: the partial pass (the request limit stops the listing)
/// keeps what was served; the full pass applies the change and holds the broken file.
#[tokio::test]
async fn what_is_served_across_a_partial_pass_and_then_a_full_one() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", &named("fb", 1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    mem.put("a.yaml", &named("fa", 2));
    mem.put("b.yaml", BROKEN);
    mem.refuse_list.store(true, Ordering::SeqCst);
    rig.loader.pass().await;
    assert_eq!(
        value(&rig, "fa").await,
        Some(1),
        "a partial pass keeps what was served"
    );
    assert_eq!(value(&rig, "fb").await, Some(1));
    mem.refuse_list.store(false, Ordering::SeqCst);
    rig.loader.pass().await;
    assert_eq!(value(&rig, "fa").await, Some(2), "the full pass applies a");
    assert_eq!(value(&rig, "fb").await, Some(1), "and holds the old b");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
}

/// Low 4: while a flag set file is unusable and held whole, a flag file of it that was failing and reads again is not
/// told as recovered (`noteRecoveredFiles`, the `unt.cur == nil` branch); it is told when the flag set file is usable.
#[tokio::test]
async fn a_failing_file_of_a_held_flag_set_stays_failing_until_the_set_file_is_usable() {
    let sink = capture();
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", &named("fb", 1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    mem.put("b.yaml", BROKEN);
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(sink.told(), 1);
    // the flag set file breaks, and b is fixed meanwhile
    mem.put("sets/s.yaml", "not: [a set");
    mem.put("b.yaml", &named("fb", 2));
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(sink.count(NOT_FAILING), 0, "held whole: b stays failing");
    mem.put("sets/s.yaml", SET_AB);
    rig.loader.pass().await;
    assert_eq!(sink.count(NOT_FAILING), 1);
    assert_eq!(value(&rig, "fb").await, Some(2));
}

const DENIED_WARNING: &str = "may not read the metadata";
const DYNAMIC_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: sa, connection: c, mode: snapshot}\n";

/// A rig whose segments file names one snapshot segment on the connection `c`, whose store denies the metadata read.
fn denied_rig(mem: &Arc<Mem>) -> (Rig, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(
        &semaffore_core::meta_key("", "sa"),
        semaffore_core::MetaRead::Denied,
    );
    let mut rig = rig_over(mem);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores: BTreeMap::from([("c".to_owned(), shared)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    (rig, store)
}

/// The state of a denied metadata read belongs to the connection (semaphore keeps it on the provider, which outlives a
/// reload, `valkeysegment.disableMeta`): a reload that rebuilds the segments neither warns again nor reads again
/// before the one minute is up.
#[tokio::test]
async fn a_reload_keeps_the_denial_of_the_metadata_of_a_connection() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put("segs.yaml", DYNAMIC_SEGMENTS);
    let (mut rig, store) = denied_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(sink.count(DENIED_WARNING), 1);
    assert_eq!(store.meta_calls(), 1);
    // another definition: the segments are built again
    mem.put(
        "segs.yaml",
        &format!("{DYNAMIC_SEGMENTS}  - {{name: other, members: [alice]}}\n"),
    );
    rig.loader.pass().await;
    assert!(
        rig.registry
            .load()
            .resolve(KEY)
            .and_then(|s| s.segments.clone())
            .is_some_and(|h| h.0.defines("other")),
        "the segments were rebuilt"
    );
    assert_eq!(sink.count(DENIED_WARNING), 1, "told once");
    assert_eq!(store.meta_calls(), 1, "not read before the retry is due");
}

/// The state belongs to the connection, not to the segments that follow it (the provider outlives them): when no
/// segment follows the connection for a while and one comes back, the denial is still there (no new warning, no read
/// before the retry is due).
#[tokio::test]
async fn the_denial_of_a_connection_outlives_the_segments_that_follow_it() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put("segs.yaml", DYNAMIC_SEGMENTS);
    let (mut rig, store) = denied_rig(&mem);
    rig.loader.pass().await;
    assert_eq!(sink.count(DENIED_WARNING), 1);
    mem.put("segs.yaml", STATIC_SEGMENTS);
    rig.loader.pass().await;
    mem.put("segs.yaml", DYNAMIC_SEGMENTS);
    rig.loader.pass().await;
    assert_eq!(
        sink.count(DENIED_WARNING),
        1,
        "the state is the connection's"
    );
    assert_eq!(store.meta_calls(), 1);
}

/// The one blocking thread of the runtime, taken by the test until this is dropped: a parse of the loader, which runs on
/// that thread, waits behind it.
type Held = std::sync::mpsc::Sender<()>;

/// Run `test` on a runtime with one thread for the tasks and one blocking thread.
fn with_one_blocking_thread(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(test);
}

/// Take the blocking thread, behind every job that waits for it now: dropping `previous` lets those run.
async fn hold_parses(previous: Option<Held>) -> Held {
    let (held, release) = std::sync::mpsc::channel::<()>();
    let (taken, is_taken) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let _ = taken.send(());
        // ends when the sender is dropped
        let _ = release.recv();
    });
    drop(previous);
    is_taken.await.unwrap();
    held
}

/// Poll `pass` once: it goes as far as it can, and whether it still waits.
async fn still_waits(pass: Pin<&mut impl Future>) -> bool {
    let mut pass = pass;
    std::future::poll_fn(|cx| Poll::Ready(pass.as_mut().poll(cx).is_pending())).await
}

/// Go parses on a goroutine that the scheduler preempts, so requests are answered while a document is parsed. The
/// runtime of this test has one thread for its tasks, and the parse is held on the blocking thread: a parse on the
/// thread of the tasks would end the pass at once.
#[test]
fn requests_are_answered_while_a_slow_document_is_parsed() {
    struct Case {
        name: &'static str,
        input: (&'static str, String),
        /// The value served and whether the segment `beta` is defined, after the parse.
        want: (Option<i64>, bool),
    }
    let cases = [
        Case {
            name: "a flag file",
            input: ("f.yaml", flag_file(2)),
            want: (Some(2), true),
        },
        Case {
            name: "a flag set file, refused for its unknown field",
            input: ("sets/s.yaml", format!("{SET}extra: 1\n")),
            want: (Some(1), true),
        },
        Case {
            name: "a segments file",
            input: ("segs.yaml", STATIC_SEGMENTS.replace("beta", "gamma")),
            want: (Some(1), false),
        },
    ];
    with_one_blocking_thread(async {
        for Case { name, input, want } in cases {
            let mem = segments_bucket();
            let mut rig = segments_rig(&mem);
            rig.loader.pass().await;
            let before = rig.loader.stats().documents_parsed;
            mem.put(input.0, &input.1);
            let held = hold_parses(None).await;
            {
                let mut pass = std::pin::pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: no parse to hold");
                for _ in 0..3 {
                    let registry = Arc::clone(&rig.registry);
                    let request = tokio::spawn(async move { served(&registry, KEY, "f").await });
                    assert_eq!(request.await.unwrap(), Some(1), "{name}: during the parse");
                    assert!(
                        still_waits(pass.as_mut()).await,
                        "{name}: the parse is held"
                    );
                }
                drop(held);
                pass.await;
            }
            let got = (value(&rig, "f").await, defines_beta(&rig));
            assert_eq!(got, want, "{name}");
            let parses = rig.loader.stats().documents_parsed.saturating_sub(before);
            assert_eq!(
                parses, 1,
                "{name}: the held parse is of the changed document"
            );
        }
    });
}

/// A pass that is dropped while a document is parsed (its bound, or a stop) leaves the parse with the loader: the next
/// pass takes its result, or waits for it and reads the newer content.
#[test]
fn a_pass_dropped_during_a_parse_is_made_good_by_the_next() {
    struct Case {
        name: &'static str,
        input: Option<String>,
        /// The value served, and the parses started by both passes: set file, flag file and segments file.
        want: (i64, usize),
    }
    let cases = [
        Case {
            name: "the same content",
            input: None,
            want: (1, 3),
        },
        Case {
            name: "newer content",
            input: Some(flag_file(2)),
            want: (2, 4),
        },
    ];
    with_one_blocking_thread(async {
        for Case { name, input, want } in cases {
            let mem = segments_bucket();
            let mut rig = segments_rig(&mem);
            let mut held = hold_parses(None).await;
            {
                let mut pass = std::pin::pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: the set file");
                held = hold_parses(Some(held)).await;
                assert!(still_waits(pass.as_mut()).await, "{name}: the flag file");
            }
            // the set file and then the flag file were read: the parse of the flag file is held
            assert_eq!(mem.gets.load(Ordering::SeqCst), 2, "{name}");
            assert!(rig.registry.load().resolve(KEY).is_none(), "{name}");
            if let Some(newer) = input {
                mem.put("f.yaml", &newer);
            }
            {
                let mut pass = std::pin::pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: the next pass");
                drop(held);
                pass.await;
            }
            let got = (value(&rig, "f").await, rig.loader.stats().documents_parsed);
            assert_eq!(got, (Some(want.0), want.1), "{name}");
        }
    });
}

/// Drop a pass once it has asked for one object and the parse of that one is held.
async fn drop_during_the_parse(rig: &mut Rig, mem: &Mem, name: &str) {
    let asked = mem.gets.load(Ordering::SeqCst);
    let held = hold_parses(None).await;
    {
        let pass = std::pin::pin!(rig.loader.pass());
        assert!(still_waits(pass).await, "{name}: no parse to hold");
    }
    assert_eq!(
        mem.gets.load(Ordering::SeqCst),
        asked.saturating_add(1),
        "{name}"
    );
    drop(held);
}

/// An object changes, the pass that reads the new content is dropped, and the object goes back to the version that was
/// refused: the refusal is still reported, and nothing is said to have recovered.
#[test]
fn a_refusal_is_still_reported_after_a_dropped_pass() {
    struct Case {
        name: &'static str,
        input: (&'static str, String),
    }
    let cases = [
        Case {
            name: "a flag file",
            input: ("f.yaml", flag_file(2)),
        },
        Case {
            name: "a flag set file",
            input: ("sets/s.yaml", format!("{SEGMENTS_SET}extra: 1\n")),
        },
    ];
    with_one_blocking_thread(async {
        for Case { name, input } in cases {
            let sink = capture();
            let mem = segments_bucket();
            mem.put("f.yaml", &flag_file(1));
            mem.put(input.0, BROKEN);
            let refused = mem.files.lock().unwrap().get(input.0).cloned().unwrap();
            let mut rig = segments_rig(&mem);
            rig.loader.pass().await;
            rig.loader.pass().await;
            let before = sink.told();
            assert_eq!(before, 1, "{name}: {}", sink.text());
            mem.put(input.0, &input.1);
            drop_during_the_parse(&mut rig, &mem, name).await;
            mem.files
                .lock()
                .unwrap()
                .insert(input.0.to_owned(), refused);
            rig.loader.pass().await;
            rig.loader.pass().await;
            let told = (
                sink.told(),
                sink.count("is not failing any more"),
                sink.count("is valid again"),
            );
            assert_eq!(told, (before, 0, 0), "{name}: {}", sink.text());
        }
    });
}

/// `yaml.v3` reads a document in UTF-16 behind its byte order mark, so the relay does too, for each of the three kinds of
/// document. Without the mark, cut in a unit, or with a second mark it is refused (each row run on semaphore).
#[tokio::test]
async fn documents_in_utf_16_are_read_as_semaphore_reads_them() {
    #[derive(Clone, Copy)]
    enum Form {
        Little,
        Big,
        NoMark,
        CutInAUnit,
        TwoMarks,
    }
    struct Case {
        name: &'static str,
        object: &'static str,
        form: Form,
        want: bool,
    }
    let encoded = |form: Form, text: &str| -> Vec<u8> {
        let marked = match form {
            Form::Little | Form::Big | Form::CutInAUnit => format!("\u{feff}{text}"),
            Form::NoMark => text.to_owned(),
            Form::TwoMarks => format!("\u{feff}\u{feff}{text}"),
        };
        let mut bytes: Vec<u8> = marked
            .encode_utf16()
            .flat_map(|unit| match form {
                Form::Big => unit.to_be_bytes(),
                Form::Little | Form::NoMark | Form::CutInAUnit | Form::TwoMarks => {
                    unit.to_le_bytes()
                }
            })
            .collect();
        if matches!(form, Form::CutInAUnit) {
            bytes.push(b'x');
        }
        bytes
    };
    let case = |name, object, form, want| Case {
        name,
        object,
        form,
        want,
    };
    let cases = [
        case("segments, little endian", "segs.yaml", Form::Little, true),
        case("segments, big endian", "segs.yaml", Form::Big, true),
        case("flag file", "f.yaml", Form::Little, true),
        case("flag set file", "sets/s.yaml", Form::Big, true),
        case("no byte order mark", "segs.yaml", Form::NoMark, false),
        case("cut in a unit", "segs.yaml", Form::CutInAUnit, false),
        case("two byte order marks", "segs.yaml", Form::TwoMarks, false),
    ];
    let flags = flag_file(1);
    for Case {
        name,
        object,
        form,
        want,
    } in cases
    {
        let mem = Arc::new(Mem::default());
        for (key, text) in [
            ("sets/s.yaml", SEGMENTS_SET),
            ("f.yaml", flags.as_str()),
            ("segs.yaml", STATIC_SEGMENTS),
        ] {
            if key == object {
                mem.put_bytes(key, encoded(form, text));
            } else {
                mem.put(key, text);
            }
        }
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert_eq!(
            rig.registry.load().resolve(KEY).is_some(),
            want,
            "{name}: served"
        );
        assert_eq!(defines_beta(&rig), want, "{name}: segment");
    }
}

/// The `spanAttributes` block of a flag (`InternalFlag.IsValid`): a bad one refuses the flag file, as a scheduled step
/// that has one does; a header the operator refuses leaves out that flag only (each row run on semaphore).
#[tokio::test]
async fn the_span_attributes_block_of_a_flag_is_checked_as_semaphore_checks_it() {
    struct Case {
        name: &'static str,
        block: &'static str,
        want: (Option<i64>, Option<i64>),
    }
    let case = |name, block, want| Case { name, block, want };
    let both = (Some(1), Some(2));
    let none = (None, None);
    let cases = [
        case(
            "allowed names",
            "  spanAttributes: {requestHeaders: [x-tenant], flagMetadata: [owner]}\n",
            both,
        ),
        case("an empty block", "  spanAttributes: {}\n", both),
        case(
            "a credential header",
            "  spanAttributes: {requestHeaders: [Cookie]}\n",
            none,
        ),
        case(
            "a wildcard",
            "  spanAttributes: {requestHeaders: ['x-*']}\n",
            none,
        ),
        case(
            "an empty header name",
            "  spanAttributes: {requestHeaders: ['']}\n",
            none,
        ),
        case(
            "an empty metadata key",
            "  spanAttributes: {flagMetadata: ['']}\n",
            none,
        ),
        case(
            "a header the operator refuses",
            "  spanAttributes: {requestHeaders: [X-Internal]}\n",
            (None, Some(2)),
        ),
        case(
            "a step with a null block",
            "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: null}]\n",
            both,
        ),
        case(
            "a step with a block",
            "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: {}}]\n",
            none,
        ),
    ];
    for Case { name, block, want } in cases {
        let mem = Arc::new(Mem::default());
        mem.put(
            "sets/s.yaml",
            "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n",
        );
        mem.put(
            "f.yaml",
            &format!(
                "{}{block}g:\n  variations: {{a: 2}}\n  defaultRule: {{variation: a}}\n",
                flag_file(1)
            ),
        );
        let mut rig = rig_over(&mem);
        rig.loader = rig
            .loader
            .with(|loader| loader.with_refused_span_headers(&["x-internal".to_owned()]));
        rig.loader.pass().await;
        let got = (value(&rig, "f").await, value(&rig, "g").await);
        assert_eq!(got, want, "{name}");
    }
}

/// An object that the listing shows and that the read does not find, or finds empty: semaphore keeps the last good
/// content of a segments file (`Consumer.serve`) and the last good version of a flag set file (`assignClaims`, phase
/// two).
#[tokio::test]
async fn an_object_gone_or_empty_between_listing_and_read() {
    struct Row {
        name: &'static str,
        key: &'static str,
        body: &'static str,
        empty: bool,
        served: Option<i64>,
        defined: bool,
        told: &'static str,
    }
    let rows = [
        Row {
            name: "a segments file is gone",
            key: "segs.yaml",
            body: STATIC_SEGMENTS,
            empty: false,
            served: Some(1),
            defined: true,
            told: "the object does not exist",
        },
        Row {
            name: "a segments file is empty",
            key: "segs.yaml",
            body: STATIC_SEGMENTS,
            empty: true,
            served: Some(1),
            defined: true,
            told: "the object is empty",
        },
        Row {
            name: "a flag set file is gone",
            key: "sets/s.yaml",
            body: SEGMENTS_SET,
            empty: false,
            served: Some(1),
            defined: true,
            told: "the object does not exist",
        },
        Row {
            name: "a flag set file is empty",
            key: "sets/s.yaml",
            body: SEGMENTS_SET,
            empty: true,
            served: Some(1),
            defined: true,
            told: "the object is empty",
        },
    ];
    for row in rows {
        let sink = capture();
        let mem = segments_bucket();
        let mut rig = segments_rig(&mem);
        rig.loader.pass().await;
        assert!(defines_beta(&rig), "{}: before", row.name);
        // a new version, so that the object is read again
        mem.put(row.key, row.body);
        *mem.vanished.lock().unwrap() = Some((row.key, row.empty));
        rig.loader.pass().await;
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, row.served, "{}", row.name);
        assert_eq!(defines_beta(&rig), row.defined, "{}", row.name);
        let logged = sink.text();
        assert!(logged.contains(row.told), "{}: {logged}", row.name);
    }
}

/// A flag set file that is not found after a version refused for its API keys alone: semaphore gives a listed file
/// its last good version back (`assignClaims`, phase two).
#[tokio::test]
async fn a_set_file_gone_after_it_was_refused_for_its_keys() {
    let mem = Arc::new(Mem::default());
    mem.put("f.yaml", &flag_file(1));
    mem.put("sets/s.yaml", SET);
    let mut rig = rig_at(&mem, "sets/");
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "good");
    mem.put(
        "sets/s.yaml",
        &SET.replace("[reload-key]", "[reload-key, reload-key]"),
    );
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, None, "bad keys");
    mem.put("sets/s.yaml", SET);
    *mem.vanished.lock().unwrap() = Some(("sets/s.yaml", false));
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(value(&rig, "f").await, Some(1), "gone");
}

/// A flag set file that cannot be read after a version refused for its API keys alone keeps the claims of that
/// version, so the old keys do not serve again: semaphore keeps the claims through an unanswered read
/// (`Reason.Transient`).
#[tokio::test]
async fn a_set_file_that_cannot_be_read_after_it_was_refused_for_its_keys() {
    let rows = [
        ("no answer", false, None),
        // a refused listed file loses its claims, so the last good version serves
        ("denied", true, Some(1)),
    ];
    for (name, denied, unread) in rows {
        let mem = Arc::new(Mem::default());
        mem.put("f.yaml", &flag_file(1));
        mem.put("sets/s.yaml", SET);
        let mut rig = rig_at(&mem, "sets/");
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{name}: good");
        mem.put(
            "sets/s.yaml",
            &SET.replace("[reload-key]", "[reload-key, reload-key]"),
        );
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "{name}: bad keys");
        mem.put("sets/s.yaml", SET);
        if denied {
            *mem.denied.lock().unwrap() = Some("sets/s.yaml");
        } else {
            mem.down.lock().unwrap().insert("sets/s.yaml".to_owned());
        }
        for pass in ["first", "second"] {
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, unread, "{name}: {pass}");
        }
        *mem.denied.lock().unwrap() = None;
        mem.down.lock().unwrap().clear();
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{name}: read again");
    }
}

/// Claims that were given up do not come back with a read that gets no answer: after a version refused for its API keys
/// and then one that is empty, not found or denied, the last good version goes on serving through a store error
/// (semaphore `onUnreadable`, `assignClaims`). The refused version listed again is read and refused again.
#[tokio::test]
async fn claims_that_were_given_up_stay_given_up() {
    // the read between: empty (`Some(true)`), not found (`Some(false)`) or denied (`None`)
    let rows = [
        ("empty", Some(true)),
        ("not found", Some(false)),
        ("denied", None),
    ];
    for (name, between) in rows {
        let mem = Arc::new(Mem::default());
        mem.put("f.yaml", &flag_file(1));
        mem.put("sets/s.yaml", SET);
        let mut rig = rig_at(&mem, "sets/");
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{name}: good");
        mem.put(
            "sets/s.yaml",
            &SET.replace("[reload-key]", "[reload-key, reload-key]"),
        );
        let refused = mem.files.lock().unwrap().get("sets/s.yaml").cloned();
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "{name}: bad keys");
        mem.put("sets/s.yaml", SET);
        match between {
            Some(empty) => *mem.vanished.lock().unwrap() = Some(("sets/s.yaml", empty)),
            None => *mem.denied.lock().unwrap() = Some("sets/s.yaml"),
        }
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "{name}: given up");
        *mem.vanished.lock().unwrap() = None;
        *mem.denied.lock().unwrap() = None;
        mem.down.lock().unwrap().insert("sets/s.yaml".to_owned());
        for pass in ["first", "second"] {
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{name}: {pass} error");
        }
        mem.down.lock().unwrap().clear();
        mem.files
            .lock()
            .unwrap()
            .extend(refused.map(|file| ("sets/s.yaml".to_owned(), file)));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "{name}: refused again");
    }
}
