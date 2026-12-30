//! The `config` object of `GET /info` against the objects the Go relay served in the same states
//! (`fixtures/info_config`), and the counters behind it.

#![cfg(test)]
use semaffore_testhelpers::write_file;

#[path = "common/schema.rs"]
pub mod schema;

use schema::assert_matches;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, Elapsed, Limit, Limited, Loader, LoaderConfig, Object,
    ObjectInfo, PollSettings, Registry, RequestLimit, Schedule, SegmentSetup, SetSource, Source,
    SourceError, Spread, Status, Store, SystemTicker, Trace, Waiter, run_lanes,
};
use semaffore_eval::Clock;
use semaffore_file::FileSource;
use semaffore_http::{AppState, Settings, ops_router, router};
use semaffore_http::{DEFAULT_DRAIN, ListenLimits, serve_any};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::MemoryStore;
use semaffore_testhelpers::Steps;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::read_json;
use semaffore_testhelpers::test_timeout;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

const FLAG_A: &str = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n";
const FLAG_B: &str = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n";
const OTHER: &str = "other:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: b}\n";

/// The clock of the request limit, which stands still: no request is ever given back.
struct Frozen;

impl Elapsed for Frozen {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// A clock that moves one second at every read.
#[derive(Default)]
struct Stepping(AtomicI64);

impl Clock for Stepping {
    fn now(&self) -> Timestamp {
        let second = self
            .0
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1_700_000_000);
        Timestamp::from_second(second).unwrap()
    }
}

/// A directory source whose listing the test can make fail.
struct Steered {
    files: FileSource,
    deny: Arc<AtomicBool>,
}

impl Source for Steered {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        if self.deny.load(Ordering::SeqCst) {
            return Box::pin(async { Err(SourceError::failed("denied")) });
        }
        self.files.list(prefix)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.files.read(key)
    }
}

fn set_file(name: &str, key: &str, flags: &str) -> String {
    let secret = String::from_utf8(STANDARD.decode(key).unwrap()).unwrap();
    format!("name: {name}\napiKeys: [{secret}]\nflags:\n  - {flags}\n")
}

struct Relay {
    dir: tempfile::TempDir,
    status: Arc<Status>,
    deny: Arc<AtomicBool>,
    schedule: Arc<ManualWaiter>,
    base: String,
    api: String,
    registry: Arc<Registry>,
    lanes: u64,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    _served: oneshot::Sender<()>,
    _answered: oneshot::Sender<()>,
}

/// The limits of a listener, the read ones scaled: `ThreadSanitizer` stops the whole process, the client included,
/// while it symbolizes its first report, and a limit that passed meanwhile closes a connection unanswered.
fn limits() -> ListenLimits {
    let limits = ListenLimits::ops(false, DEFAULT_DRAIN);
    ListenLimits {
        read_header: test_timeout(),
        read: test_timeout(),
        ..limits
    }
}

/// Serve the main port of `state`; its base URL, and what ends it when dropped.
async fn listen(state: AppState) -> (String, oneshot::Sender<()>) {
    let main = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = format!("http://{}", main.local_addr().unwrap());
    let (answered, closed) = oneshot::channel::<()>();
    tokio::spawn(serve_any(main, router(state), None, limits(), async move {
        let _ = closed.await;
    }));
    (api, answered)
}

/// [`listen`] for the ops port.
async fn listen_ops(state: AppState) -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (served, ended) = oneshot::channel::<()>();
    tokio::spawn(serve_any(
        listener,
        ops_router(state),
        None,
        limits(),
        async move {
            let _ = ended.await;
        },
    ));
    (base, served)
}

struct Setup {
    /// The segments file `seg.yaml` of the flag set `s`, when it has one from the start.
    segments: Option<String>,
    two: bool,
    limit: Option<u32>,
    admin: Vec<ApiKey>,
}

/// Segments with no store: static segments alone are served.
fn no_stores() -> SegmentSetup {
    SegmentSetup {
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::default(),
    }
}

impl Relay {
    async fn start(setup: Setup) -> Self {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "f.yaml", FLAG_A);
        let key = STANDARD.encode("key-one");
        let mut set = set_file("s", &key, "{key: f.yaml}");
        if let Some(segments) = &setup.segments {
            write_file(dir.path(), "seg.yaml", segments);
            set = format!("{set}segments: [{{key: seg.yaml}}]\n");
        }
        write_file(dir.path(), "flagsets/s.yaml", &set);
        let mut set_sources = vec![source("control", "flagsets/")];
        if setup.two {
            write_file(dir.path(), "g.yaml", OTHER);
            let key = STANDARD.encode("key-two");
            let text = set_file("t", &key, "{connection: second, key: g.yaml}");
            write_file(dir.path(), "more/t.yaml", &text);
            set_sources.push(source("second", "more/"));
        }
        let deny = Arc::new(AtomicBool::new(false));
        let status = Arc::new(Status::new());
        let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
        for name in ["control", "second"] {
            let files = Steered {
                files: FileSource::new(dir.path().to_path_buf()),
                deny: Arc::clone(&deny),
            };
            match setup.limit.filter(|_| name == "control") {
                Some(limit) => {
                    let counted = Arc::new(Limit::new(limit, Arc::new(Frozen)));
                    let limited = Limited::behind(files, Arc::clone(&counted));
                    status.set_request_limits(vec![RequestLimit {
                        connection: name.to_owned(),
                        max_per_second: limit,
                        limit: counted,
                    }]);
                    sources.insert(name.to_owned(), Arc::new(limited));
                }
                None => {
                    sources.insert(name.to_owned(), Arc::new(files));
                }
            }
        }
        let registry = Arc::new(Registry::guarded(setup.admin, Arc::clone(&status)));
        let clock = Arc::new(Stepping::default());
        let lanes = u64::try_from(set_sources.len()).unwrap();
        let config = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources,
            default_set: None,
        };
        let loader = Loader::new(config, sources, Arc::clone(&registry), Arc::clone(&status))
            .with_clock(Arc::<Stepping>::clone(&clock))
            .with_refused_span_headers(&["x-team".to_owned()])
            .with_segments(no_stores());
        let schedule = Arc::new(ManualWaiter::new());
        let (stop, stopped) = watch::channel(false);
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
        let state = AppState {
            registry: Arc::clone(&registry),
            status: Arc::clone(&status),
            clock,
            settings: Arc::new(Settings::default()),
        };
        let (api, answered) = listen(state.clone()).await;
        let (base, served) = listen_ops(state).await;
        let relay = Self {
            dir,
            status,
            deny,
            schedule,
            base,
            api,
            registry,
            lanes,
            stop,
            task,
            _served: served,
            _answered: answered,
        };
        relay.passed(lanes).await;
        relay
    }

    async fn passed(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the pass did not end");
    }

    /// One pass of every lane after a change.
    async fn pass(&self) {
        // two rounds: a tick may release a lane that already passed in this round
        for _ in 0..2 {
            for _ in 0..self.lanes {
                let next = self.status.passes().saturating_add(1);
                self.schedule.tick();
                self.passed(next).await;
            }
        }
    }

    async fn config(&self) -> Value {
        let response = reqwest::get(format!("{}/info", self.base)).await.unwrap();
        // every state that the tests of this file reach is one the document has to describe
        let answer = read_json::<Value>(response).await.unwrap();
        assert_matches("Info", &answer);
        answer["config"].clone()
    }

    /// The status of an evaluation of the flag `on` asked with `key`.
    async fn status_of(&self, key: &str) -> u16 {
        reqwest::Client::new()
            .post(format!("{}/ofrep/v1/evaluate/flags/on", self.api))
            .bearer_auth(key)
            .header("content-type", "application/json")
            .body(r#"{"context":{"targetingKey":"u"}}"#)
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    async fn stop(self) {
        self.stop.send(true).unwrap();
        tokio::time::timeout(test_timeout(), self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

fn source(connection: &str, prefix: &str) -> SetSource {
    SetSource {
        connection: connection.to_owned(),
        prefix: prefix.to_owned(),
    }
}

/// Replace what differs by run (times, pass counts) and by relay (the checksum of the content, the checksum and size
/// of the document semaphore makes of a flag set file, the wording of a reason) with its type, when it has that type.
fn comparable(value: &mut Value) {
    match value {
        Value::Object(map) => {
            // additions of this relay, which semaphore does not write (`semaffore-http/tests/info_sources.rs`):
            // `flagSources.sources`, and the `file` of a flag set (the one map with `apiKeys`)
            if map.contains_key("contentChecksum") {
                map.remove("sources");
            }
            if map.contains_key("apiKeys") {
                map.remove("file");
            }
            let set_document = map.get("kind").is_some_and(|kind| kind == "flagSets");
            for (key, child) in map.iter_mut() {
                let varies = match key.as_str() {
                    "lastPass"
                    | "lastConfirmed"
                    | "lastSuccessfulReload"
                    | "at"
                    | "lastErrorAt" => {
                        let text = child.as_str().unwrap();
                        assert!(
                            text.ends_with('Z') && text.parse::<Timestamp>().is_ok(),
                            "{text}"
                        );
                        true
                    }
                    "ageSeconds" | "passes" | "passesSeen" => child.is_number(),
                    "contentChecksum" | "reason" => child.is_string(),
                    "checksum" | "checksumHeld" | "checksumListed" | "size" => set_document,
                    _ => false,
                };
                if varies {
                    *child = Value::from(if child.is_string() { "text" } else { "number" });
                } else {
                    comparable(child);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(comparable),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[track_caller]
fn assert_as_semaphore(state: &str, got: &Value, fixture: &str) {
    let mut got = got.clone();
    let mut want: Value = serde_json::from_str(fixture).unwrap();
    comparable(&mut got);
    comparable(&mut want);
    assert_eq!(got, want, "{state}");
}

fn time(config: &Value, group: &str, field: &str) -> Timestamp {
    config[group][field].as_str().unwrap().parse().unwrap()
}

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/info_config/", $name, ".json"))
    };
}

/// A recording holds its times to milliseconds (`short_fractions` of the recorder): nine digits in a row read as an
/// identity or account number to a push scanner.
#[rstest]
#[case::fresh(fixture!("fresh"))]
#[case::changed(fixture!("changed"))]
#[case::invalid(fixture!("invalid"))]
#[case::invalid_set(fixture!("invalid_set"))]
#[case::limit(fixture!("limit"))]
#[case::removed_set(fixture!("removed_set"))]
#[case::repaired(fixture!("repaired"))]
#[case::sighup(fixture!("sighup"))]
#[case::two(fixture!("two"))]
fn a_recording_holds_no_long_digit_run(#[case] fixture: &str) {
    // a word of digits alone, the zone letter of a time left out; a hex checksum holds letters
    let longest = fixture
        .split(|c: char| !c.is_ascii_alphanumeric())
        .map(|word| word.trim_end_matches('Z'))
        .filter(|word| word.bytes().all(|byte| byte.is_ascii_digit()))
        .map(str::len)
        .max();
    assert!(longest < Some(9), "{longest:?}");
}

/// A state: its name, the file that leads to it with its new text (none: removed), and the Go object.
type Step<'a> = (&'a str, Option<(&'a str, Option<&'a str>)>, &'a str);

#[tokio::test]
async fn info_config_is_semaphores_through_the_life_of_a_flag_file() {
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    let flags = "f.yaml";
    let set = "flagsets/s.yaml";
    let secret = STANDARD.encode("key-one");
    let good_set = set_file("s", &secret, "{key: f.yaml}");
    let steps: [Step<'_>; 7] = [
        ("fresh", None, fixture!("fresh")),
        ("changed", Some((flags, Some(FLAG_B))), fixture!("changed")),
        (
            "invalid",
            Some((flags, Some("on: [unclosed\n"))),
            fixture!("invalid"),
        ),
        (
            "repaired",
            Some((flags, Some(FLAG_A))),
            fixture!("repaired"),
        ),
        ("sighup", Some((set, Some(&good_set))), fixture!("sighup")),
        (
            "invalid_set",
            Some((set, Some("name: [\n"))),
            fixture!("invalid_set"),
        ),
        ("removed_set", Some((set, None)), fixture!("removed_set")),
    ];
    let mut confirmed = Timestamp::UNIX_EPOCH;
    let mut reloaded = Timestamp::UNIX_EPOCH;
    for (state, change, want) in steps {
        match change {
            Some((key, Some(text))) => write_file(relay.dir.path(), key, text),
            Some((key, None)) => std::fs::remove_file(relay.dir.path().join(key)).unwrap(),
            None => {}
        }
        if state != "fresh" {
            relay.pass().await;
        }
        let got = relay.config().await;
        assert_as_semaphore(state, &got, want);
        let last = time(&got, "staleness", "lastConfirmed");
        assert!(last >= confirmed, "{state}: lastConfirmed went back");
        confirmed = last;
        let last = time(&got, "staleness", "lastSuccessfulReload");
        assert!(last >= reloaded, "{state}: lastSuccessfulReload went back");
        reloaded = last;
    }
    relay.stop().await;
}

#[tokio::test]
async fn info_config_shows_a_request_limit_and_two_sources_as_semaphore_does() {
    let cases = [
        ("limit", false, Some(50), fixture!("limit")),
        ("two", true, None, fixture!("two")),
    ];
    for (state, two, limit, want) in cases {
        let relay = Relay::start(Setup {
            segments: None,
            two,
            limit,
            admin: Vec::new(),
        })
        .await;
        assert_as_semaphore(state, &relay.config().await, want);
        relay.stop().await;
    }
}

#[tokio::test]
async fn a_listing_that_fails_is_counted_and_told_until_one_works() {
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    let before = relay.config().await;
    relay.deny.store(true, Ordering::SeqCst);
    relay.pass().await;
    let failed = relay.config().await;
    let sources = &failed["flagSources"];
    assert_eq!(sources["failures"], 2);
    assert_eq!(sources["passes"], 1);
    assert_eq!(sources["lastPass"], before["flagSources"]["lastPass"]);
    assert_eq!(
        sources["lastError"],
        "polling: pass failed: cannot list control/flagsets/: unavailable"
    );
    assert!(sources["lastErrorAt"].is_string());
    assert_eq!(
        sources["incompleteSources"][0]["source"],
        "control/flagsets/"
    );
    assert_eq!(sources["incompleteSources"][0]["reason"], "unavailable");
    assert_eq!(failed["generation"], before["generation"]);
    relay.deny.store(false, Ordering::SeqCst);
    relay.pass().await;
    let again = relay.config().await;
    for field in ["lastError", "lastErrorAt", "incompleteSources"] {
        assert_eq!(again["flagSources"].get(field), None, "{field}");
    }
    assert_eq!(again["flagSources"]["passes"], 3);
    relay.stop().await;
}

#[tokio::test]
async fn refused_requests_and_cache_saves_are_counted() {
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: Some(4),
        admin: Vec::new(),
    })
    .await;
    relay.pass().await;
    let limited = relay.config().await;
    assert_eq!(limited["requestLimits"][0]["maxPerSecond"], 4);
    assert!(limited["requestLimits"][0]["refused"].as_u64().unwrap() > 0);
    assert!(limited["flagSources"]["failures"].as_u64().unwrap() > 0);
    assert_eq!(limited["generation"], 1);

    relay.status.cache_in_use();
    relay.status.saved(true);
    relay.status.saved(false);
    let want = serde_json::json!({
        "lastSaveError": "save failed", "saves": 1, "saveErrors": 1, "keptFlags": 0, "enabled": true
    });
    assert_eq!(relay.config().await["state"], want);
    relay.stop().await;
}

#[tokio::test]
async fn an_admin_key_collision_is_told_on_the_flag_set_as_semaphore_tells_it() {
    let secret = STANDARD.decode(STANDARD.encode("key-one")).unwrap();
    let admin = ApiKey::from(String::from_utf8(secret).unwrap());
    let relay = Relay::start(Setup {
        segments: None,
        two: true,
        limit: None,
        admin: vec![admin],
    })
    .await;
    let other = serde_json::json!({
        "name": "t", "file": "second/more/t.yaml", "state": "ready", "problems": [], "flags": 1, "apiKeys": 1, "rejected": 0
    });
    let collided = serde_json::json!([
        {
            "name": "s", "file": "control/flagsets/s.yaml", "state": "degraded", "problems": [{"code": "admin-key-collision"}],
            "flags": 1, "apiKeys": 0, "rejected": 0
        },
        other,
    ]);
    let got = relay.config().await;
    assert_eq!(got["disabledAdminKeys"], 1, "collision");
    assert_eq!(got["flagSets"], collided, "collision");

    // the admin key is rotated away
    relay.registry.set_admin_keys(Vec::new());
    let clear = serde_json::json!([
        {"name": "s", "file": "control/flagsets/s.yaml", "state": "ready", "problems": [], "flags": 1, "apiKeys": 1, "rejected": 0},
        other,
    ]);
    let got = relay.config().await;
    assert_eq!(got["disabledAdminKeys"], 0, "rotated");
    assert_eq!(got["flagSets"], clear, "rotated");
    relay.stop().await;
}

/// The checksums and sizes `/info` shows: the content checksum, then each object by its kind.
fn sums(config: &Value) -> (Value, BTreeMap<String, [Value; 4]>) {
    let held = config["objects"].as_array().unwrap();
    let objects = config["flagSources"]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|object| {
            let state = held.iter().find(|o| o["name"] == object["name"]).unwrap();
            let shown = [
                object["checksum"].clone(),
                object["size"].clone(),
                state["checksumHeld"].clone(),
                state["checksumListed"].clone(),
            ];
            (object["kind"].as_str().unwrap().to_owned(), shown)
        })
        .collect();
    (config["flagSources"]["contentChecksum"].clone(), objects)
}

fn decoded(key: &str) -> String {
    String::from_utf8(STANDARD.decode(key).unwrap()).unwrap()
}

// The first API key of the set, base64.
const FIRST: &str = "a2V5LW9uZQ==";
// The key the set is rotated to, longer than the first, base64.
const ROTATED: &str = "a2V5LXJvdGF0ZWQtbG9uZ2Vy";

struct Rotation {
    name: &'static str,
    /// The API key of the flag set file after the change, in base64.
    key: &'static str,
    flags: &'static str,
    /// The kinds of the objects whose checksums change.
    changed: &'static [&'static str],
    /// The answer to the first key after the change.
    first_key: u16,
}
async fn change_and_compare(relay: &Relay, case: &Rotation) {
    let before = relay.config().await;
    assert_eq!(relay.status_of(&decoded(FIRST)).await, 200, "{}", case.name);
    write_file(relay.dir.path(), "f.yaml", case.flags);
    write_file(
        relay.dir.path(),
        "flagsets/s.yaml",
        &set_file("s", case.key, "{key: f.yaml}"),
    );
    relay.pass().await;
    let after = relay.config().await;
    let ((content, objects), (new_content, new_objects)) = (sums(&before), sums(&after));
    assert_eq!(
        content != new_content,
        !case.changed.is_empty(),
        "{}: contentChecksum",
        case.name
    );
    let changed: Vec<&str> = objects
        .iter()
        .filter(|(kind, shown)| new_objects.get(*kind) != Some(*shown))
        .map(|(kind, _)| kind.as_str())
        .collect();
    assert_eq!(changed, case.changed, "{}: objects", case.name);
    assert_eq!(
        after["generation"].as_u64(),
        before["generation"].as_u64().map(|n| n.saturating_add(1)),
        "{}: generation",
        case.name
    );
    assert_eq!(
        relay.status_of(&decoded(case.key)).await,
        200,
        "{}: the key of the file",
        case.name
    );
    assert_eq!(
        relay.status_of(&decoded(FIRST)).await,
        case.first_key,
        "{}: the first key",
        case.name
    );
}

/// Nothing `/info` shows comes from an API key; a change of a key still takes effect and is a new generation.
#[tokio::test]
async fn info_checksums_take_nothing_from_the_api_keys() {
    let cases = [
        Rotation {
            name: "only the key changes, to one of another length",
            key: ROTATED,
            flags: FLAG_A,
            changed: &[],
            first_key: 401,
        },
        Rotation {
            name: "only a flag value changes",
            key: FIRST,
            flags: FLAG_B,
            changed: &["flags"],
            first_key: 200,
        },
    ];
    for case in cases {
        let relay = Relay::start(Setup {
            segments: None,
            two: false,
            limit: None,
            admin: Vec::new(),
        })
        .await;
        change_and_compare(&relay, &case).await;
        relay.stop().await;
    }
}

#[tokio::test]
async fn the_reason_of_a_repeated_api_key_holds_no_hash_of_it() {
    // not a subscriber of this thread only: another test can then leave the line of the problem disabled
    let logged = capture_logs();
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    // the first API key
    let key = decoded("a2V5LW9uZQ==");
    write_file(
        relay.dir.path(),
        "flagsets/s.yaml",
        &format!("name: s\napiKeys: [{key}, {key}]\nflags:\n  - {{key: f.yaml}}\n"),
    );
    // a problem is told when a second complete pass finds it
    relay.pass().await;
    relay.pass().await;
    let config = relay.config().await;
    relay.stop().await;
    let info = config.to_string();
    let log = logged.text();
    assert_eq!(
        config["flagSources"]["invalid"][0]["reason"],
        "flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: duplicate of \
         documents[0].flagSets[0].apiKeys[0]"
    );
    assert!(log.contains("duplicate of"), "{log}");
    let digest = Sha256::digest(key.as_bytes());
    let start = digest.first_chunk().copied().map(u32::from_be_bytes);
    let hash = format!("{:08x}", start.unwrap());
    for (place, text) in [("/info", info), ("the log", log)] {
        assert!(!text.contains(&hash), "{place}: a hash of the key");
        assert!(!text.contains(&key), "{place}: the key");
    }
}

// semaphore run with `refusedHeaders: [x-team]`: a flag that asks for one is not served, its flag set and `/readyz` say
// `degraded`, the flag is counted as rejected and no load is
#[tokio::test]
async fn a_flag_that_asks_for_a_refused_header_is_rejected_as_semaphore_says_it() {
    const ASKS: &str = "asks:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n  \
                        spanAttributes: {requestHeaders: [x-team]}\n";
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    let states = [
        (format!("{FLAG_A}{ASKS}"), "degraded", "degraded", 1),
        (FLAG_A.to_owned(), "serving", "ready", 0),
    ];
    for (file, readiness, set_state, rejected) in states {
        write_file(relay.dir.path(), "f.yaml", &file);
        relay.pass().await;
        let ready = reqwest::get(format!("{}/readyz", relay.base))
            .await
            .unwrap();
        let ready = read_json::<Value>(ready).await.unwrap();
        assert_eq!(ready["state"], readiness);
        let config = relay.config().await;
        let set = &config["flagSets"][0];
        assert_eq!(
            (&set["state"], &set["flags"], &set["rejected"]),
            (
                &Value::from(set_state),
                &Value::from(1),
                &Value::from(rejected)
            ),
        );
        let object = config["objects"]
            .as_array()
            .unwrap()
            .iter()
            .find(|object| object["kind"] == "flags")
            .unwrap();
        assert_eq!(
            (
                &object["flags"],
                &object["rejected"],
                &config["flagSources"]["flags"]
            ),
            (
                &Value::from(1),
                &Value::from(rejected),
                &Value::from(1 + rejected)
            ),
        );
        assert_eq!(config["reloads"]["rejected"], 0);
        assert_eq!(config.get("lastRejected"), None);
    }
    relay.stop().await;
}

/// `lastReload` is the latest event, not the latest stamp: a clock that moved back between a reload that changed
/// nothing and a change that was applied does not bring the older one back.
#[tokio::test(flavor = "multi_thread")]
async fn last_reload_is_the_latest_event_when_the_clock_moves_back() {
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    // later than every stamp of the clock of the loader
    let late = Timestamp::from_second(4_000_000_000).unwrap();
    relay.status.count_ignored_reload(late);
    write_file(relay.dir.path(), "f.yaml", FLAG_B);
    relay.pass().await;
    assert_eq!(relay.config().await["lastReload"]["outcome"], "applied");
}

#[tokio::test]
async fn a_rejected_reload_is_told_by_the_order_of_events_when_the_clock_moves_back() {
    #[derive(Clone, Copy)]
    enum Event {
        Ignored(i64),
        Rejected(i64),
        Applied,
    }
    struct Case {
        name: &'static str,
        events: &'static [Event],
        /// The outcome of `lastReload`, and of `lastRejected` (empty when there is none).
        want: (&'static str, &'static str),
    }
    // the stamps are later than every one of the clock of the loader, so those given after them step back
    let cases = [
        Case {
            name: "a rejection after an ignored round with a later stamp",
            events: &[
                Event::Ignored(4_000_000_001),
                Event::Rejected(4_000_000_000),
            ],
            want: ("rejected", "rejected"),
        },
        Case {
            name: "a rejection stamped before the round that applied",
            events: &[Event::Rejected(1)],
            want: ("rejected", "rejected"),
        },
        Case {
            name: "a round applied after a rejection with a later stamp",
            events: &[Event::Rejected(4_000_000_000), Event::Applied],
            want: ("applied", ""),
        },
        Case {
            name: "an ignored round after a rejection with a later stamp",
            events: &[Event::Rejected(4_000_000_000), Event::Ignored(1)],
            want: ("ignored", "rejected"),
        },
    ];
    for case in cases {
        let relay = Relay::start(Setup {
            segments: None,
            two: false,
            limit: None,
            admin: Vec::new(),
        })
        .await;
        for event in case.events {
            match *event {
                Event::Ignored(at) => relay
                    .status
                    .count_ignored_reload(Timestamp::from_second(at).unwrap()),
                Event::Rejected(at) => relay
                    .status
                    .count_rejected_reload(Timestamp::from_second(at).unwrap()),
                Event::Applied => {
                    write_file(relay.dir.path(), "f.yaml", FLAG_B);
                    relay.pass().await;
                }
            }
        }
        let config = relay.config().await;
        let outcome = |field: &str| config[field]["outcome"].as_str().unwrap_or_default();
        let got = (outcome("lastReload"), outcome("lastRejected"));
        assert_eq!(got, case.want, "{}", case.name);
        relay.stop().await;
    }
}

/// `segmentBindings` of a relay with one snapshot segment in each segments file: `x.yaml` (3 members), `y.yaml` (2).
/// `sets` gives each flag set file and the segments files it names; the files of `flagsets/` and `more/` are two
/// places.
async fn bindings_of(sets: &[(&str, &[&str])]) -> Value {
    config_of(sets, &[("x.yaml", "a"), ("y.yaml", "b")]).await["segmentBindings"].clone()
}

/// The `config` of `/info` of that relay, with each file of `files` defining one snapshot segment of the given name,
/// whose set has the key of the file name's letter.
async fn config_of(sets: &[(&str, &[&str])], files: &[(&str, &str)]) -> Value {
    config_after(sets, files, "snapshot", &[]).await
}

/// [`config_of`] with the segments of `mode`, after each id of `asked` was looked up by each flag set in each segment.
async fn config_after(
    sets: &[(&str, &[&str])],
    files: &[(&str, &str)],
    mode: &str,
    asked: &[&str],
) -> Value {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "f.yaml", FLAG_A);
    for (file, segment) in files {
        let key = if *file == "x.yaml" { "a" } else { "b" };
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: {segment}, connection: v, mode: {mode}, key: {key}}}\n"
        );
        write_file(dir.path(), file, &text);
    }
    let mut set_sources = Vec::new();
    for (file, segments) in sets {
        let (place, name) = file.split_once('/').unwrap();
        let key = STANDARD.encode(format!("key-{name}"));
        let named: Vec<String> = segments
            .iter()
            .map(|key| format!("{{connection: control, key: {key}}}"))
            .collect();
        let text = format!(
            "{}segments: [{}]\n",
            set_file(name, &key, "{connection: control, key: f.yaml}"),
            named.join(", ")
        );
        write_file(dir.path(), &format!("{file}.yaml"), &text);
        if !set_sources
            .iter()
            .any(|(found, _): &(&str, SetSource)| *found == place)
        {
            set_sources.push((place, source(place, &format!("{place}/"))));
        }
    }
    let store = Arc::new(MemoryStore::new());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    store.put_set("a", &["1", "2", "3"]);
    store.put_set("b", &["1", "2"]);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::default(),
    };
    let sources: BTreeMap<String, Arc<dyn Source>> = ["control", "flagsets", "more"]
        .into_iter()
        .map(|name| {
            let files: Arc<dyn Source> = Arc::new(FileSource::new(dir.path().to_path_buf()));
            (name.to_owned(), files)
        })
        .collect();
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: set_sources.into_iter().map(|(_, source)| source).collect(),
        default_set: None,
    };
    let lanes = u64::try_from(config.set_sources.len()).unwrap();
    let loader = Loader::new(config, sources, Arc::clone(&registry), Arc::clone(&status))
        .with_segments(setup);
    let (_stop, stopped) = watch::channel(false);
    // each place has a loader of its own under the lanes, so each parses its own document of one file
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) =
        (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new()));
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits,
        spread: Spread::new(7),
    };
    tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
    let mut seen = status.subscribe();
    let passed = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= lanes))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(passed, "the pass did not end");
    for set in registry.load().sets() {
        let segments = &set.segments.as_ref().unwrap().0;
        segments.refresh().await;
        for (_, name) in files {
            for id in asked {
                segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
            }
        }
    }
    config_over_http(registry, status).await
}

/// The `config` of `/info`, asked over HTTP of an ops listener on what was loaded.
async fn config_over_http(registry: Arc<Registry>, status: Arc<Status>) -> Value {
    let state = AppState {
        registry,
        status,
        clock: Arc::new(Stepping::default()),
        settings: Arc::new(Settings::default()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (_served, ended) = oneshot::channel::<()>();
    tokio::spawn(serve_any(
        listener,
        ops_router(state),
        None,
        limits(),
        async move {
            let _ = ended.await;
        },
    ));
    let response = reqwest::get(format!("{base}/info")).await.unwrap();
    let answer = read_json::<Value>(response).await.unwrap();
    assert_matches("Info", &answer);
    answer["config"].clone()
}

// Go keeps one binding for each segments object (connection, key and content of the file) and connection
// (`flagdata.objectName`, `segmentruntime.Bindings`), however many flag sets and places name it
#[tokio::test]
async fn a_segments_file_is_one_binding_however_many_flag_sets_and_places_name_it() {
    struct Case {
        name: &'static str,
        sets: &'static [(&'static str, &'static [&'static str])],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "two places name one file",
            sets: &[("flagsets/s", &["x.yaml"]), ("more/t", &["x.yaml"])],
            want: r#"{"live":1,"snapshots":[{"connection":"v","loaded":1,"stale":0,"missing":0,"neverLoaded":0,"members":3}]}"#,
        },
        Case {
            name: "one set names a file of another and a file more",
            sets: &[
                ("flagsets/s", &["x.yaml"]),
                ("flagsets/t", &["x.yaml", "y.yaml"]),
            ],
            want: r#"{"live":2,"snapshots":[{"connection":"v","loaded":2,"stale":0,"missing":0,"neverLoaded":0,"members":5}]}"#,
        },
    ];
    for case in cases {
        let want: Value = serde_json::from_str(case.want).unwrap();
        let mut got = bindings_of(case.sets).await;
        // `heldMembers` is this relay's own (semaphore has no such key): a set that flag sets share counts once
        let held = got.as_object_mut().unwrap().remove("heldMembers");
        assert_eq!(
            held.as_ref(),
            Some(&want["snapshots"][0]["members"]),
            "{}",
            case.name
        );
        assert_eq!(got, want, "{}", case.name);
    }
}

// `entries` of each lookup segment is this relay's own on `/info` (semaphore keeps the number as
// `SegmentLookupState.Entries`): a cache that flag sets share is told once, by connection and name
#[tokio::test]
async fn info_tells_the_entries_of_each_lookup_cache() {
    struct Case {
        name: &'static str,
        /// The segment that `y.yaml` defines; `x.yaml` defines `a`.
        second: &'static str,
        asked: &'static [&'static str],
        want: &'static [(&'static str, u64)],
    }
    let cases = [
        Case {
            name: "nothing asked",
            second: "b",
            asked: &[],
            want: &[("a", 0), ("b", 0)],
        },
        Case {
            name: "two distinct ids, one of them twice",
            second: "b",
            asked: &["1", "2", "1"],
            want: &[("a", 2), ("b", 2)],
        },
        Case {
            name: "a later definition of a name is not loaded and not listed",
            second: "a",
            asked: &["1"],
            want: &[("a", 1)],
        },
    ];
    for case in cases {
        // `s` lists `x.yaml` alone and `t` both files: the cache of `x.yaml` is one for the two of them
        let config = config_after(
            &[
                ("flagsets/s", &["x.yaml"]),
                ("flagsets/t", &["x.yaml", "y.yaml"]),
            ],
            &[("y.yaml", case.second), ("x.yaml", "a")],
            "lookup",
            case.asked,
        )
        .await;
        let want: Vec<Value> = case
            .want
            .iter()
            .map(|(name, entries)| {
                // neither definition writes a `breaker`: the defaults are in force
                serde_json::json!({
                    "connection": "v", "name": name, "entries": entries,
                    "breaker": {"enabled": true, "failures": 5, "cooldown": "10s"},
                })
            })
            .collect();
        assert_eq!(
            config["segmentBindings"]["lookups"],
            Value::Array(want),
            "{}",
            case.name
        );
    }
}

// the first definition of a name stands; the later one is told in the log and on `/info`, by names and files alone
#[tokio::test]
async fn a_segment_name_defined_twice_is_told() {
    let logs = capture_logs();
    let config = config_of(
        &[("flagsets/s", &["y.yaml", "x.yaml"])],
        &[("x.yaml", "beta"), ("y.yaml", "beta")],
    )
    .await;
    let segments = &config["flagSets"][0]["segments"];
    let want = serde_json::json!({
        "conflicts": [{"name": "beta", "kept": "control/y.yaml", "skipped": "control/x.yaml"}],
        "conflictCount": 1,
        "dynamic": 1,
    });
    let got = serde_json::json!({
        "conflicts": segments["conflicts"],
        "conflictCount": segments["conflictCount"],
        "dynamic": segments["dynamic"],
    });
    assert_eq!(got, want);
    assert_eq!(
        config["segmentBindings"]["heldMembers"], 2,
        "the set of y.yaml"
    );
    let told = logs.text();
    assert_eq!(
        told.matches("a segment name is defined twice").count(),
        1,
        "{told}"
    );
    // the attributes of semaphore's line
    let named =
        r#"segment=beta kept=control/y.yaml skipped=control/x.yaml flagSetCount=1 flagSets=["s"]"#;
    assert!(told.contains(named), "{told}");
}

fn segments_with(name: &str, member: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: {name}, members: [{member}]}}\n"
    )
}

// a name that a file starts or stops defining on a reload: list order decides, and each change is told once
#[tokio::test]
async fn a_reload_takes_the_first_definition_and_tells_a_conflict_once() {
    let logs = capture_logs();
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "f.yaml", FLAG_A);
    write_file(dir.path(), "x.yaml", &segments_with("other", "a"));
    write_file(dir.path(), "y.yaml", &segments_with("beta", "b"));
    let text = format!(
        "{}segments: [{{connection: control, key: x.yaml}}, {{connection: control, key: y.yaml}}]\n",
        set_file(
            "s",
            &STANDARD.encode("key-s"),
            "{connection: control, key: f.yaml}"
        )
    );
    write_file(dir.path(), "flagsets/s.yaml", &text);
    let sources: BTreeMap<String, Arc<dyn Source>> = ["control", "flagsets"]
        .into_iter()
        .map(|name| {
            let files: Arc<dyn Source> = Arc::new(FileSource::new(dir.path().to_path_buf()));
            (name.to_owned(), files)
        })
        .collect();
    let setup = no_stores();
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![source("flagsets", "flagsets/")],
        default_set: None,
    };
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let loader = Loader::new(config, sources, Arc::clone(&registry), status).with_segments(setup);
    let mut steps = Steps::new(loader);
    // each content has a length of its own, so the file source sees every change
    for (name, file, text, skipped, lines) in [
        (
            "one definition",
            "x.yaml",
            segments_with("other", "a"),
            None,
            0,
        ),
        (
            "an earlier file starts defining the name: it takes over",
            "x.yaml",
            segments_with("beta", "aaaaa"),
            Some("control/y.yaml"),
            1,
        ),
        (
            "the skipped file changes: not told again",
            "y.yaml",
            segments_with("beta", "bbbbbbb"),
            Some("control/y.yaml"),
            1,
        ),
        (
            "the conflict is removed",
            "y.yaml",
            segments_with("another", "b"),
            None,
            1,
        ),
        (
            "a later file starts defining the name",
            "y.yaml",
            segments_with("beta", "bbbbbbbbbbb"),
            Some("control/y.yaml"),
            2,
        ),
    ] {
        write_file(dir.path(), file, &text);
        steps.pass().await;
        steps.pass().await;
        let snapshot = registry.load();
        let got: Vec<String> = snapshot
            .sets()
            .flat_map(|set| set.segments.as_ref().unwrap().0.conflicts().to_vec())
            .map(|conflict| conflict.skipped)
            .collect();
        let want: Vec<String> = skipped.into_iter().map(str::to_owned).collect();
        assert_eq!(got, want, "{name}");
        let told = logs.text();
        assert_eq!(
            told.matches("a segment name is defined twice").count(),
            lines,
            "{name}: {told}"
        );
    }
}

/// One segments file that defines `beta` once, or twice with other members.
fn beta(members: &[&str]) -> String {
    let defined: Vec<String> = members
        .iter()
        .map(|member| format!("  - {{name: beta, members: [{member}]}}\n"))
        .collect();
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{}",
        defined.concat()
    )
}

// one file that defines a name twice is served: the first definition stands, the later one is warned of once and
// listed on `/info`, at a cold start and at a reload
#[tokio::test]
async fn a_file_that_defines_a_name_twice_is_served_and_told() {
    for (start, segments) in [
        ("cold start", beta(&["u", "other"])),
        ("reload", beta(&["u"])),
    ] {
        let logs = capture_logs();
        let relay = Relay::start(Setup {
            segments: Some(segments),
            two: false,
            limit: None,
            admin: Vec::new(),
        })
        .await;
        if start == "reload" {
            write_file(relay.dir.path(), "seg.yaml", &beta(&["u", "other"]));
        }
        // more passes: the warn is not written again
        relay.pass().await;
        relay.pass().await;
        assert_eq!(relay.status_of("key-one").await, 200, "{start}");
        let segments = relay.config().await["flagSets"][0]["segments"].clone();
        let got = serde_json::json!({
            "conflicts": segments["conflicts"],
            "conflictCount": segments["conflictCount"],
            "static": segments["static"],
        });
        let want = serde_json::json!({
            "conflicts": [{"name": "beta", "kept": "control/seg.yaml", "skipped": "control/seg.yaml"}],
            "conflictCount": 1,
            "static": 1,
        });
        assert_eq!(got, want, "{start}");
        // the file counts each name once, as semaphore's object does
        let objects = relay.config().await["objects"].clone();
        let counted: Vec<&Value> = objects
            .as_array()
            .unwrap()
            .iter()
            .filter(|object| object["kind"] == "segments")
            .map(|object| &object["flags"])
            .collect();
        assert_eq!(counted, [1], "{start}: {objects}");
        let told = logs.text();
        assert_eq!(
            told.matches("a segment name is defined twice").count(),
            1,
            "{start}: {told}"
        );
        relay.stop().await;
    }
}

/// The relay's loader over the files of a folder, a step at a time.
fn steps_over(dir: &Path) -> (Steps, Arc<Registry>) {
    let sources: BTreeMap<String, Arc<dyn Source>> = ["control", "flagsets"]
        .into_iter()
        .map(|name| {
            let files: Arc<dyn Source> = Arc::new(FileSource::new(dir.to_path_buf()));
            (name.to_owned(), files)
        })
        .collect();
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![source("flagsets", "flagsets/")],
        default_set: None,
    };
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let loader = Loader::new(config, sources, Arc::clone(&registry), status);
    (Steps::new(loader.with_segments(no_stores())), registry)
}

fn listed(segments: &str) -> String {
    let flags = "{connection: control, key: f.yaml}";
    let set = set_file("s", &STANDARD.encode("key-s"), flags);
    format!("{set}{segments}")
}

// a flag set, or its `segments` list, that goes and comes back is told of its conflict again
#[tokio::test]
async fn a_conflict_of_a_flag_set_that_comes_back_is_told_again() {
    let with = listed("segments: [{connection: control, key: x.yaml}]\n");
    // each content has a length of its own, so the file source sees every change
    for (name, gone) in [
        ("the segments list", Some(listed(""))),
        ("the flag set", None),
    ] {
        let logs = capture_logs();
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "f.yaml", FLAG_A);
        write_file(dir.path(), "x.yaml", &beta(&["u", "v"]));
        write_file(dir.path(), "flagsets/s.yaml", &with);
        let (mut steps, _registry) = steps_over(dir.path());
        steps.pass().await;
        match gone {
            Some(text) => write_file(dir.path(), "flagsets/s.yaml", &text),
            None => std::fs::remove_file(dir.path().join("flagsets/s.yaml")).unwrap(),
        }
        steps.pass().await;
        steps.pass().await;
        write_file(dir.path(), "flagsets/s.yaml", &with);
        steps.pass().await;
        steps.pass().await;
        let told = logs.text();
        assert_eq!(
            told.matches("a segment name is defined twice").count(),
            2,
            "{name}: {told}"
        );
    }
}

#[tokio::test]
async fn files_under_a_prefix_define_in_the_order_of_their_keys() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "f.yaml", FLAG_A);
    write_file(dir.path(), "seg/b.yaml", &segments_with("beta", "b"));
    write_file(dir.path(), "seg/a.yaml", &segments_with("beta", "a"));
    let text = listed("segments: [{connection: control, prefix: seg/}]\n");
    write_file(dir.path(), "flagsets/s.yaml", &text);
    let (mut steps, registry) = steps_over(dir.path());
    steps.pass().await;
    let snapshot = registry.load();
    let got: Vec<(String, String)> = snapshot
        .sets()
        .flat_map(|set| set.segments.as_ref().unwrap().0.conflicts().to_vec())
        .map(|conflict| (conflict.kept, conflict.skipped))
        .collect();
    let want = (
        "control/seg/a.yaml".to_owned(),
        "control/seg/b.yaml".to_owned(),
    );
    assert_eq!(got, [want]);
}

// `/info` and the log name 20 conflicts of a flag set; the count, and one more line, say how many there are besides
#[tokio::test]
async fn the_conflicts_that_are_named_are_bounded_and_the_rest_counted() {
    let logs = capture_logs();
    let defined: Vec<String> = (10..35)
        .flat_map(|at| [format!("s{at}"), format!("s{at}")])
        .map(|name| format!("  - {{name: {name}, members: [u]}}\n"))
        .collect();
    let relay = Relay::start(Setup {
        segments: Some(format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{}",
            defined.concat()
        )),
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    relay.pass().await;
    let segments = relay.config().await["flagSets"][0]["segments"].clone();
    let named = segments["conflicts"].as_array().unwrap();
    assert_eq!(
        (named.len(), &named[19]["name"], &segments["conflictCount"]),
        (20, &serde_json::json!("s29"), &serde_json::json!(25))
    );
    let told = logs.text();
    assert_eq!(told.matches("a segment name is defined twice").count(), 20);
    assert_eq!(
        told.matches("more segment names are defined twice than are listed")
            .count(),
        1,
        "{told}"
    );
    assert!(
        told.contains("notListed=5") || told.contains("\"notListed\":5"),
        "{told}"
    );
    relay.stop().await;
}

/// Flag sets `s00`.. that each list `segments/x.yaml` and then `segments/y.yaml`.
fn listing_both(dir: &Path, count: usize) {
    for at in 0..count {
        let set = set_file(
            &format!("s{at:02}"),
            &STANDARD.encode(format!("key-{at:02}")),
            "{connection: control, key: f.yaml}",
        );
        write_file(
            dir,
            &format!("flagsets/s{at:02}.yaml"),
            &format!(
                "{set}segments: [{{connection: control, key: x.yaml}}, {{connection: control, key: y.yaml}}]\n"
            ),
        );
    }
}

// one line for a skipped definition, however many flag sets have it: it counts them and names the first five. It is
// not written again while one of them has it, and is written again when it went away and returns
#[tokio::test]
async fn a_conflict_of_many_flag_sets_is_one_line() {
    struct Case {
        name: &'static str,
        // the flag sets that have the conflict, step by step
        counts: &'static [usize],
        lines: &'static [&'static str],
    }
    const FIVE: &str = r#"flagSetCount=40 flagSets=["s00","s01","s02","s03","s04"]"#;
    const ONE: &str = r#"flagSetCount=1 flagSets=["s00"]"#;
    const TWO: &str = r#"flagSetCount=2 flagSets=["s00","s01"]"#;
    let cases = [
        Case {
            name: "more than are named",
            counts: &[40],
            lines: &[FIVE],
        },
        Case {
            name: "a flag set joins",
            counts: &[1, 2],
            lines: &[ONE],
        },
        Case {
            name: "the conflict returns",
            counts: &[2, 0, 2],
            lines: &[TWO, TWO],
        },
    ];
    for case in cases {
        let logs = capture_logs();
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "f.yaml", FLAG_A);
        write_file(dir.path(), "x.yaml", &segments_with("beta", "a"));
        write_file(dir.path(), "y.yaml", &segments_with("beta", "b"));
        let (mut steps, _registry) = steps_over(dir.path());
        let mut had = 0;
        for &count in case.counts {
            for at in count..had {
                std::fs::remove_file(dir.path().join(format!("flagsets/s{at:02}.yaml"))).unwrap();
            }
            listing_both(dir.path(), count);
            had = count;
            steps.pass().await;
            steps.pass().await;
        }
        let told = logs.text();
        let got: Vec<&str> = told
            .lines()
            .filter(|line| line.contains("a segment name is defined twice"))
            .collect();
        assert_eq!(got.len(), case.lines.len(), "{}: {told}", case.name);
        for (line, want) in got.iter().zip(case.lines) {
            let named = format!("segment=beta kept=control/x.yaml skipped=control/y.yaml {want}");
            assert!(line.ends_with(&named), "{}: {line}", case.name);
        }
    }
}

// the bound of 20 lines is over all flag sets, in the order of the names, and counts the new conflicts only
#[tokio::test]
async fn the_bound_on_the_conflict_lines_is_over_all_flag_sets() {
    let logs = capture_logs();
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "f.yaml", FLAG_A);
    let twice = |names: std::ops::Range<usize>| {
        let defined: Vec<String> = names
            .flat_map(|at| [at, at])
            .map(|at| format!("  - {{name: s{at}, members: [u]}}\n"))
            .collect();
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{}",
            defined.concat()
        )
    };
    // two flag sets, each with its own file: the second one's names are first in order
    for (set, names) in [("one", 30..45), ("two", 10..25)] {
        write_file(dir.path(), &format!("{set}.yaml"), &twice(names));
        let text = set_file(
            set,
            &STANDARD.encode(format!("key-{set}")),
            "{connection: control, key: f.yaml}",
        );
        write_file(
            dir.path(),
            &format!("flagsets/{set}.yaml"),
            &format!("{text}segments: [{{connection: control, key: {set}.yaml}}]\n"),
        );
    }
    let (mut steps, _registry) = steps_over(dir.path());
    steps.pass().await;
    steps.pass().await;
    let told = logs.text();
    let names: Vec<&str> = told
        .lines()
        .filter(|line| line.contains("a segment name is defined twice"))
        .filter_map(|line| line.split_once("segment=")?.1.split(' ').next())
        .collect();
    let want: Vec<String> = (10..25).chain(30..35).map(|at| format!("s{at}")).collect();
    assert_eq!(names, want, "{told}");
    let more: Vec<&str> = told
        .lines()
        .filter(|line| line.contains("more segment names are defined twice"))
        .collect();
    let summary = "more segment names are defined twice than are listed: the later definitions are not loaded \
                   notListed=10";
    assert!(more.len() == 1 && more[0].ends_with(summary), "{told}");
}

// a flag set whose file turned unreadable keeps its last good state: a name that an earlier file gains meanwhile
// does not take over from the file that the state was built from (semaphore: a frozen flag set keeps its catalog)
#[tokio::test]
async fn a_flag_set_that_keeps_its_last_good_state_keeps_its_definitions() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "f.yaml", FLAG_A);
    write_file(dir.path(), "x.yaml", &segments_with("other", "a"));
    write_file(dir.path(), "y.yaml", &segments_with("beta", "b"));
    let lists =
        "segments: [{connection: control, key: x.yaml}, {connection: control, key: y.yaml}]\n";
    write_file(dir.path(), "flagsets/s.yaml", &listed(lists));
    let (mut steps, registry) = steps_over(dir.path());
    steps.pass().await;
    write_file(dir.path(), "flagsets/s.yaml", "apiVersion: [\n");
    write_file(dir.path(), "x.yaml", &segments_with("beta", "aaaaa"));
    steps.pass().await;
    steps.pass().await;
    let snapshot = registry.load();
    let set = snapshot.sets().next().unwrap();
    let segments = &set.segments.as_ref().unwrap().0;
    let b = Value::String("b".to_owned());
    let got = segments
        .prefetch_traced(&[("beta", "b")], &Trace::off())
        .await;
    let member = got.state("beta", Some(&b)) == SegmentState::Member;
    assert_eq!((segments.conflicts().len(), member), (0, true));
}

/// A relay runs for a long time over a folder where flag sets come and go under new names: after 1,000 of them `/info`
/// still names the 256 that left last and no more, so its size stops growing (semaphore `DefaultWithdrawnCap`).
#[tokio::test]
async fn info_stays_bounded_while_a_thousand_flag_sets_come_and_go() {
    const ROUNDS: usize = 10;
    const EACH: usize = 100;
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    let name = |n: usize| format!("churn-{n:04}");
    let mut sizes = Vec::new();
    for round in 0..ROUNDS {
        let added = round * EACH..(round + 1) * EACH;
        for n in added.clone() {
            let key = STANDARD.encode(format!("key-{n:04}"));
            let text = set_file(&name(n), &key, "{key: f.yaml}");
            write_file(
                relay.dir.path(),
                &format!("flagsets/{}.yaml", name(n)),
                &text,
            );
        }
        relay.pass().await;
        assert_eq!(relay.status.report().sets.len(), EACH + 1, "round {round}");
        for n in added {
            std::fs::remove_file(relay.dir.path().join(format!("flagsets/{}.yaml", name(n))))
                .unwrap();
        }
        relay.pass().await;
        assert_eq!(relay.status.report().sets.len(), 1, "round {round}");
        let response = reqwest::get(format!("{}/info", relay.base)).await.unwrap();
        sizes.push(response.bytes().await.unwrap().len());
    }
    let config = relay.config().await;
    let withdrawn = config["withdrawn"].as_array().unwrap();
    assert_eq!(withdrawn.len(), 256);
    let names: Vec<&str> = withdrawn
        .iter()
        .filter_map(|left| left["name"].as_str())
        .collect();
    let newest = name(ROUNDS * EACH - 1);
    assert!(names.contains(&newest.as_str()), "the newest are kept");
    assert!(!names.contains(&name(0).as_str()), "the oldest are dropped");
    // full from the third round on: what is left to change is the digits of counts and times
    let (third, last) = (sizes[2], sizes[ROUNDS - 1]);
    assert!(last < third + 1024, "{sizes:?}");
    relay.stop().await;
}

/// The key of the flag set of these rows, and one of no flag set, in base64.
const KEY_ONE: &str = "a2V5LW9uZQ==";
const KEY_NONE: &str = "a2V5LW5vbmU=";

/// What an evaluation request of these tests asks with.
const CONTEXT: &str = r#"{"context":{"targetingKey":"u"}}"#;

#[rstest]
#[case::health("/health", None, None, 200, "Initialized")]
#[case::one(
    "/ofrep/v1/evaluate/flags/on",
    Some(CONTEXT),
    Some(KEY_ONE),
    200,
    "serverEvaluationSuccess"
)]
#[case::bulk(
    "/ofrep/v1/evaluate/flags",
    Some(CONTEXT),
    Some(KEY_ONE),
    200,
    "bulkEvaluationSuccess"
)]
#[case::unknown_flag(
    "/ofrep/v1/evaluate/flags/absent",
    Some(CONTEXT),
    Some(KEY_ONE),
    404,
    "flagNotFound"
)]
#[case::no_context(
    "/ofrep/v1/evaluate/flags/on",
    Some("{}"),
    Some(KEY_ONE),
    400,
    "evaluationFailure"
)]
#[case::no_bulk_context(
    "/ofrep/v1/evaluate/flags",
    Some("{}"),
    Some(KEY_ONE),
    400,
    "bulkEvaluationFailure"
)]
#[case::refused_key(
    "/ofrep/v1/evaluate/flags",
    Some(CONTEXT),
    Some(KEY_NONE),
    401,
    "errorMessage"
)]
#[tokio::test]
async fn the_answers_of_a_running_relay_match_its_document(
    #[case] path: &str,
    #[case] body: Option<&str>,
    #[case] key: Option<&str>,
    #[case] status: u16,
    #[case] schema: &str,
) {
    let relay = Relay::start(Setup {
        segments: None,
        two: false,
        limit: None,
        admin: Vec::new(),
    })
    .await;
    let url = format!("{}{path}", relay.api);
    let client = reqwest::Client::new();
    let mut request = match body {
        Some(body) => client
            .post(url)
            .header("content-type", "application/json")
            .body(body.to_owned()),
        None => client.get(url),
    };
    if let Some(key) = key {
        let key = String::from_utf8(STANDARD.decode(key).unwrap()).unwrap();
        request = request.bearer_auth(key);
    }

    let response = request.send().await.unwrap();

    assert_eq!(response.status().as_u16(), status);
    assert_matches(schema, &read_json::<Value>(response).await.unwrap());
    relay.stop().await;
}
