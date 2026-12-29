//! The usage export on a real Valkey (9.1 by digest): the whole relay (bootstrap, wiring, loader, router, flusher)
//! counts over OFREP and writes the keys of semaphore's layout. Feature `emulator`; the containers are started by the
//! test, bounded by `PING` loops, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/valkey_docker.rs"]
pub mod valkey_docker;

use semaffore_testhelpers::NoWait;
use semaffore_testhelpers::free_port;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Command as Process;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::{CallTimer, Flusher, Loader, PassTrace, Registry, Status, TimedCall};
use semaffore_http::{AppState, router};
use semaffore_testhelpers::{
    FixedClock, ManualWaiter, capture_logs, install_logs, signal_target, wait_until,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// The API key of the flag set, base64 so that no secret-looking literal is in the file.
const TENANT: &str = "dGVuYW50LWtleQ==";
const FLAGS: &str = "alpha:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: a}\nbeta:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: b}\n";

/// The instant of the answers: 2099-12-31T23:59:59Z, the last second of an hour and of a day (so a wrong bucket edge
/// shows), far in the future (so no expiry removes a key under the test). The keys and expiry times below are literals.
const AT: i64 = 4_102_444_799;
const HOUR_KEY: &str = "semaphore:usage:v1:{tenant}:h:2099-12-31T23";
const DAY_KEY: &str = "semaphore:usage:v1:{tenant}:d:2099-12-31";
const LAST_KEY: &str = "semaphore:usage:v1:{tenant}:last";
/// The keys of the public flag set: `{@public}`, the name semaphore gives it.
const PUBLIC_HOUR_KEY: &str = "semaphore:usage:v1:{@public}:h:2099-12-31T23";
const PUBLIC_DAY_KEY: &str = "semaphore:usage:v1:{@public}:d:2099-12-31";
const PUBLIC_LAST_KEY: &str = "semaphore:usage:v1:{@public}:last";
/// 2100-01-01T00:00:00Z plus 168 hours, and the same plus 720 hours: the end of the bucket plus its retention.
const HOUR_EXPIRES: &str = "4103049600";
const DAY_EXPIRES: &str = "4105036800";

/// A Valkey container, removed on drop.
struct Server {
    container: valkey_docker::Container,
    port: u16,
}

impl Server {
    async fn start(tag: &str, replica_of: Option<u16>) -> Self {
        // ahead of the logger of the Valkey client, which would take the place of the capture
        install_logs();
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = |_| format!("semaffore-us-{}-{n}-{tag}", std::process::id());
        let (container, port) = valkey_docker::start(name, replica_of).await;

        Self { container, port }
    }

    fn cli(&self, args: &[&str]) -> String {
        valkey_docker::cli(self.container.id(), self.port, args)
    }

    /// Calls the server has counted for a command (`INFO commandstats`).
    fn calls(&self, command: &str) -> u64 {
        let info = self.cli(&["INFO", "commandstats"]);
        let prefix = format!("cmdstat_{command}:calls=");
        info.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|rest| rest.split(',').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    }

    /// Calls of a command that the server rejected (for example by the ACL), from `INFO commandstats`.
    fn rejected(&self, command: &str) -> u64 {
        let info = self.cli(&["INFO", "commandstats"]);
        let prefix = format!("cmdstat_{command}:");
        info.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|rest| rest.split("rejected_calls=").nth(1))
            .and_then(|rest| rest.split(',').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    }

    /// Calls of every command that writes usage keys.
    fn writes(&self) -> u64 {
        [
            "multi",
            "exec",
            "hincrby",
            "expireat",
            "zadd",
            "zremrangebyscore",
            "set",
            "persist",
        ]
        .iter()
        .map(|c| self.calls(c))
        .sum()
    }
}

struct Relay {
    base: String,
    http: reqwest::Client,
    flusher: Arc<Flusher>,
    /// The second exporter, when the relay has one.
    second: Option<Arc<Flusher>>,
    /// Holds the timer of the calls to the stores.
    calls: PassTrace,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    _dir: tempfile::TempDir,
}

impl Relay {
    /// The relay with the exporter on `exporter_port`; the segments connection is the same server.
    async fn start(exporter_port: u16, at: i64) -> Self {
        Self::with(exporter_port, at, FLAGS).await
    }

    /// Like `start`, with the flags of the flag set.
    async fn with(exporter_port: u16, at: i64, flags: &str) -> Self {
        let key = String::from_utf8(base64_decode(TENANT)).unwrap();
        let set = format!("name: tenant\napiKeys: [{key}]\nflags:\n  - key: flags.yaml\n");
        Self::with_set(exporter_port, at, flags, &set).await
    }

    /// Like `with`, with the text of the flag set file.
    async fn with_set(exporter_port: u16, at: i64, flags: &str, set: &str) -> Self {
        Self::build(exporter_port, None, at, flags, set).await
    }

    /// The relay with two exporters, each on a connection of its own.
    async fn pair(ports: [u16; 2], at: i64) -> Self {
        let key = String::from_utf8(base64_decode(TENANT)).unwrap();
        let set = format!("name: tenant\napiKeys: [{key}]\nflags:\n  - key: flags.yaml\n");
        Self::build(ports[0], Some(ports[1]), at, FLAGS, &set).await
    }

    async fn build(
        exporter_port: u16,
        second_port: Option<u16>,
        at: i64,
        flags: &str,
        set: &str,
    ) -> Self {
        let (connection, exporter) = second_port.map_or_else(Default::default, |port| {
            (
                format!("\n  x: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], timeouts: {{io: 5s}}}}"),
                "\n  usage2: {kind: valkey, connection: x, eventType: usage}".to_owned(),
            )
        });
        let dir = tempfile::tempdir().unwrap();
        for (path, text) in [
            ("flagsets/tenant.yaml", set.to_owned()),
            ("flags.yaml", flags.to_owned()),
        ] {
            let target = dir.path().join(path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, text).unwrap();
        }
        let api_port = free_port();
        let yaml = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  w: {{type: valkey, addresses: [\"127.0.0.1:{exporter_port}\"], timeouts: {{io: 5s}}}}{connection}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nexporters:\n  usage: {{kind: valkey, connection: w, eventType: usage}}{exporter}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
            dir.path().display()
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
            .await
            .unwrap();
        let mut flushers = parts.flushers.into_iter();
        let flusher = flushers.next().unwrap();
        let second = flushers.next();
        let calls = parts.pass_trace;
        let registry = Arc::new(Registry::new());
        let status = Arc::new(Status::new());
        let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        ));
        loader.pass().await;
        let state = AppState {
            registry,
            status,
            clock: Arc::new(FixedClock(jiff::Timestamp::from_second(at).unwrap())),
            settings: Arc::new(parts.settings),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(serve(listener, router(state), async move {
            let _ = stopped.await;
        }));
        Self {
            base,
            http: reqwest::Client::new(),
            flusher,
            second,
            calls,
            stop: Some(stop),
            task: Some(task),
            _dir: dir,
        }
    }

    async fn post(
        &self,
        path: &str,
        body: &str,
        none_match: Option<&str>,
    ) -> (u16, Option<String>) {
        let mut request = self
            .http
            .post(format!("{}{path}", self.base))
            .header(
                "X-API-Key",
                String::from_utf8(base64_decode(TENANT)).unwrap(),
            )
            .header("Content-Type", "application/json")
            .body(body.to_owned());
        if let Some(tag) = none_match {
            request = request.header("If-None-Match", tag);
        }
        let response = request.send().await.unwrap();
        let tag = response
            .headers()
            .get("etag")
            .map(|v| v.to_str().unwrap().to_owned());
        (response.status().as_u16(), tag)
    }

    /// Two single answers of `alpha`, one bulk of both flags, and the same bulk again as a 304.
    async fn evaluate(&self) {
        let context = r#"{"context":{"targetingKey":"someone"}}"#;
        for _ in 0..2 {
            assert_eq!(
                self.post("/ofrep/v1/evaluate/flags/alpha", context, None)
                    .await
                    .0,
                200
            );
        }
        let (status, tag) = self.post("/ofrep/v1/evaluate/flags", context, None).await;
        assert_eq!(status, 200);
        let (status, _) = self
            .post("/ofrep/v1/evaluate/flags", context, tag.as_deref())
            .await;
        assert_eq!(status, 304);
    }

    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

/// How many calls to a store were timed; its clock stands still.
#[derive(Debug, Default)]
struct Timed(std::sync::atomic::AtomicU64);

impl CallTimer for Timed {
    fn now(&self) -> Duration {
        Duration::ZERO
    }

    fn ran(&self, _: &TimedCall<'_>, _: Duration) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Go `valkeyotel` is on the client of the exporter too: its commands are timed.
#[tokio::test]
async fn the_commands_of_the_usage_exporter_are_timed() {
    let server = Server::start("timed-usage", None).await;
    let relay = Relay::start(server.port, AT).await;
    let timer = Arc::new(Timed::default());
    relay.calls.calls().set(Arc::<Timed>::clone(&timer));
    relay.evaluate().await;
    relay.flusher.flush(&ManualWaiter::new()).await;
    assert!(timer.0.load(Ordering::SeqCst) > 0);
    relay.stop().await;
}

fn base64_decode(text: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap()
}

/// The usage keys of the tenant on a server: the three kinds, counted by `HGET` and `ZSCORE`.
fn counts(server: &Server, key: &str, flag: &str) -> String {
    server.cli(&["HGET", key, flag])
}

fn markers(server: &Server) -> Vec<String> {
    server
        .cli(&["KEYS", "semaphore:usage:v1:{tenant}:m:*"])
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn evaluations_are_written_as_semaphores_keys_and_the_request_path_writes_nothing() {
    let server = Server::start("primary", None).await;
    let relay = Relay::start(server.port, AT).await;
    relay.evaluate().await;
    // (c) after the evaluations and before a tick: no write command on the server
    assert_eq!(server.writes(), 0, "the request path writes nothing");
    // the server keeps every command from here on with its arguments
    server.cli(&["CONFIG", "SET", "slowlog-log-slower-than", "0"]);
    let waiter = ManualWaiter::new();
    relay.flusher.flush(&waiter).await;
    assert_eq!(
        (
            relay.flusher.stats().chunks(),
            relay.flusher.stats().dropped(),
            relay.flusher.owed_count()
        ),
        (1, 0, 0)
    );
    // (d) one flag set, one transaction: one MULTI and one EXEC
    assert_eq!(server.calls("multi"), 1);
    assert_eq!(server.calls("exec"), 1);
    // (a) alpha: 2 single + bulk + 304; beta: bulk + 304; the answers were at 23:59:59, so the hour is 23 and the day
    // is the 31st
    for (key, field, want) in [
        (HOUR_KEY, "alpha", "4"),
        (HOUR_KEY, "beta", "2"),
        (DAY_KEY, "alpha", "4"),
        (DAY_KEY, "beta", "2"),
    ] {
        assert_eq!(counts(&server, key, field), want, "{key} {field}");
    }
    assert_eq!(server.cli(&["ZSCORE", LAST_KEY, "alpha"]), AT.to_string());
    assert_eq!(server.cli(&["ZSCORE", LAST_KEY, "beta"]), AT.to_string());
    // the expiry of a bucket is its end plus the retention: 168 h hourly, 720 h daily
    assert_eq!(server.cli(&["EXPIRETIME", HOUR_KEY]), HOUR_EXPIRES);
    assert_eq!(server.cli(&["EXPIRETIME", DAY_KEY]), DAY_EXPIRES);
    // the stored date, not `TTL`, for the reason given for the marker below; a year from the flush, to the hour
    let last_expires: i64 = server.cli(&["EXPIRETIME", LAST_KEY]).parse().unwrap();
    let year_on = jiff::Timestamp::now().as_second() + 31_536_000;
    assert!(
        (year_on - 3_600..=year_on + 3_600).contains(&last_expires),
        "the last-use set expires: {last_expires}"
    );
    let held = markers(&server);
    assert_eq!(held.len(), 1, "one delivery marker");
    // The life of the marker is read from the command that set it: `TTL` is the server's wall clock against a stored
    // date, so a clock that was stepped back between the two answers more than the life given.
    let marker = held.first().unwrap();
    let marker_ttl: i64 = server.cli(&["TTL", marker]).parse().unwrap();
    assert!(marker_ttl > 0, "the marker expires: {marker_ttl}");
    let sent = server.cli(&["SLOWLOG", "GET", "-1"]);
    let sent: Vec<&str> = sent.lines().collect();
    assert!(
        sent.windows(5).any(|w| matches!(
            w,
            ["SET", key, _, "EX", "7200"] if *key == marker.as_str()
        )),
        "the marker was set with a life of 7200 s: {sent:?}"
    );
    // a second flush with nothing counted is no transaction
    relay.flusher.flush(&waiter).await;
    assert_eq!(server.calls("multi"), 1);
    relay.stop().await;
}

/// Every key with its type and whether it expires, sorted; the id of a delivery marker, random in both relays, is `<id>`.
fn key_list(server: &Server) -> Vec<String> {
    let mut list: Vec<String> = server
        .cli(&["--scan"])
        .lines()
        .map(|key| {
            let kind = server.cli(&["TYPE", key]);
            let life = if server.cli(&["TTL", key]) == "-1" {
                "kept"
            } else {
                "expires"
            };
            let name = key
                .split_once(":m:")
                .map_or_else(|| key.to_owned(), |(head, _)| format!("{head}:m:<id>"));
            format!("{name} {kind} {life}")
        })
        .collect();
    list.sort();
    list
}

/// The list semaphore leaves after the same traffic (its relay binary on a Valkey 9.1, `SCAN`, `TYPE`, `TTL`), with the
/// retentions note of Go `announce`: written once for a connection, with no expiry.
#[tokio::test]
async fn the_keys_are_semaphores_keys_and_the_retentions_note_is_written_once() {
    const NOTE_KEY: &str = "semaphore:usage:v1:retention";
    let server = Server::start("primary", None).await;
    let relay = Relay::start(server.port, AT).await;
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    // the note is written beside the flush, which does not wait for it
    let noted = wait_until(Duration::from_millis(10), async || {
        server.cli(&["EXISTS", NOTE_KEY]) == "1"
    })
    .await;
    assert!(noted, "the retentions note");
    assert_eq!(
        key_list(&server),
        [
            "semaphore:usage:v1:retention string kept",
            "semaphore:usage:v1:{tenant}:d:2099-12-31 hash expires",
            "semaphore:usage:v1:{tenant}:h:2099-12-31T23 hash expires",
            "semaphore:usage:v1:{tenant}:last zset expires",
            "semaphore:usage:v1:{tenant}:m:<id> string expires",
        ]
    );
    let note = server.cli(&["GET", NOTE_KEY]);
    let (head, tail) = note.split_once("\",").unwrap();
    assert!(head.starts_with("{\"updatedAt\":\""), "{note}");
    assert!(head.ends_with('Z'), "UTC: {note}");
    assert_eq!(
        tail,
        "\"hourlySeconds\":604800,\"dailySeconds\":2592000,\"lastUsedSeconds\":31536000,\"version\":1}"
    );
    assert_eq!(server.cli(&["DEL", NOTE_KEY]), "1");
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    assert_eq!(server.cli(&["EXISTS", NOTE_KEY]), "0", "once");
    relay.stop().await;
}

/// semaphore names the merged public flag set `@public` (`flagruntime.PublicName`; its usage layout writes the name
/// into the hash tag as it is, `{@public}`), so a request without an API key is counted under that tag.
#[tokio::test]
async fn an_evaluation_without_a_key_is_counted_under_the_public_flag_set() {
    let server = Server::start("primary", None).await;
    let relay = Relay::with_set(
        server.port,
        AT,
        FLAGS,
        "name: tenant\npublic: true\nflags:\n  - key: flags.yaml\n",
    )
    .await;
    for _ in 0..2 {
        let answer = relay
            .http
            .post(format!("{}/ofrep/v1/evaluate/flags/alpha", relay.base))
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"targetingKey":"someone"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status().as_u16(), 200);
    }
    relay.flusher.flush(&ManualWaiter::new()).await;
    assert_eq!(counts(&server, PUBLIC_DAY_KEY, "alpha"), "2");
    assert_eq!(counts(&server, PUBLIC_HOUR_KEY, "alpha"), "2");
    assert_eq!(
        server.cli(&["ZSCORE", PUBLIC_LAST_KEY, "alpha"]),
        AT.to_string()
    );
    assert_eq!(
        server.cli(&["KEYS", "semaphore:usage:v1:{public}:*"]),
        "",
        "the old name is not written"
    );
    relay.stop().await;
}

#[tokio::test]
async fn an_exporter_connection_on_a_replica_is_refused_told_once_and_the_relay_keeps_answering() {
    let log = capture_logs();
    let primary = Server::start("primary", None).await;
    let replica = Server::start("replica", Some(primary.port)).await;
    let synced = wait_until(Duration::from_millis(100), async || {
        replica
            .cli(&["INFO", "replication"])
            .contains("master_link_status:up")
    })
    .await;
    assert!(synced, "replica did not sync");
    let relay = Relay::start(replica.port, AT).await;
    relay.evaluate().await;
    let waiter = ManualWaiter::new();
    for round in 1..=3_u64 {
        relay.flusher.flush(&waiter).await;
        assert_eq!(relay.flusher.stats().read_only(), round, "counted");
        assert_eq!(waiter.waits(), 0, "no retry loop");
        assert_eq!(relay.flusher.owed_count(), 6, "the counts are kept");
        // told once: the flusher's warning and the store's error each appear one time however many flushes refuse
        assert_eq!(
            log.lines_with("points at a read-only endpoint"),
            1,
            "round {round}"
        );
        assert_eq!(
            log.lines_with("the valkey endpoint is read-only"),
            1,
            "round {round}"
        );
    }
    assert_eq!(relay.flusher.stats().written(), 0);
    let told = wait_until(Duration::from_millis(10), async || {
        log.lines_with("cannot write its retentions note") > 0
    })
    .await;
    assert!(told, "{}", log.text());
    assert_eq!(log.lines_with("cannot write its retentions note"), 1);
    // the relay stays ready and keeps answering
    let ready = relay
        .http
        .get(format!("{}/readyz", relay.base))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), 200);
    let (status, _) = relay
        .post(
            "/ofrep/v1/evaluate/flags/alpha",
            r#"{"context":{"targetingKey":"x"}}"#,
            None,
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(
        primary.cli(&["KEYS", "semaphore:usage:*"]),
        "",
        "nothing was written"
    );
    relay.stop().await;
}

/// Go `resendUnmarked`, `markerDue`, `noteMarker`: a user that may run everything but `SET` still has its counts
/// written, with no marker, and the refusal is told once and not tried again at the next flush.
#[tokio::test]
async fn a_user_without_set_has_its_counts_written_without_markers_told_once() {
    let log = capture_logs();
    let server = Server::start("primary", None).await;
    assert_eq!(server.cli(&["ACL", "SETUSER", "default", "-set"]), "OK");
    let relay = Relay::start(server.port, AT).await;
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    let stats = relay.flusher.stats();
    assert_eq!(
        (stats.chunks(), stats.written(), stats.dropped()),
        (1, 6, 0)
    );
    assert_eq!(relay.flusher.owed_count(), 0);
    for (key, field, want) in [
        (HOUR_KEY, "alpha", "4"),
        (HOUR_KEY, "beta", "2"),
        (DAY_KEY, "alpha", "4"),
        (DAY_KEY, "beta", "2"),
    ] {
        assert_eq!(counts(&server, key, field), want, "{key} {field}");
    }
    assert!(markers(&server).is_empty(), "no marker");
    let told = wait_until(Duration::from_millis(10), async || {
        log.lines_with("cannot write its retentions note") > 0
    })
    .await;
    assert!(told, "{}", log.text());
    assert_eq!(
        server.rejected("set"),
        2,
        "the retentions note and the marker were tried once each"
    );
    assert_eq!(log.lines_with("cannot write its retentions note"), 1);
    assert_eq!(log.lines_with("runs without delivery markers"), 1);
    // the next flush does not try the marker again (it is due again in ten minutes)
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    assert_eq!(counts(&server, HOUR_KEY, "alpha"), "8");
    assert_eq!(counts(&server, DAY_KEY, "beta"), "4");
    assert_eq!(server.rejected("set"), 2, "neither was tried again");
    assert_eq!(log.lines_with("runs without delivery markers"), 1);
    assert_eq!(relay.flusher.stats().dropped(), 0);
    relay.stop().await;
}

/// What the proxy does to the next transaction.
#[derive(Clone, Copy)]
enum Fault {
    /// Pass everything.
    None,
    /// Let the server run the `EXEC`, read its answer, drop the connection before the client sees it.
    DropAnswer,
    /// Drop the connection when the `EXEC` arrives, before it reaches the server.
    DropRequest,
}

impl Fault {
    const fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::DropAnswer => 1,
            Self::DropRequest => 2,
        }
    }
}

/// A TCP proxy between the exporter's client and Valkey that applies one fault once.
struct Proxy {
    port: u16,
    fault: Arc<AtomicU8>,
    fired: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

const EXEC: &[u8] = b"$4\r\nEXEC\r\n";

fn has(window: &[u8], needle: &[u8]) -> bool {
    window.windows(needle.len()).any(|w| w == needle)
}

impl Proxy {
    async fn start(target: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let fault = Arc::new(AtomicU8::new(Fault::None.code()));
        let fired = Arc::new(AtomicUsize::new(0));
        let (f, n) = (Arc::clone(&fault), Arc::clone(&fired));
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(Self::connection(
                    client,
                    target,
                    Arc::clone(&f),
                    Arc::clone(&n),
                ));
            }
        });
        Self {
            port,
            fault,
            fired,
            task,
        }
    }

    fn arm(&self, fault: Fault) {
        self.fault.store(fault.code(), Ordering::SeqCst);
    }

    fn fired(&self) -> usize {
        self.fired.load(Ordering::SeqCst)
    }

    async fn connection(
        mut client: TcpStream,
        target: u16,
        fault: Arc<AtomicU8>,
        fired: Arc<AtomicUsize>,
    ) {
        let Ok(mut server) = TcpStream::connect(("127.0.0.1", target)).await else {
            return;
        };
        let (mut from_client, mut to_client) = client.split();
        let (mut from_server, mut to_server) = server.split();
        let (mut up, mut down) = (vec![0_u8; 1 << 16], vec![0_u8; 1 << 16]);
        let mut waiting_for_reply = false;
        let mut tail: Vec<u8> = Vec::new();
        loop {
            tokio::select! {
                n = from_client.read(&mut up) => {
                    let Ok(n @ 1..) = n else { return };
                    let chunk = up.get(..n).unwrap();
                    let mut window = std::mem::take(&mut tail);
                    window.extend_from_slice(chunk);
                    tail = window.get(window.len().saturating_sub(EXEC.len())..).unwrap().to_vec();
                    if has(&window, EXEC) {
                        let armed = fault.swap(Fault::None.code(), Ordering::SeqCst);
                        if armed == Fault::DropRequest.code() {
                            fired.fetch_add(1, Ordering::SeqCst);
                            return;
                        }
                        waiting_for_reply = armed == Fault::DropAnswer.code();
                    }
                    if to_server.write_all(chunk).await.is_err() {
                        return;
                    }
                }
                n = from_server.read(&mut down) => {
                    let Ok(n @ 1..) = n else { return };
                    let chunk = down.get(..n).unwrap();
                    if waiting_for_reply {
                        // the answer of EXEC is the first array after the +QUEUED lines: the server has applied it
                        if chunk.first() == Some(&b'*') || has(chunk, b"\r\n*") {
                            fired.fetch_add(1, Ordering::SeqCst);
                            return;
                        }
                        continue;
                    }
                    if to_client.write_all(chunk).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Go `resolve`, `settleEarlier`: the server applied the transaction and the client never got the answer; the flusher
/// asks for the marker, finds it and does not send the counts again. The mirror: the request never reached the server,
/// the marker is not there, the counts are sent once.
#[tokio::test]
async fn a_lost_answer_is_settled_by_the_marker_and_never_counted_twice() {
    for (fault, name) in [
        (Fault::DropAnswer, "applied, answer lost"),
        (Fault::DropRequest, "request lost"),
    ] {
        let server = Server::start("primary", None).await;
        let proxy = Proxy::start(server.port).await;
        let relay = Relay::start(proxy.port, AT).await;
        relay.evaluate().await;
        proxy.arm(fault);
        relay.flusher.flush(&NoWait).await;
        assert_eq!(proxy.fired(), 1, "{name}: the fault happened");
        let stats = relay.flusher.stats();
        assert_eq!(
            (stats.chunks(), stats.written(), stats.dropped()),
            (1, 6, 0),
            "{name}"
        );
        assert_eq!(relay.flusher.owed_count(), 0, "{name}");
        // the counts in the server are the true counts, read through a second connection
        for (key, field, want) in [
            (HOUR_KEY, "alpha", "4"),
            (HOUR_KEY, "beta", "2"),
            (DAY_KEY, "alpha", "4"),
            (DAY_KEY, "beta", "2"),
        ] {
            assert_eq!(counts(&server, key, field), want, "{name}: {key} {field}");
        }
        // one EXEC ran on the server in both cases: not sent again when applied, sent once when it never arrived
        assert_eq!(server.calls("exec"), 1, "{name}");
        assert!(server.calls("get") >= 1, "{name}: the marker was asked for");
        assert_eq!(markers(&server).len(), 1, "{name}: the marker is there");
        relay.stop().await;
    }
}

/// A command refused inside an applied `EXEC`: the other commands are applied and only the refused counts are told
/// as dropped (Go `judgeCommitted`, `lostUses`).
#[tokio::test]
async fn a_command_refused_inside_an_applied_transaction_drops_only_its_own_counts() {
    // (what to break, hour alpha, day alpha, last use present, written, dropped)
    for (broken, hour, day, last, written, dropped) in [
        // the last-use set is a string: ZADD is refused, every count is in
        (LAST_KEY, "4", "4", false, 6, 0),
        // the hourly bucket is a string: its counts are refused, the daily ones are in; the hourly series loses 6
        // uses (Go counts the refused counters only)
        (HOUR_KEY, "", "4", true, 0, 6),
    ] {
        let log = capture_logs();
        let server = Server::start("primary", None).await;
        assert_eq!(server.cli(&["SET", broken, "x"]), "OK");
        let relay = Relay::start(server.port, AT).await;
        relay.evaluate().await;
        relay.flusher.flush(&NoWait).await;
        let stats = relay.flusher.stats();
        assert_eq!(
            (stats.written(), stats.dropped(), relay.flusher.owed_count()),
            (written, dropped, 0),
            "{broken}"
        );
        if broken != HOUR_KEY {
            assert_eq!(counts(&server, HOUR_KEY, "alpha"), hour, "{broken}");
        }
        assert_eq!(counts(&server, DAY_KEY, "alpha"), day, "{broken}");
        assert_eq!(counts(&server, DAY_KEY, "beta"), "2", "{broken}");
        assert_eq!(
            server.cli(&["ZSCORE", LAST_KEY, "alpha"]) == AT.to_string(),
            last,
            "{broken}"
        );
        assert_eq!(server.calls("exec"), 1, "{broken}: nothing is sent again");
        assert_eq!(log.lines_with("refused some of its commands"), 1);
        relay.stop().await;
    }
}

/// `FlagsPerTransaction`: a flag set of 501 flags is two transactions with a marker each, at the names of Go
/// `newMarker` (`<instance>` and `<instance>-1`).
#[tokio::test]
async fn more_than_500_flags_of_one_set_are_two_transactions_with_two_markers() {
    use std::fmt::Write;
    let mut flags = String::new();
    for n in 0..501 {
        write!(
            flags,
            "f{n:04}:\n  variations: {{a: A}}\n  defaultRule: {{name: default, variation: a}}\n"
        )
        .unwrap();
    }
    let server = Server::start("primary", None).await;
    let relay = Relay::with(server.port, AT, &flags).await;
    let (status, _) = relay
        .post(
            "/ofrep/v1/evaluate/flags",
            r#"{"context":{"targetingKey":"someone"}}"#,
            None,
        )
        .await;
    assert_eq!(status, 200);
    relay.flusher.flush(&NoWait).await;
    let taken = relay.flusher.stats();
    assert_eq!(
        (taken.chunks(), taken.written(), taken.dropped()),
        (2, 501, 0)
    );
    assert_eq!(server.calls("exec"), 2);
    assert_eq!(server.cli(&["HLEN", HOUR_KEY]), "501");
    assert_eq!(server.cli(&["HLEN", DAY_KEY]), "501");
    assert_eq!(server.cli(&["ZCARD", LAST_KEY]), "501");
    let held = markers(&server);
    assert_eq!(held.len(), 2, "{held:?}");
    let prefix = "semaphore:usage:v1:{tenant}:m:";
    let mut names: Vec<&str> = held.iter().filter_map(|k| k.strip_prefix(prefix)).collect();
    names.sort_by_key(|n| n.len());
    let (first, second) = (names.first().unwrap(), names.get(1).unwrap());
    assert_eq!(*second, format!("{first}-1"));
    relay.stop().await;
}

/// The fields of `/info` that tell of the segments, the exporter and the unknown fields.
fn segment_fields(info: &serde_json::Value) -> serde_json::Value {
    let config = &info["config"];
    let mut got = serde_json::Map::new();
    for field in [
        "segmentStores",
        "segmentBindings",
        "exporters",
        "unknownFields",
    ] {
        got.insert(field.to_owned(), config[field].clone());
    }
    got.insert(
        "dynamicStates".to_owned(),
        config["flagSets"][0]["segments"]["dynamicStates"].clone(),
    );
    got.into()
}

/// An OTLP collector double: keeps every byte it is sent and answers each request with 200.
fn collector() -> (u16, Arc<std::sync::Mutex<Vec<u8>>>) {
    use std::io::{Read as _, Write as _};
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = socket.local_addr().unwrap().port();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in socket.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut request = Vec::new();
            let mut buf = vec![0_u8; 64 * 1024];
            loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                if whole(&request) {
                    break;
                }
            }
            kept.lock().unwrap().extend_from_slice(&request);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    (port, seen)
}

/// Is the request here with all of its body?
fn whole(request: &[u8]) -> bool {
    let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
    let length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    request.len() >= end.saturating_add(4).saturating_add(length)
}

struct Running(std::process::Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const SNAP_SET: &str = "semaphore:segment:{snap}";
const ALWAYS_SET: &str = "semaphore:segment:{always}";
const ALWAYS_META: &str = "semaphore:segment:{always}:meta";

/// The version key of one set, and the members and the writer's metadata of another.
fn seed_the_sets(server: &Server) {
    server.cli(&["SET", "semaphore:segment:snap:version", "1"]);
    server.cli(&["SADD", ALWAYS_SET, "z"]);
    server.cli(&[
        "HSET",
        ALWAYS_META,
        "version",
        "4",
        "updatedAt",
        "2026-12-20T10:00:00.5+02:00",
        "members",
        "7",
        "layout",
        "set",
        "mode",
        "snapshot",
    ]);
}

/// The flag file, the segments file and the flag set file of the rows.
fn segment_files() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    for (file, text) in [
        (
            "f.yaml",
            "f:\n  colour: blue\n  variations: {on: true, off: false}\n  targeting:\n    - query: targetingKey in segment(\"look\")\n      variation: on\n    - query: targetingKey in segment(\"snap\")\n      variation: on\n    - query: targetingKey in segment(\"always\")\n      variation: on\n  defaultRule: {variation: off}\n",
        ),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nflavour: x\nsegments:\n  - {name: snap, connection: v, mode: snapshot, key: \"semaphore:segment:{snap}\", version: {key: \"semaphore:segment:snap:version\", interval: 1s}}\n  - {name: always, connection: v, mode: snapshot, key: \"semaphore:segment:{always}\"}\n  - {name: look, connection: v, mode: lookup, key: \"semaphore:segment:{look}\", version: {key: \"semaphore:segment:look:version\", interval: 1s}}\n",
        ),
        (
            "flagsets/s.yaml",
            "name: s\npublic: true\nflags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n",
        ),
    ] {
        std::fs::write(dir.path().join(file), text).unwrap();
    }
    dir
}

/// The names of spans and commands that no export holds yet.
fn not_exported(exported: &std::sync::Mutex<Vec<u8>>) -> Vec<&'static str> {
    let text = String::from_utf8_lossy(&exported.lock().unwrap()).into_owned();
    [
        "segments snapshot refresh",
        "segments version check",
        "segments hold refresh",
        "SSCAN",
        "HMGET",
    ]
    .into_iter()
    .filter(|name| !text.contains(name))
    .collect()
}

// the `want` of each row is what semaphore served for the same files and the same store
#[tokio::test]
async fn info_tells_of_segments_exporters_and_unknown_fields_as_semaphore_does() {
    struct Case {
        name: &'static str,
        break_the_set: bool,
        /// Restart while the flag set files cannot be listed: what is served comes from `cacheDir`.
        restart: bool,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "every set held",
            break_the_set: false,
            restart: false,
            want: include_str!("fixtures/info_config/segments.json"),
        },
        Case {
            name: "a set of the wrong type",
            break_the_set: true,
            restart: false,
            want: include_str!("fixtures/info_config/segments_broken.json"),
        },
        Case {
            name: "restored from cacheDir",
            break_the_set: false,
            restart: true,
            want: include_str!("fixtures/info_config/segments.json"),
        },
    ];
    for case in cases {
        let server = Server::start("info", None).await;
        if case.break_the_set {
            server.cli(&["SET", SNAP_SET, "text"]);
        } else {
            server.cli(&["SADD", SNAP_SET, "a", "b", "c"]);
        }
        seed_the_sets(&server);
        let dir = segment_files();
        // a second flag set of the same segments file: one binding for both
        let key = String::from_utf8(base64_decode(TENANT)).unwrap();
        std::fs::write(
            dir.path().join("flagsets/t.yaml"),
            format!("name: t\napiKeys: [{key}]\nflags: [{{key: f.yaml}}]\nsegments: [{{key: segs.yaml}}]\n"),
        )
        .unwrap();
        let (api, ops, gone) = (free_port(), free_port(), free_port());
        let (otlp, exported) = collector();
        let valkey = |port: u16| format!("{{type: valkey, addresses: [\"127.0.0.1:{port}\"]}}");
        let yaml = format!(
            "version: 2\nconnections:\n  v: {v}\n  spare: {v}\n  gone: {other}\n  control: {{type: file, path: {path}}}\nexporters:\n  counts: {{kind: valkey, eventType: usage, connection: v, flushInterval: 1h}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, address: \"127.0.0.1:{ops}\", role: ops}}\nobservability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:{otlp}\"}}\ncacheDir: {path}/cache\n",
            v = valkey(server.port),
            other = valkey(gone),
            path = dir.path().display(),
        );
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(&config, yaml).unwrap();
        let mut running = Running(relay_process(&config));
        let want: serde_json::Value = serde_json::from_str(case.want).unwrap();
        // `heldMembers`, `lookups` and `usageDropped` are this relay's own: semaphore's `/info` has no such keys, so
        // the recording is made without them and they are asserted beside: the members of both snapshots, the shared
        // sets counted once, the cache of the lookup segment, which nothing has asked, and its breaker settings, and no dropped usage count
        // the unknown fields are this relay's own too: semaphore's paths are `object/flag.key`, these name the file that
        // holds the key and the place where it stands
        let held = want["segmentBindings"]["snapshots"][0]["members"].clone();
        let mut with_held = want.clone();
        with_held["unknownFields"][0]["fields"] =
            serde_json::json!(["control/f.yaml: f.<name on line 2 column 3>"]);
        with_held["unknownFields"][1]["fields"] =
            serde_json::json!(["control/segs.yaml: <name on line 3 column 1>"]);
        with_held["segmentBindings"]["heldMembers"] = held;
        with_held["segmentBindings"]["lookups"] = serde_json::json!([{
            "connection": "v",
            "name": "look",
            "entries": 0,
            "breaker": {"enabled": true, "failures": 5, "cooldown": "10s"},
        }]);
        with_held["exporters"][0]["usageDropped"] = serde_json::json!(0);
        let got = info_when(ops, segment_fields, &with_held).await;
        assert_eq!(got, with_held, "{}", case.name);
        // the background work of the segments is traced by the running relay, not only by its parts
        let mut missing = Vec::new();
        let _ = wait_until(Duration::from_millis(100), async || {
            missing = not_exported(&exported);
            missing.is_empty()
        })
        .await;
        assert_eq!(missing, Vec::<&str>::new(), "{}", case.name);
        if case.restart {
            // SIGTERM: the copy is written by the time the relay is gone
            let target = signal_target(running.0.id()).unwrap();
            let stopped = Process::new("kill").arg(target.to_string()).status();
            assert!(stopped.unwrap().success(), "{}", case.name);
            running.0.wait().unwrap();
            let flagsets = dir.path().join("flagsets");
            std::fs::set_permissions(&flagsets, std::fs::Permissions::from_mode(0o000)).unwrap();
            let listed = std::fs::read_dir(&flagsets).is_ok();
            let restarted = Running(relay_process(&config));
            let bindings = |info: &serde_json::Value| info["config"]["segmentBindings"].clone();
            let got = info_when(ops, bindings, &with_held["segmentBindings"]).await;
            drop(restarted);
            std::fs::set_permissions(&flagsets, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert!(!listed, "{}: the modes are not enforced", case.name);
            assert_eq!(got, with_held["segmentBindings"], "{}", case.name);
        }
    }
}

fn relay_process(config: &std::path::Path) -> std::process::Child {
    Process::new(env!("CARGO_BIN_EXE_semaffore"))
        .env_remove("SEMAPHORE_CACHE_DIR")
        .env("SEMAPHORE_CONFIG", config)
        .env("OTEL_BSP_SCHEDULE_DELAY", "100")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

/// The `part` of `GET /info` once it is `want`, or the last one seen: the first pulls run beside the start.
async fn info_when(
    ops: u16,
    part: fn(&serde_json::Value) -> serde_json::Value,
    want: &serde_json::Value,
) -> serde_json::Value {
    let mut got = serde_json::Value::Null;
    let http = reqwest::Client::new();
    let _ = wait_until(Duration::from_millis(100), async || {
        if let Ok(answer) = http
            .get(format!("http://127.0.0.1:{ops}/info"))
            .send()
            .await
            && let Ok(body) = answer.text().await
            && let Ok(info) = serde_json::from_str::<serde_json::Value>(&body)
        {
            got = part(&info);
        }
        got == *want
    })
    .await;
    got
}

/// The uses of the two flags after one [`Relay::evaluate`], in the hourly bucket of a server.
fn hourly(server: &Server) -> (String, String) {
    (
        counts(server, HOUR_KEY, "alpha"),
        counts(server, HOUR_KEY, "beta"),
    )
}

fn want(alpha: &str, beta: &str) -> (String, String) {
    (alpha.to_owned(), beta.to_owned())
}

/// Two exporters on two connections: both stores get every record; one that is paused does not stop the other, and
/// gets its counts when it answers again.
#[tokio::test]
async fn two_exporters_both_receive_every_record_and_a_paused_store_stops_only_its_own() {
    let first = Server::start("pair-a", None).await;
    let other = Server::start("pair-b", None).await;
    let relay = Relay::pair([first.port, other.port], AT).await;
    let second = relay.second.clone().unwrap();
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    second.flush(&NoWait).await;
    assert_eq!(
        (hourly(&first), hourly(&other)),
        (want("4", "2"), want("4", "2"))
    );
    assert_eq!(
        valkey_docker::docker(&["pause", other.container.id()]),
        other.container.id()
    );
    relay.evaluate().await;
    // the flush of the paused store is under way while the other one drains and writes
    let held = tokio::spawn({
        let second = Arc::clone(&second);
        async move { second.flush(&NoWait).await }
    });
    // both records are out of the queue and in the send of that flush
    let sending = wait_until(Duration::from_millis(5), async || {
        second.stats().flushes() == 2 && second.state().queued == 2
    })
    .await;
    assert!(sending, "the flush of the paused store never began");
    relay.flusher.flush(&NoWait).await;
    assert!(
        !held.is_finished(),
        "the healthy exporter waited for the paused store"
    );
    assert_eq!(hourly(&first), want("8", "4"));
    assert_eq!(
        second.stats().written(),
        6,
        "a paused store confirms nothing"
    );
    assert_eq!(
        valkey_docker::docker(&["unpause", other.container.id()]),
        other.container.id()
    );
    held.await.unwrap();
    let caught_up = wait_until(Duration::from_millis(100), async || {
        second.flush(&NoWait).await;
        second.stats().written() == 12
    })
    .await;
    assert!(caught_up, "the paused store never got its counts");
    assert_eq!(hourly(&other), want("8", "4"));
    assert_eq!((second.stats().dropped(), second.owed_count()), (0, 0));
    relay.stop().await;
}

/// A store that goes away and comes back empty on the same address: nothing of the other exporter is lost, and the
/// counts of the time it was away reach the new server.
#[tokio::test]
async fn a_restart_of_one_store_loses_nothing_of_the_other() {
    let first = Server::start("pair-a", None).await;
    let other = Server::start("pair-b", None).await;
    let relay = Relay::pair([first.port, other.port], AT).await;
    let second = relay.second.clone().unwrap();
    let port = other.port;
    let name = format!("semaffore-us-{}-again", std::process::id());
    drop(other);
    relay.evaluate().await;
    relay.flusher.flush(&NoWait).await;
    second.flush(&NoWait).await;
    assert_eq!(hourly(&first), want("4", "2"));
    assert_eq!((second.stats().written(), second.owed_count()), (0, 6));
    let (container, port) = valkey_docker::start_at(&name, port, None).await;
    let other = Server { container, port };
    let caught_up = wait_until(Duration::from_millis(100), async || {
        second.flush(&NoWait).await;
        second.stats().written() == 6
    })
    .await;
    assert!(caught_up, "the restarted store never got the counts");
    assert_eq!(
        (hourly(&first), hourly(&other)),
        (want("4", "2"), want("4", "2"))
    );
    assert_eq!((second.stats().dropped(), second.owed_count()), (0, 0));
    relay.stop().await;
}
