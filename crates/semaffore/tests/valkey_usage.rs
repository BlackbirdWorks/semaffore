//! The usage export on a real Valkey (9.1 by digest): the whole relay (bootstrap, wiring, loader, router, flusher)
//! counts over OFREP and writes the keys of semaphore's layout. Feature `emulator`; the containers are started by the
//! test, bounded by `PING` loops, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

use std::process::Command as Process;
use std::sync::Arc;
use std::time::{Duration, Instant};

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::flush::Flusher;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, router, serve};
use semaffore_testhelpers::{FixedClock, ManualWaiter};
use tokio::net::TcpListener;

static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";
/// The API key of the flag set, base64 so that no secret-looking literal is in the file.
const TENANT: &str = "dGVuYW50LWtleQ==";
const FLAGS: &str = "alpha:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: a}\nbeta:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: b}\n";

/// The clock of the answers: the start of the current hour, so that the expiry of a bucket is in the future of the
/// server, and the same for the whole test.
const fn hours(n: i64) -> i64 {
    n.saturating_mul(3600)
}

fn now() -> i64 {
    hours(jiff::Timestamp::now().as_second().div_euclid(3600))
}

fn keys(at: i64) -> (String, String, String) {
    let at = jiff::Timestamp::from_second(at).unwrap();
    (
        format!(
            "semaphore:usage:v1:{{tenant}}:h:{}",
            at.strftime("%Y-%m-%dT%H")
        ),
        format!(
            "semaphore:usage:v1:{{tenant}}:d:{}",
            at.strftime("%Y-%m-%d")
        ),
        "semaphore:usage:v1:{tenant}:last".to_owned(),
    )
}

fn docker(args: &[&str]) -> String {
    let out = Process::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A Valkey container, removed on drop.
struct Server {
    id: String,
    port: u16,
}

impl Server {
    async fn start(tag: &str, replica_of: Option<u16>) -> Self {
        let port = free_port();
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let name = format!("semaffore-us-{}-{n}-{tag}", std::process::id());
        let port_text = port.to_string();
        let mut args = vec![
            "run",
            "--rm",
            "-d",
            "--network",
            "host",
            "--name",
            &name,
            IMAGE,
            "valkey-server",
            "--bind",
            "127.0.0.1",
            "--port",
            &port_text,
        ];
        let main = replica_of.map(|p| p.to_string());
        if let Some(main) = &main {
            args.extend_from_slice(&["--replicaof", "127.0.0.1", main]);
        }
        let id = docker(&args);
        assert!(!id.is_empty(), "docker run gave no container id");
        let server = Self { id, port };
        let deadline = Instant::now().checked_add(Duration::from_secs(60)).unwrap();
        while server.cli(&["PING"]) != "PONG" {
            assert!(Instant::now() < deadline, "valkey not ready in 60 s");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        server
    }

    fn cli(&self, args: &[&str]) -> String {
        let port = self.port.to_string();
        let mut all = vec!["exec", &self.id, "valkey-cli", "-p", &port];
        all.extend_from_slice(args);
        docker(&all)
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

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", &self.id]);
    }
}

struct Relay {
    base: String,
    http: reqwest::Client,
    flusher: Arc<Flusher>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    _dir: tempfile::TempDir,
}

impl Relay {
    /// The relay with the exporter on `exporter_port`; the segments connection is the same server.
    async fn start(exporter_port: u16, at: i64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let key = String::from_utf8(base64_decode(TENANT)).unwrap();
        for (path, text) in [
            (
                "flagsets/tenant.yaml",
                format!("name: tenant\napiKeys: [{key}]\nflags:\n  - key: flags.yaml\n"),
            ),
            ("flags.yaml", FLAGS.to_owned()),
        ] {
            let target = dir.path().join(path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, text).unwrap();
        }
        let yaml = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  w: {{type: valkey, addresses: [\"127.0.0.1:{exporter_port}\"], timeouts: {{io: 5s}}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nexporters:\n  usage: {{kind: valkey, connection: w, eventType: usage}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:0\"}}\n",
            dir.path().display()
        );
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
        let flusher = parts.flusher.unwrap();
        let registry = Arc::new(Registry::new());
        let status = Arc::new(Status::new());
        let mut loader = Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        );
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

fn base64_decode(text: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap()
}

#[tokio::test]
async fn evaluations_are_written_as_semaphores_keys_and_the_request_path_writes_nothing() {
    let server = Server::start("primary", None).await;
    let at = now();
    let (hour_key, day_key, last_key) = keys(at);
    let relay = Relay::start(server.port, at).await;
    relay.evaluate().await;
    // (c) after the evaluations and before a tick: no write command on the server
    assert_eq!(server.writes(), 0, "the request path writes nothing");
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
    // (a) alpha: 2 single + bulk + 304; beta: bulk + 304
    for (key, field, want) in [
        (&hour_key, "alpha", "4"),
        (&hour_key, "beta", "2"),
        (&day_key, "alpha", "4"),
        (&day_key, "beta", "2"),
    ] {
        assert_eq!(server.cli(&["HGET", key, field]), want, "{key} {field}");
    }
    assert_eq!(server.cli(&["ZSCORE", &last_key, "alpha"]), at.to_string());
    assert_eq!(server.cli(&["ZSCORE", &last_key, "beta"]), at.to_string());
    // the expiry of a bucket is its end plus the retention: 168 h hourly, 720 h daily
    assert_eq!(
        server.cli(&["EXPIRETIME", &hour_key]),
        at.saturating_add(hours(1 + 168)).to_string()
    );
    assert_eq!(
        server.cli(&["EXPIRETIME", &day_key]),
        at.div_euclid(86_400)
            .saturating_mul(86_400)
            .saturating_add(hours(24 + 720))
            .to_string()
    );
    let last_ttl: i64 = server.cli(&["TTL", &last_key]).parse().unwrap();
    assert!(
        (hours(8759)..=hours(8760)).contains(&last_ttl),
        "the last-use set expires: {last_ttl}"
    );
    let markers = server.cli(&["KEYS", "semaphore:usage:v1:{tenant}:m:*"]);
    assert_eq!(markers.lines().count(), 1, "one delivery marker");
    let marker_ttl: i64 = server.cli(&["TTL", markers.trim()]).parse().unwrap();
    assert!((1..=7200).contains(&marker_ttl));
    // a second flush with nothing counted is no transaction
    relay.flusher.flush(&waiter).await;
    assert_eq!(server.calls("multi"), 1);
    relay.stop().await;
}

#[tokio::test]
async fn an_exporter_connection_on_a_replica_is_refused_told_once_and_the_relay_keeps_answering() {
    let primary = Server::start("primary", None).await;
    let replica = Server::start("replica", Some(primary.port)).await;
    let deadline = Instant::now().checked_add(Duration::from_secs(30)).unwrap();
    while !replica
        .cli(&["INFO", "replication"])
        .contains("master_link_status:up")
    {
        assert!(Instant::now() < deadline, "replica did not sync");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let relay = Relay::start(replica.port, now()).await;
    relay.evaluate().await;
    let waiter = ManualWaiter::new();
    for round in 1..=3_u64 {
        relay.flusher.flush(&waiter).await;
        assert_eq!(relay.flusher.stats().read_only(), round, "counted");
        assert_eq!(waiter.waits(), 0, "no retry loop");
        assert_eq!(relay.flusher.owed_count(), 6, "the counts are kept");
    }
    assert_eq!(relay.flusher.stats().written(), 0);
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
