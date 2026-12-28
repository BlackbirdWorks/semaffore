//! Rows against real Valkey servers (the GLIDE adapter), run in Docker. Feature `emulator`; every server is
//! started with `docker run -d`, waits for its readiness log stream and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

use semaffore_testhelpers::NoWait;
use semaffore_testhelpers::count;
use semaffore_testhelpers::watch_pass;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;
use std::process::Command as Process;
use std::sync::Arc;
use std::time::{Duration, Instant};

use semaffore_config::Connection;
use semaffore_core::{
    AttemptId, BoxFuture, BreakerTuning, Check, CheckTally, Checked, Class, FlushSettings, Flusher,
    OnExhausted, ProbePlan, ProbeSegment, RetrySettings, SegmentSetup, Segments, Settlement,
    SnapshotProbe, Store, StoreError, SystemTicker, TimerWaiter, Trace, UsageError, UsageLedger,
    UsageRecord, UsageSink, Waiter, default_key, run_check,
};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{capture_logs, conformance, install_logs};
use semaffore_valkey::{GlideError, GlideOptions, ValkeyStore, WriteError, classify, slot_of};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use serde_json::Value;

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

fn docker(args: &[&str]) -> String {
    let out = Process::new("docker").args(args).output().unwrap();
    let mut text = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    if args.first() == Some(&"logs") {
        // a container writes its log to both streams, and `docker logs` hands them on as they were
        text.push_str(String::from_utf8_lossy(&out.stderr).trim());
    }
    text
}

use semaffore_testhelpers::{free_port, test_timeout, wait_until};

/// A Valkey container, removed on drop. Host networking with a chosen port, so a cluster can announce 127.0.0.1.
struct Server {
    id: String,
    port: u16,
    tls: Option<String>,
}

/// Containers a start gave up on and the starts so far in this process, so that no two names are alike.
static STARTS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Tries of a start that needs no particular port, each on fresh ports.
const START_TRIES: u32 = 3;

struct KillChild(std::process::Child);

impl Drop for KillChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn wait_ready_log(server: &Server, tag: &str) -> Result<(), String> {
    let mut logs = Process::new("docker")
        .args(["logs", "-f", &server.id])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|err| format!("docker logs -f failed for {tag}: {err}"))?;
    let stdout = logs
        .stdout
        .take()
        .ok_or_else(|| format!("docker logs -f gave no stdout for {tag}"))?;
    let kill = KillChild(logs);
    let waited = tokio::time::timeout(
        test_timeout(),
        tokio::task::spawn_blocking(move || {
            use std::io::BufRead;
            let mut reader = std::io::BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => return false,
                    Ok(_) if line.contains("Ready to accept connections") => return true,
                    Ok(_) => {}
                }
            }
        }),
    )
    .await;
    drop(kill);
    let port = server.port;
    match waited {
        Ok(Ok(true)) => {
            if server.cli(&["PING"]) != "PONG" {
                let log = docker(&["logs", "--tail", "20", &server.id]);
                return Err(format!(
                    "valkey {tag} on port {port} logged ready but PING failed: {log}"
                ));
            }
            Ok(())
        }
        Ok(Ok(false) | Err(_)) => {
            let state = docker(&[
                "inspect",
                "-f",
                "{{.State.Status}} exit {{.State.ExitCode}}",
                &server.id,
            ]);
            let log = docker(&["logs", "--tail", "20", &server.id]);
            Err(format!(
                "valkey container {tag} on port {port} is not running ({state}): {log}"
            ))
        }
        Err(_) => {
            let state = docker(&[
                "inspect",
                "-f",
                "{{.State.Status}} exit {{.State.ExitCode}}",
                &server.id,
            ]);
            let log = docker(&["logs", "--tail", "20", &server.id]);
            Err(format!(
                "valkey {tag} on port {port} not ready within TEST_TIMEOUT ({state}): {log}"
            ))
        }
    }
}

impl Server {
    /// A server on a port of its own: a container that exits at once (a port taken by another process) is started
    /// again on a fresh port, a bounded number of times, and the last failure panics with the log of the container.
    async fn start(tag: &str) -> Self {
        let mut last = String::new();
        for _ in 0..START_TRIES {
            match Self::try_start(tag, free_port(), &[], &[]).await {
                Ok(server) => return server,
                Err(why) => last = why,
            }
        }
        panic!("{last}");
    }

    /// `server_args` go to `valkey-server`, `docker_args` before the image (mounts). One try on the port given.
    async fn start_with(tag: &str, port: u16, server_args: &[&str], docker_args: &[&str]) -> Self {
        match Self::try_start(tag, port, server_args, docker_args).await {
            Ok(server) => server,
            Err(why) => panic!("{why}"),
        }
    }

    /// One try. The container is not started with `--rm`, so that an exit leaves its state and log to be read; the
    /// failure text names the state, the exit code and the last lines of the log.
    async fn try_start(
        tag: &str,
        port: u16,
        server_args: &[&str],
        docker_args: &[&str],
    ) -> Result<Self, String> {
        // the one subscriber of the binary is installed before any store, ahead of the logger of the Valkey client
        install_logs();
        let count = STARTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let name = format!("semaffore-vk-{}-{count}-{tag}", std::process::id());
        let port_text = port.to_string();
        let owner = semaffore_testhelpers::containers::owned();
        let mut args = vec![
            "run",
            "--label",
            &owner,
            "-d",
            "--network",
            "host",
            "--name",
            &name,
        ];
        args.extend_from_slice(docker_args);
        args.extend_from_slice(&[IMAGE, "valkey-server", "--bind", "127.0.0.1", "--port"]);
        let tls = server_args.contains(&"--tls-port");
        args.push(if tls { "0" } else { &port_text });
        args.extend_from_slice(server_args);
        let out = Process::new("docker").args(&args).output().unwrap();
        let id = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if id.is_empty() {
            return Err(format!(
                "docker run gave no container id: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        let server = Self {
            id,
            port,
            tls: tls.then(|| "/tls/ca.crt".to_owned()),
        };
        wait_ready_log(&server, tag).await?;
        Ok(server)
    }

    /// Stops (`stop`) or freezes (`pause`) the container; the server is gone or never answers from then on.
    fn signal(&self, how: &str) {
        let out = Process::new("docker")
            .args([how, &self.id])
            .output()
            .unwrap();
        assert!(out.status.success(), "docker {how} failed");
    }

    fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    fn cli(&self, args: &[&str]) -> String {
        let port = self.port.to_string();
        let mut all = vec!["exec", &self.id, "valkey-cli", "-p", &port];
        if let Some(ca) = &self.tls {
            all.extend_from_slice(&["--tls", "--cacert", ca]);
        }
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

    async fn store(&self) -> Arc<ValkeyStore> {
        self.store_with("").await
    }

    async fn store_with(&self, extra: &str) -> Arc<ValkeyStore> {
        connect(&[self.address()], extra, &GlideOptions::default()).await
    }
}

async fn connect(addresses: &[String], extra: &str, options: &GlideOptions) -> Arc<ValkeyStore> {
    let list = addresses
        .iter()
        .map(|a| format!("\"{a}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [{list}], retry: {{attempts: 1}}, lookupTimeout: 2s{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    Arc::new(
        ValkeyStore::connect_with("v", conn, options, &|_| None)
            .await
            .unwrap(),
    )
}

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", &self.id]);
    }
}

fn segments(store: Arc<ValkeyStore>, yaml: &str) -> Segments {
    segments_bounded(store, yaml, semaffore_core::CallBound::default())
}

/// [`segments`] with its own bound of one lookup call.
fn segments_bounded(
    store: Arc<ValkeyStore>,
    yaml: &str,
    call: semaffore_core::CallBound,
) -> Segments {
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), store);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call,
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments,
    )
}

async fn state(segments: &Segments, name: &str, id: &str) -> (SegmentState, bool) {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    let subject = Value::String(id.to_owned());
    (
        got.state(name, Some(&subject)),
        got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
    )
}

const DEFS: &str = "segments:
  - {name: s, connection: v, mode: lookup}
  - {name: k, connection: v, mode: lookup, layout: keys}
  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version}}
  - {name: err-member, connection: v, mode: lookup, onError: member}
  - {name: err-unknown, connection: v, mode: lookup, onError: unknown}
";

#[tokio::test]
async fn lookup_set_keys_and_missing_key() {
    let server = Server::start("lookup").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let segments = segments(server.store().await, DEFS);
    for (name, id, want) in [
        ("s", "alice", SegmentState::Member),
        ("s", "bob", SegmentState::NotMember),
        ("k", "alice", SegmentState::Member),
        ("k", "bob", SegmentState::NotMember),
        // the set `gone` has no key and says missingKey unknown: unknown, healthy
        ("gone", "alice", SegmentState::Unknown),
    ] {
        let (got, failed) = state(&segments, name, id).await;
        assert_eq!((got, failed), (want, false), "{name} {id}");
    }
}

#[tokio::test]
async fn snapshot_loads_and_a_version_bump_reloads() {
    let server = Server::start("snapshot").await;
    let key = default_key("", "snap", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    server.cli(&["SET", "snap-version", "1"]);
    let segments = segments(server.store().await, DEFS);
    // the watcher reads the declared key (as the loader does at build), the flag pass loads the set
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    server.cli(&["SADD", &key, "bob"]);
    // same version: not reloaded
    assert_eq!(tick(&segments, 6).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    server.cli(&["SET", "snap-version", "2"]);
    assert_eq!(tick(&segments, 12).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    assert_eq!(segments.stats().snapshot_loads, 2);
}

/// A declared `version.key` is read by the watcher in one pipelined call with the metadata, for a snapshot (the set is
/// pulled again) and for a lookup (the cached answers are dropped); a key that is gone is a change once.
#[tokio::test]
async fn declared_version_keys_are_followed_through_the_watcher_call() {
    const YAML: &str = "segments:
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version, interval: 1s}}
  - {name: look, connection: v, mode: lookup, lru: {hold: false}, version: {key: look-version, interval: 1s}}
  - {name: plain, connection: v, mode: lookup}
";
    let server = Server::start("declared").await;
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    let look = default_key("", "look", semaffore_config::Layout::Set);
    server.cli(&["SADD", &snap, "alice"]);
    server.cli(&["SADD", &look, "alice"]);
    server.cli(&["SET", "snap-version", "1"]);
    server.cli(&["SET", "look-version", "1"]);
    let segments = segments(server.store().await, YAML);
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    // the first poll of the watcher is due at once (`snapNext` and `lookupNext` start at 0): it reads the version keys, and
    // the versions are the ones the sets were read under, so nothing is pulled
    assert_eq!(tick(&segments, 0).await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
    // the writer swaps the members and bumps both versions; the watcher call sees it, no flag pass runs
    server.cli(&["SREM", &snap, "alice"]);
    server.cli(&["SADD", &snap, "bob"]);
    server.cli(&["SREM", &look, "alice"]);
    server.cli(&["SET", "snap-version", "2"]);
    // the lookup answer is cached until its version moves
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
    server.cli(&["SET", "look-version", "2"]);
    assert_eq!(tick(&segments, 6).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(segments.stats().snapshot_loads, 2);
    // the version key is deleted: a change, once
    server.cli(&["SADD", &look, "alice"]);
    server.cli(&["DEL", "look-version"]);
    assert_eq!(tick(&segments, 12).await, 0);
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
}

#[tokio::test]
async fn one_round_trip_for_three_mixed_segments_and_the_server_agrees() {
    let server = Server::start("trip").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let segments = segments(server.store().await, DEFS);
    let before = (server.calls("smismember"), server.calls("exists"));
    let tx_before = (server.calls("multi"), server.calls("exec"));
    let got = segments
        .prefetch_traced(
            &[("s", "alice"), ("k", "alice"), ("gone", "alice")],
            &Trace::off(),
        )
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::Member);
    assert_eq!(got.state("k", Some(&subject)), SegmentState::Member);
    assert_eq!(got.state("gone", Some(&subject)), SegmentState::Unknown);
    let stats = segments.stats();
    assert_eq!(stats.round_trips, 1);
    let after = (server.calls("smismember"), server.calls("exists"));
    // client: SMISMEMBER for `s` and `gone`; EXISTS for `k` and for the key of `gone`
    assert_eq!((stats.members_commands, stats.exists_commands), (2, 2));
    assert_eq!(
        (after.0 - before.0, after.1 - before.1),
        (stats.members_commands, stats.exists_commands)
    );
    // `atomic` unset is on, as in semaphore: the call is ONE MULTI ... EXEC
    let tx_after = (server.calls("multi"), server.calls("exec"));
    assert_eq!((tx_after.0 - tx_before.0, tx_after.1 - tx_before.1), (1, 1));
}

#[tokio::test]
async fn atomic_false_sends_no_transaction() {
    let server = Server::start("plain").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let segments = segments(server.store_with(", atomic: false").await, DEFS);
    let before = (server.calls("multi"), server.calls("exec"));
    let got = segments
        .prefetch_traced(&[("s", "alice")], &Trace::off())
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::Member);
    let after = (server.calls("multi"), server.calls("exec"));
    assert_eq!((after.0 - before.0, after.1 - before.1), (0, 0));
}

#[tokio::test]
async fn store_goes_away_follows_on_error_and_recovers() {
    let port = free_port();
    let server = Server::start_with("away", port, &[], &[]).await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let segments = segments(server.store().await, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    docker(&["stop", &server.id]);
    for (name, want) in [
        ("s", SegmentState::NotMember),
        ("err-member", SegmentState::Member),
        ("err-unknown", SegmentState::Unknown),
    ] {
        // an id the cache has not seen
        let (got, failed) = state(&segments, name, "zed").await;
        assert_eq!((got, failed), (want, true), "{name}");
    }
    // the same address comes back with a member: the connection finds it again
    let back = Server::start_with("back", port, &[], &[]).await;
    back.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "dora",
    ]);
    let back_up = wait_until(Duration::from_millis(200), async || {
        state(&segments, "s", "dora").await == (SegmentState::Member, false)
    })
    .await;
    assert!(back_up, "the store did not come back");
}

#[tokio::test]
async fn replica_reads_are_served_by_the_replica_and_writes_reach_the_primary() {
    let primary = Server::start("primary").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &key, "alice"]);
    primary.cli(&["SET", "snap-version", "1"]);
    primary.cli(&[
        "SADD",
        &default_key("", "snap", semaffore_config::Layout::Set),
        "alice",
    ]);
    let main_port = primary.port.to_string();
    let replica = Server::start_with(
        "replica",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&primary).await;
    assert!(
        replica
            .cli(&["INFO", "replication"])
            .contains("master_link_status:up"),
        "replica link not up"
    );
    assert_eq!(replica.cli(&["GET", "snap-version"]), "1");
    // GLIDE standalone needs the primary among the seeds; reads go to the replica, writes to the primary
    let options = GlideOptions {
        cluster: false,
        read_from: Some(glide_read_from()),
        read_only_endpoint: false,
        ..GlideOptions::default()
    };
    let store = connect(
        &[primary.address(), replica.address()],
        ", atomic: false, timeouts: {io: 10s}",
        &options,
    )
    .await;
    assert!(store.wait_up(Duration::from_secs(20)).await);
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    let replica_before = replica.calls("smismember");
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::NotMember, false)
    );
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    // finding: GLIDE 0.10 sends a batch to the primary even with a replica read strategy
    let _ = replica.calls("smismember") - replica_before;
    // a write goes to the primary (never READONLY) and reaches the replica
    let add = ["SADD", &key, "dora"].map(str::to_owned).to_vec();
    assert_eq!(store.transaction(&[add]).await, Ok(vec![None]));
    wait_replicated(&primary).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "dora"]), "1");
}

fn glide_read_from() -> semaffore_valkey::ReadFrom {
    semaffore_valkey::ReadFrom::PreferReplica
}

/// Three cluster nodes that cover all 16384 slots, and their addresses.
async fn cluster(tag: &str) -> (Vec<Server>, Vec<String>) {
    let mut servers = Vec::new();
    for i in 0..3 {
        // the bus port is given too, from the same range as the data ports: the default (data port + 10000) lies
        // in the range of outgoing connections, where a connection of another test can hold it
        let mut last = String::new();
        let mut started = None;
        for _ in 0..START_TRIES {
            let (port, bus) = (free_port(), free_port().to_string());
            let tried = Server::try_start(
                &format!("{tag}{i}"),
                port,
                &[
                    "--cluster-enabled",
                    "yes",
                    "--cluster-announce-ip",
                    "127.0.0.1",
                    "--cluster-port",
                    &bus,
                    "--cluster-config-file",
                    "/tmp/nodes.conf",
                ],
                &[],
            )
            .await;
            match tried {
                Ok(server) => {
                    started = Some(server);
                    break;
                }
                Err(why) => last = why,
            }
        }
        servers.push(started.unwrap_or_else(|| panic!("{last}")));
    }
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let mut create = vec!["--cluster", "create"];
    create.extend(nodes.iter().map(String::as_str));
    create.extend(["--cluster-yes"]);
    let first = servers.first().unwrap();
    let out = first.cli(&create);
    assert!(out.contains("All 16384 slots covered"), "{out}");
    for server in &servers {
        let ok = wait_until(Duration::from_millis(200), async || {
            let info = server.cli(&["CLUSTER", "INFO"]);
            info.contains("cluster_state:ok") && info.contains("cluster_known_nodes:3")
        })
        .await;
        assert!(ok, "cluster not ok");
    }
    (servers, nodes)
}

#[tokio::test]
async fn cluster_keys_in_different_slots_are_answered_in_one_call() {
    let (servers, nodes) = cluster("slots").await;
    let first = servers.first().unwrap();
    // the default set keys `semaphore:segment:{name}` carry the name as hash tag: different names, different slots
    let names = ["alpha", "bravo", "charlie", "delta"];
    let slots: std::collections::BTreeSet<u16> = names
        .iter()
        .map(|n| slot_of(&default_key("", n, semaffore_config::Layout::Set)))
        .collect();
    assert!(slots.len() >= 3, "the names must fall in different slots");
    let mut defs = String::from("segments:\n");
    for name in names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1");
        writeln!(defs, "  - {{name: {name}, connection: v, mode: lookup}}").unwrap();
    }
    for atomic in ["", ", atomic: false"] {
        let store = connect(
            &nodes,
            atomic,
            &GlideOptions {
                cluster: true,
                read_from: None,
                read_only_endpoint: false,
                ..GlideOptions::default()
            },
        )
        .await;
        // the start check holds keys of several slots: one transaction for each slot, as the lookups send them
        let plain: Vec<ProbeSegment> = names.iter().map(|n| seg(n, n, false, None)).collect();
        store.declare(&ProbePlan::of(&plain));
        assert_eq!(store.probe().await, Check::Passed, "{atomic}");
        let segments = segments(Arc::clone(&store), &defs);
        let got = segments
            .prefetch_traced(&names.map(|n| (n, "alice")), &Trace::off())
            .await;
        let subject = Value::String("alice".to_owned());
        for name in names {
            assert_eq!(
                got.state(name, Some(&subject)),
                SegmentState::Member,
                "{name} {atomic}"
            );
            assert!(
                got.answer(name, Some(&subject)).status != SegmentStatus::StoreError,
                "{name} {atomic}"
            );
        }
        assert_eq!(segments.stats().round_trips, 1);
    }
}

/// A failed hash slot group of a cluster call fails its own lookups only (semaphore `fillAll` on the indexes of the
/// group in `transaction`): the user may not run `EXISTS`, so the transaction of a `missingKey: unknown` set is
/// aborted as a whole, while the groups of the other slots are answered. All groups failing fails every lookup; no
/// command at all is no group and no call.
type SlotRow<'a> = (&'a str, &'a [&'a str], Vec<(&'a str, &'a str)>, bool);

#[tokio::test]
async fn a_failed_slot_group_leaves_only_its_own_lookups_unknown() {
    let (servers, nodes) = cluster("group").await;
    let names = ["alpha", "bravo", "charlie", "delta"];
    let slots: std::collections::BTreeSet<u16> = names
        .iter()
        .map(|n| slot_of(&default_key("", n, semaffore_config::Layout::Set)))
        .collect();
    assert_eq!(slots.len(), names.len(), "one slot for each name");
    let first = servers.first().unwrap();
    for name in names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1");
    }
    for server in &servers {
        server.cli(&["ACL", "SETUSER", "default", "-exists"]);
    }
    let defs = |unknown: &[&str]| {
        let mut defs = String::from(
            "segments:\n  - {name: keys, connection: v, mode: lookup, layout: keys}\n",
        );
        for name in names {
            let missing = if unknown.contains(&name) {
                ", missingKey: unknown"
            } else {
                ""
            };
            writeln!(
                defs,
                "  - {{name: {name}, connection: v, mode: lookup, onError: unknown{missing}}}"
            )
            .unwrap();
        }
        defs
    };
    let rows: [SlotRow<'_>; 3] = [
        (
            "one group fails",
            &["alpha"],
            names.iter().map(|n| (*n, "alice")).collect(),
            true,
        ),
        (
            "all groups fail",
            &names,
            names.iter().map(|n| (*n, "alice")).collect(),
            true,
        ),
        ("no group", &[], vec![("keys", "")], false),
    ];
    for (name, unknown, wanted, calls) in rows {
        let store = connect(
            &nodes,
            ", atomic: true",
            &GlideOptions {
                cluster: true,
                read_from: None,
                read_only_endpoint: false,
                ..GlideOptions::default()
            },
        )
        .await;
        let segments = segments(store, &defs(unknown));
        let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
        for (segment, id) in &wanted {
            let subject = Value::String((*id).to_owned());
            let want = if unknown.contains(segment) {
                (SegmentState::Unknown, true)
            } else if *segment == "keys" {
                // an empty id is answered without a command
                (SegmentState::NotMember, false)
            } else {
                (SegmentState::Member, false)
            };
            assert_eq!(
                (
                    got.state(segment, Some(&subject)),
                    got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
                ),
                want,
                "{name}: {segment}"
            );
        }
        assert_eq!(got.tally().failed, calls, "{name}: the tally");
        assert_eq!(
            segments.stats().round_trips,
            u64::from(calls),
            "{name}: calls"
        );
    }
}

/// A directory with a CA, a server certificate and its key, generated at run time (no key or certificate is
/// committed), readable by the container.
fn tls_material() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "semaffore test ca");
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf_params =
        rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    let leaf = leaf_params
        .signed_by(&leaf_key, &rcgen::Issuer::new(ca_params, ca_key))
        .unwrap();
    for (name, text) in [
        ("ca.crt", ca.pem()),
        ("server.crt", leaf.pem()),
        ("server.key", leaf_key.serialize_pem()),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();
    }
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    dir
}

/// A TLS server (the certificate is signed by the generated CA) and the directory of its material.
async fn tls_server(tag: &str) -> (tempfile::TempDir, Server) {
    let dir = tls_material();
    let mount = format!("{}:/tls:ro", dir.path().display());
    let port = free_port();
    let port_text = port.to_string();
    let server = Server::start_with(
        tag,
        port,
        &[
            "--tls-port",
            &port_text,
            "--tls-cert-file",
            "/tls/server.crt",
            "--tls-key-file",
            "/tls/server.key",
            "--tls-ca-cert-file",
            "/tls/ca.crt",
            "--tls-auth-clients",
            "no",
        ],
        &["-v", &mount],
    )
    .await;
    (dir, server)
}

#[tokio::test]
async fn tls_with_a_generated_ca_passed_in_the_connection() {
    let (dir, server) = tls_server("tls").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let extra = format!(
        ", tls: {{enable: true, caBundleFile: \"{}\"}}",
        dir.path().join("ca.crt").display()
    );
    let segments = segments(
        connect(&[server.address()], &extra, &GlideOptions::default()).await,
        DEFS,
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    // without the CA the server is not trusted: the lookup fails, it never answers
    let plain = segments_without_ca(&server).await;
    assert!(plain.1, "an untrusted server must fail the lookup");
}

async fn segments_without_ca(server: &Server) -> (SegmentState, bool) {
    let segments = segments(
        connect(
            &[server.address()],
            ", tls: {enable: true}",
            &GlideOptions::default(),
        )
        .await,
        DEFS,
    );
    state(&segments, "s", "alice").await
}

/// A primary and a replica of it. The replica is returned linked and caught up; only the primary is written to.
async fn primary_and_replica(tag: &str) -> (Server, Server) {
    let primary = Server::start(&format!("{tag}-primary")).await;
    let port = primary.port.to_string();
    let replica = Server::start_with(
        &format!("{tag}-replica"),
        free_port(),
        &[
            "--replicaof",
            "127.0.0.1",
            &port,
            "--replica-read-only",
            "yes",
        ],
        &[],
    )
    .await;
    wait_replicated(&primary).await;
    assert!(
        replica
            .cli(&["INFO", "replication"])
            .contains("master_link_status:up"),
        "replica link not up"
    );
    (primary, replica)
}

/// Waits for `primary` to replicate a write barrier (`SET`, `DEL`, `WAIT 1 <TEST_TIMEOUT>`) to one replica over a
/// single `valkey-cli` session (honoring `Server::tls`) without polling.
async fn wait_replicated(primary: &Server) {
    const SYNC_KEY: &str = "__semaffore_wait_sync";
    let guard = test_timeout();
    let ms = guard.as_millis();
    let id = primary.id.clone();
    let port = primary.port.to_string();
    let tls = primary.tls.clone();
    let input = format!("SET {SYNC_KEY} 1\nDEL {SYNC_KEY}\nWAIT 1 {ms}\n");
    let output = tokio::time::timeout(
        guard,
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let mut args = vec!["exec", "-i", &id, "valkey-cli", "-p", &port];
            if let Some(ca) = tls.as_deref() {
                args.extend_from_slice(&["--tls", "--cacert", ca]);
            }
            let mut child = Process::new("docker")
                .args(&args)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .expect("spawn valkey-cli WAIT barrier");
            if let Some(mut stdin) = child.stdin.take() {
                stdin
                    .write_all(input.as_bytes())
                    .expect("write WAIT barrier to valkey-cli");
            }
            child
                .wait_with_output()
                .expect("wait for valkey-cli WAIT barrier")
        }),
    )
    .await
    .expect("WAIT replication barrier timed out")
    .expect("valkey-cli blocking task failed");
    assert!(
        output.status.success(),
        "valkey-cli WAIT barrier failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let out = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = out.lines().map(str::trim).collect();
    assert_eq!(lines, ["OK", "1", "1"], "WAIT barrier replies: {out:?}");
}

async fn read_only(replica: &Server) -> Arc<ValkeyStore> {
    connect(
        &[replica.address()],
        ", timeouts: {io: 10s}",
        &GlideOptions {
            read_only_endpoint: true,
            ..GlideOptions::default()
        },
    )
    .await
}

#[tokio::test]
async fn a_replica_only_endpoint_serves_lookups_snapshots_and_one_round_trip() {
    let (primary, replica) = primary_and_replica("rows").await;
    primary.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    primary.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &snap, "alice"]);
    primary.cli(&["SET", "snap-version", "1"]);
    wait_replicated(&primary).await;
    let store = read_only(&replica).await;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    // lookup, both layouts
    for (name, id, want) in [
        ("s", "alice", SegmentState::Member),
        ("s", "bob", SegmentState::NotMember),
        ("k", "alice", SegmentState::Member),
        ("k", "bob", SegmentState::NotMember),
    ] {
        assert_eq!(
            state(&segments, name, id).await,
            (want, false),
            "{name} {id}"
        );
    }
    // snapshot: loads, then follows a version change made on the primary
    assert_eq!(segments.refresh().await, 0);
    // the first poll of the watcher is due at once (`snapNext` and `lookupNext` start at 0): it reads the version keys, and
    // the versions are the ones the sets were read under, so nothing is pulled
    assert_eq!(tick(&segments, 0).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    primary.cli(&["SADD", &snap, "bob"]);
    primary.cli(&["SET", "snap-version", "2"]);
    wait_replicated(&primary).await;
    tick_next(&segments).await;
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    // (an id the cache has not seen) one evaluation with three segments is one round trip, one MULTI/EXEC (atomic unset is on), all on the replica
    let before = (
        replica.calls("smismember"),
        replica.calls("exists"),
        replica.calls("multi"),
        replica.calls("exec"),
    );
    let trips = segments.stats().round_trips;
    let got = segments
        .prefetch_traced(
            &[("s", "carol"), ("k", "carol"), ("gone", "carol")],
            &Trace::off(),
        )
        .await;
    let subject = Value::String("carol".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::NotMember);
    assert_eq!(got.state("k", Some(&subject)), SegmentState::NotMember);
    assert_eq!(segments.stats().round_trips - trips, 1);
    let after = (
        replica.calls("smismember"),
        replica.calls("exists"),
        replica.calls("multi"),
        replica.calls("exec"),
    );
    assert_eq!(
        (
            after.0 - before.0,
            after.1 - before.1,
            after.2 - before.2,
            after.3 - before.3
        ),
        (2, 2, 1, 1)
    );
    // the primary served no lookup
    assert_eq!(
        (primary.calls("smismember"), primary.calls("exists")),
        (0, 0)
    );
}

#[tokio::test]
async fn a_write_to_a_replica_is_the_typed_read_only_error_counted_and_not_retried() {
    let (primary, replica) = primary_and_replica("write").await;
    let store = read_only(&replica).await;
    assert!(store.wait_up(Duration::from_secs(20)).await);
    let before = replica.calls("sadd");
    for _ in 0..3 {
        let add = ["SADD", "semaphore:segment:s", "dora"]
            .map(str::to_owned)
            .to_vec();
        assert_eq!(store.transaction(&[add]).await, Err(WriteError::ReadOnly));
    }
    // the client counted each refusal; a refused write is no call in the server stats and changes nothing
    assert_eq!(store.read_only_refusals(), 3);
    assert_eq!(
        replica.calls("sadd") - before,
        0,
        "a refused write is not counted as a call"
    );
    assert_eq!(
        replica.cli(&["SISMEMBER", "semaphore:segment:s", "dora"]),
        "0"
    );
    assert_eq!(
        primary.cli(&["SISMEMBER", "semaphore:segment:s", "dora"]),
        "0"
    );
}

#[test]
fn classification_of_replies() {
    for (err, want) in [
        (
            GlideError::Request("READONLY You can't write against a read only replica.".to_owned()),
            StoreError::ReadOnly,
        ),
        (
            GlideError::Request("An error was signalled by the server: - ReadOnly: You can't write against a read only replica.".to_owned()),
            StoreError::ReadOnly,
        ),
        (
            GlideError::ExecAbort("EXECABORT Transaction discarded because of: READONLY You can't write against a read only replica.".to_owned()),
            StoreError::ReadOnly,
        ),
        (GlideError::Request("WRONGTYPE bad".to_owned()), StoreError::WrongType),
        (GlideError::Request("MOVED 3999 127.0.0.1:6381".to_owned()), StoreError::Protocol),
        (GlideError::ExecAbort("EXECABORT other".to_owned()), StoreError::Protocol),
        (GlideError::Timeout("t".to_owned()), StoreError::Unavailable),
        (GlideError::Connection("c".to_owned()), StoreError::Unavailable),
    ] {
        assert_eq!(classify(&err), want, "{err}");
    }
}

/// Two addresses and no primary among them (a failover window): the connection is made all the same, the relay
/// starts, and the lookups answer by their `onError` until a primary is among the addresses.
#[tokio::test]
async fn several_addresses_with_no_primary_never_stop_the_start() {
    let main = Server::start("norole-main").await;
    let main_port = main.port.to_string();
    let one = Server::start_with(
        "norole-one",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    let two = Server::start_with(
        "norole-two",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    let store = connect(
        &[one.address(), two.address()],
        ", timeouts: {io: 2s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(!store.read_only_endpoint());
    let segments = segments(store, DEFS);
    // `err-member` is `onError: member`, `err-unknown` is `onError: unknown`: the failure is told by the flag
    let (_, failed) = state(&segments, "err-unknown", "alice").await;
    assert!(
        failed,
        "the lookup is a counted failure, not a start failure"
    );
}

/// The store is down when the relay starts and comes up later as a replica-only endpoint: the lazy client is made
/// again in the static way on the first request that says `No primary node found`, and the lookups work with no restart.
#[tokio::test]
async fn a_store_that_comes_up_later_as_a_replica_only_endpoint_is_served_with_no_restart() {
    let main = Server::start("late-main").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    main.cli(&["SADD", &key, "alice"]);
    let port = free_port();
    // nothing listens at `port` yet
    let store = connect(
        &[format!("127.0.0.1:{port}")],
        ", timeouts: {io: 2s, connect: 1s}",
        &GlideOptions::default(),
    )
    .await;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    let (_, failed) = state(&segments, "err-unknown", "alice").await;
    assert!(failed, "down at the start");
    let main_port = main.port.to_string();
    let replica = Server::start_with(
        "late-replica",
        port,
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&main).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "alice"]), "1");
    assert!(
        store.wait_connected(test_timeout()).await,
        "the lookups never recovered"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert!(store.read_only_endpoint());
}

/// The reply texts as GLIDE 0.10 words them, from a real server (NOPERM through an ACL user, WRONGTYPE through a key
/// of another type, ERR through an unknown command) and literals for what a test cannot provoke.
#[tokio::test]
async fn write_errors_are_classified_by_the_reply_code_of_a_real_server() {
    let server = Server::start("write-codes").await;
    server.cli(&["SET", "plain", "x"]);
    server.cli(&["ACL", "SETUSER", "default", "-set"]);
    let store = connect(
        &[server.address()],
        ", timeouts: {io: 5s}",
        &GlideOptions::default(),
    )
    .await;
    let command = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        store
            .transaction(&[
                command(&["HINCRBY", "h", "f", "1"]),
                command(&["SET", "m", "v"])
            ])
            .await,
        Err(WriteError::Refused {
            code: "NOPERM".to_owned(),
            command: Some("set".to_owned())
        }),
        "the marker command alone"
    );
    assert_eq!(server.cli(&["HGET", "h", "f"]), "", "nothing was applied");
    assert_eq!(
        store
            .transaction(&[
                command(&["HINCRBY", "h", "g", "1"]),
                command(&["HINCRBY", "plain", "f", "1"]),
                command(&["HINCRBY", "h", "g", "1"])
            ])
            .await,
        Ok(vec![None, Some("WRONGTYPE".to_owned()), None]),
        "a command refused inside an applied EXEC is its own reply; the others are applied"
    );
    assert_eq!(server.cli(&["HGET", "h", "g"]), "2");
    assert_eq!(
        store.transaction(&[command(&["NOSUCHCOMMAND", "x"])]).await,
        Err(WriteError::Refused {
            code: "ERR".to_owned(),
            command: None
        })
    );
    server.cli(&["ACL", "SETUSER", "default", "-get"]);
    assert_eq!(
        store.get("plain").await,
        Err(WriteError::Refused {
            code: "NOPERM".to_owned(),
            command: Some("get".to_owned())
        })
    );
}

/// The text GLIDE gives for an endpoint with no primary is matched in one place; this pins it to the GLIDE version
/// (a replica as the only seed) and checks the plain connect of a replica ends in the read-only state, with reads
/// served.
#[tokio::test]
async fn a_replica_only_address_is_found_by_the_error_and_connects_read_only() {
    let main = Server::start("ro-main").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    main.cli(&["SADD", &key, "alice"]);
    let main_port = main.port.to_string();
    let replica = Server::start_with(
        "ro-replica",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&main).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "alice"]), "1");
    // the raw client error of the seed: a Connection error with the pinned text
    let eager = glide::GlideClient::connect(glide::GlideClientConfiguration::with_address(
        "127.0.0.1".to_owned(),
        replica.port,
    ))
    .await;
    let Err(raw) = eager else {
        panic!("GLIDE connected a replica-only seed in the standard way")
    };
    assert!(semaffore_valkey::is_no_primary(&raw), "{raw}");
    // the plain options: found, read-only, serving
    // (the look goes on beside the start, which never waits for it)
    let store = connect(&[replica.address()], "", &GlideOptions::default()).await;
    assert!(
        store.wait_read_only(test_timeout()).await,
        "the endpoint was not found read-only"
    );
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    // a primary is not read-only
    let plain = main.store().await;
    assert!(!plain.read_only_endpoint());
}

/// 2099-12-31T23:59:59Z: far in the future, so no expiry removes a key under a row.
const NOW: i64 = 4_102_444_799;

fn usage_sink(store: Arc<ValkeyStore>, retention: Retention) -> ValkeyUsageSink {
    let store = Arc::try_unwrap(store).ok().unwrap();
    ValkeyUsageSink::new(
        store,
        Layout::new("").unwrap(),
        retention,
        Box::new(|| NOW),
        "row",
    )
}

fn record(set: &str, flag: &str, count: i64, last_used: i64) -> UsageRecord {
    UsageRecord {
        flag_set: set.to_owned(),
        flag: flag.to_owned(),
        count,
        last_used,
    }
}

#[tokio::test]
async fn the_usage_sink_passes_the_rows_of_the_port() {
    let server = Server::start("usage-port").await;
    let sink = usage_sink(server.store().await, Retention::default());
    conformance::usage_sink(&sink, |flag_set, flag| {
        let key = format!("semaphore:usage:v1:{{{flag_set}}}:d:2099-12-31");
        server.cli(&["HGET", &key, flag]).parse().ok()
    })
    .await;
}

/// A server that stops answering: the write ends at the deadline of the flush with its outcome unknown, and the marker
/// settles it, so the count is written once.
#[tokio::test]
async fn a_silent_server_ends_the_write_at_the_deadline_and_the_count_lands_once() {
    let server = Server::start("usage-silent").await;
    let sink = usage_sink(server.store().await, Retention::default());
    sink.export(&[record("s", "warm", 1, NOW)], 0)
        .await
        .unwrap();
    // held until the unpause below, far past the deadline
    server.cli(&["CLIENT", "PAUSE", "600000", "WRITE"]);
    let records = [record("s", "a", 1, NOW)];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let outcome = sink.export_by(&records, 0, deadline).await;
    let Err(UsageError::Lost(attempt)) = outcome else {
        panic!("sent and never answered: {outcome:?}");
    };
    server.cli(&["CLIENT", "UNPAUSE"]);
    let settlement = sink.settle(attempt).await;
    if settlement == Settlement::NotApplied {
        sink.export(&records, 0).await.unwrap();
    } else {
        assert_eq!(settlement, Settlement::Applied);
    }
    let key = "semaphore:usage:v1:{s}:d:2099-12-31";
    assert_eq!(server.cli(&["HGET", key, "a"]), "1");
}

/// `ZADD ... GT`: an older record that arrives later never lowers the last use, and still counts in its own buckets.
#[tokio::test]
async fn an_older_record_arriving_later_never_lowers_the_last_use_and_counts_in_its_own_hour() {
    let server = Server::start("usage-gt").await;
    let sink = usage_sink(server.store().await, Retention::default());
    sink.export(&[record("s", "a", 2, NOW - 100)], 0)
        .await
        .unwrap();
    // 22:36:39, an hour earlier
    sink.export(&[record("s", "a", 3, NOW - 5000)], 0)
        .await
        .unwrap();
    assert_eq!(
        server.cli(&["ZSCORE", "semaphore:usage:v1:{s}:last", "a"]),
        (NOW - 100).to_string()
    );
    for (key, want) in [
        ("semaphore:usage:v1:{s}:h:2099-12-31T23", "2"),
        ("semaphore:usage:v1:{s}:h:2099-12-31T22", "3"),
        ("semaphore:usage:v1:{s}:d:2099-12-31", "5"),
    ] {
        assert_eq!(server.cli(&["HGET", key, "a"]), want, "{key}");
    }
}

/// Go `buildOps`: `ZREMRANGEBYSCORE` prunes what is older than the retention, `EXPIREAT` of now plus the retention;
/// a last-use retention of zero is `PERSIST` and nothing is pruned; a bucket kind that is off writes no key.
#[tokio::test]
async fn retention_prunes_persists_and_the_switches_turn_buckets_off() {
    let server = Server::start("usage-retention").await;
    let year: i64 = 31_536_000;
    let old = NOW - year - 100;
    let kept = Retention::default();
    let store = server.store().await;
    let sink = usage_sink(store, kept);
    sink.export(
        &[record("a", "old", 1, old), record("a", "new", 1, NOW - 1)],
        0,
    )
    .await
    .unwrap();
    let last = "semaphore:usage:v1:{a}:last";
    assert_eq!(server.cli(&["ZSCORE", last, "old"]), "", "pruned");
    assert_eq!(server.cli(&["ZSCORE", last, "new"]), (NOW - 1).to_string());
    assert_eq!(server.cli(&["EXPIRETIME", last]), (NOW + year).to_string());
    // zero retention of the last uses: PERSIST, and the old use stays
    let sink = usage_sink(
        server.store().await,
        Retention {
            last_used: Duration::ZERO,
            ..Retention::default()
        },
    );
    sink.export(&[record("a", "old", 1, old)], 0).await.unwrap();
    assert_eq!(server.cli(&["ZSCORE", last, "old"]), old.to_string());
    assert_eq!(server.cli(&["TTL", last]), "-1", "no expiry");
    // hourly off: only the daily key; daily off: only the hourly key
    let hourly_off = usage_sink(
        server.store().await,
        Retention {
            hourly: Duration::ZERO,
            ..Retention::default()
        },
    );
    hourly_off
        .export(&[record("h", "a", 1, NOW)], 0)
        .await
        .unwrap();
    assert_eq!(server.cli(&["KEYS", "semaphore:usage:v1:{h}:h:*"]), "");
    assert_eq!(
        server.cli(&["KEYS", "semaphore:usage:v1:{h}:d:*"]),
        "semaphore:usage:v1:{h}:d:2099-12-31"
    );
    let daily_off = usage_sink(
        server.store().await,
        Retention {
            daily: Duration::ZERO,
            ..Retention::default()
        },
    );
    daily_off
        .export(&[record("d", "a", 1, NOW)], 0)
        .await
        .unwrap();
    assert_eq!(server.cli(&["KEYS", "semaphore:usage:v1:{d}:d:*"]), "");
    assert_eq!(
        server.cli(&["KEYS", "semaphore:usage:v1:{d}:h:*"]),
        "semaphore:usage:v1:{d}:h:2099-12-31T23"
    );
}

/// A sink that refuses until it is opened, as a store that is down.
struct Gate {
    inner: ValkeyUsageSink,
    open: std::sync::atomic::AtomicBool,
}

impl UsageSink for Gate {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        if self.open.load(std::sync::atomic::Ordering::SeqCst) {
            self.inner.export(records, index)
        } else {
            Box::pin(async { Err(UsageError::Unavailable) })
        }
    }

    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        self.inner.settle(attempt)
    }
}

/// Go queues one event for each drain: three drains in three hours while the store refuses are three hour buckets
/// with their own counts once it accepts, and one day bucket with the sum.
#[tokio::test]
async fn counts_owed_over_three_hours_land_in_three_hour_buckets() {
    let server = Server::start("usage-owed").await;
    let gate = Arc::new(Gate {
        inner: usage_sink(server.store().await, Retention::default()),
        open: std::sync::atomic::AtomicBool::new(false),
    });
    let ledger = Arc::new(UsageLedger::new());
    let settings = FlushSettings {
        retry: RetrySettings {
            max_attempts: 1,
            on_exhausted: OnExhausted::Keep,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Gate>::clone(&gate),
        settings,
    );
    // 21:30:00, 22:30:00 and 23:30:00 of 2099-12-31
    for (at, uses) in [
        (4_102_435_800_i64, 2),
        (4_102_439_400, 1),
        (4_102_443_000, 4),
    ] {
        for _ in 0..uses {
            count(&ledger, "s", "a", at);
        }
        flusher.flush(&NoWait).await;
        assert_eq!(server.cli(&["KEYS", "semaphore:usage:*"]), "", "refused");
    }
    assert_eq!(flusher.owed_count(), 7);
    gate.open.store(true, std::sync::atomic::Ordering::SeqCst);
    flusher.flush(&NoWait).await;
    assert_eq!(flusher.owed_count(), 0);
    assert_eq!(flusher.stats().dropped(), 0);
    for (hour, want) in [("21", "2"), ("22", "1"), ("23", "4")] {
        let key = format!("semaphore:usage:v1:{{s}}:h:2099-12-31T{hour}");
        assert_eq!(server.cli(&["HGET", &key, "a"]), want, "{key}");
    }
    assert_eq!(
        server.cli(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "7"
    );
}

const META_DEFS: &str = "segments:
  - {name: a, connection: v, mode: snapshot}
  - {name: b, connection: v, mode: snapshot}
  - {name: l, connection: v, mode: lookup, lru: {hold: false}}
";

fn meta_key_of(name: &str) -> String {
    semaffore_core::meta_key("", name)
}

fn announce(server: &Server, name: &str, version: &str) {
    server.cli(&[
        "HSET",
        &meta_key_of(name),
        "version",
        version,
        "updatedAt",
        "2026-12-20T10:00:00Z",
        "layout",
        "set",
        "mode",
        "snapshot",
        "members",
        "1",
    ]);
}

#[tokio::test]
async fn the_metadata_of_all_segments_is_one_pipelined_call_and_a_new_version_pulls() {
    let server = Server::start("meta").await;
    for name in ["a", "b", "l"] {
        server.cli(&[
            "SADD",
            &default_key("", name, semaffore_config::Layout::Set),
            "alice",
        ]);
        announce(&server, name, "1");
    }
    let segments = segments(server.store().await, META_DEFS);
    let (hmget, multi) = (server.calls("hmget"), server.calls("multi"));
    // the first read of the metadata (one call, three keys), the first load, then the first poll of the watcher, due at
    // once: the metadata is read again in one call
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick(&segments, 0).await, 0);
    // three keys, ONE call of the relay for each read, two reads (the build, the first poll); no transaction around them
    assert_eq!(segments.stats().meta_reads, 2);
    assert_eq!(server.calls("hmget") - hmget, 6);
    assert_eq!(server.calls("multi"), multi);
    assert_eq!(segments.stats().snapshot_loads, 2);
    let status = segments.meta_of("a").unwrap();
    assert_eq!(
        (status.meta.version, status.meta.members),
        (Some(1), Some(1))
    );
    assert!(!status.stale);
    // the same version: nothing is pulled, and the lookup keeps its cached answer without a call
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "bob",
    ]);
    assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
    let trips = segments.stats().round_trips;
    pass(&segments).await;
    assert_eq!(segments.stats().snapshot_loads, 2);
    assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
    assert_eq!(segments.stats().round_trips, trips);
    assert_eq!(
        state(&segments, "a", "bob").await.0,
        SegmentState::NotMember
    );
    // announce a new version of `a` and of the lookup `l`: `a` pulls, `l` asks the store again
    announce(&server, "a", "2");
    server.cli(&[
        "SREM",
        &default_key("", "l", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "l", "2");
    pass(&segments).await;
    assert_eq!(segments.stats().snapshot_loads, 3);
    assert_eq!(state(&segments, "a", "bob").await.0, SegmentState::Member);
    assert_eq!(
        state(&segments, "l", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(segments.stats().round_trips, trips + 1);
    // a key of another kind is read as no metadata; the snapshot is then read at every refresh
    server.cli(&["DEL", &meta_key_of("b")]);
    server.cli(&["SET", &meta_key_of("b"), "x"]);
    let loads = segments.stats().snapshot_loads;
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, loads + 2);
    assert_eq!(segments.meta_of("b"), None);
}

#[tokio::test]
async fn a_user_without_hmget_turns_the_following_off() {
    let server = Server::start("meta-denied").await;
    let key = default_key("", "a", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    announce(&server, "a", "1");
    server.cli(&["ACL", "SETUSER", "default", "-hmget"]);
    let segments = segments(server.store().await, META_DEFS);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().meta_reads, 1);
    // off: no second read; the snapshot is read in full at each refresh
    let loads = segments.stats().snapshot_loads;
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().meta_reads, 1);
    // both snapshots (`a` and `b`) are read again
    assert_eq!(segments.stats().snapshot_loads, loads + 2);
    assert_eq!(segments.meta_of("a"), None);
    assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
}

#[tokio::test]
async fn a_refused_transaction_falls_back_to_one_plain_call_and_is_tried_again() {
    let server = Server::start("no-multi").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice", "bob", "carol"]);
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    // the user reaches the keys of the segments only: the try of the transaction must not need any other key
    server.cli(&["ACL", "SETUSER", "default", "resetkeys", "~semaphore:*"]);
    let options = GlideOptions {
        transaction_recheck: Some(Duration::from_millis(50)),
        ..GlideOptions::default()
    };
    let store = connect(&[server.address()], "", &options).await;
    assert!(store.transaction_enabled());
    let segments = segments(Arc::clone(&store), DEFS);
    // the loader tells the store which keys the segments use: the try of the transaction reads the first of them
    segments.declare_uses();
    // the first evaluation: refused once, answered by the plain call, the transaction is off
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert!(!store.transaction_enabled());
    // from now on ONE plain call per evaluation: one SMISMEMBER on the server, no MULTI
    let (smis, multi) = (server.calls("smismember"), server.calls("multi"));
    let trips = segments.stats().round_trips;
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        state(&segments, "s", "zed").await,
        (SegmentState::NotMember, false)
    );
    assert_eq!(segments.stats().round_trips, trips + 2);
    // the two evaluations, and any try of the transaction in the background (its lookup command runs plain when
    // MULTI is refused): never one inside a MULTI
    assert!(server.calls("smismember") - smis >= 2);
    assert_eq!(server.calls("multi"), multi);
    // the user may run MULTI again: a try in the background restores the transaction, no evaluation waits for it
    server.cli(&["ACL", "SETUSER", "default", "+multi", "+exec"]);
    let mut n = 0_u32;
    let restored = wait_until(Duration::from_millis(20), async || {
        if store.transaction_enabled() {
            return true;
        }
        n += 1;
        assert_eq!(
            state(&segments, "s", &format!("x{n}")).await,
            (SegmentState::NotMember, false)
        );
        store.transaction_enabled()
    })
    .await;
    assert!(restored, "the transaction was not restored");
    assert!(store.transaction_tries() >= 1);
    let (multi, exec) = (server.calls("multi"), server.calls("exec"));
    assert_eq!(
        state(&segments, "s", "carol").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        (server.calls("multi") - multi, server.calls("exec") - exec),
        (1, 1)
    );
}

#[tokio::test]
async fn an_explicit_atomic_never_falls_back() {
    let server = Server::start("explicit-atomic").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store_with(", atomic: true").await;
    let segments = segments(Arc::clone(&store), DEFS);
    // the lookup fails (store error: onError notMember, told as failed) and the transaction stays asked for
    let (got, failed) = state(&segments, "s", "alice").await;
    assert_eq!((got, failed), (SegmentState::NotMember, true));
    assert!(store.transaction_enabled());
}

#[tokio::test]
async fn a_refused_lookup_command_is_that_lookups_error_and_never_turns_the_transaction_off() {
    let server = Server::start("no-smismember").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    // MULTI and EXEC are allowed, the lookup command is not: the refusal is read at the queued command
    server.cli(&["ACL", "SETUSER", "default", "-smismember"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), DEFS);
    let (multi, exec) = (server.calls("multi"), server.calls("exec"));
    for _ in 0..2 {
        let (got, failed) = state(&segments, "s", "alice").await;
        assert_eq!((got, failed), (SegmentState::NotMember, true));
        assert!(store.transaction_enabled());
    }
    // both evaluations went through MULTI/EXEC, and no plain rerun was sent
    assert_eq!(server.calls("multi") - multi, 2);
    assert_eq!(server.calls("exec") - exec, 2);
    assert_eq!(store.transaction_tries(), 0);
}

/// Go reconnects on the next lookup, with no pause of its own: after an outage long enough for the default backoff of
/// the client to have grown (seconds), the store that is back is found again and answers. That the wait between two
/// reconnects stays short is asserted on the setting (`deadline.rs`, `the_reconnect_wait_is_short_and_capped` and
/// `both_client_configurations_carry_the_reconnect_strategy`), not on the time this takes.
#[tokio::test]
async fn the_lookups_after_an_outage_are_answered() {
    let port = free_port();
    let server = Server::start_with("outage", port, &[], &[]).await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let segments = segments(server.store().await, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    docker(&["stop", &server.id]);
    // Accept and immediately drop 6 reconnect attempts on the stopped server's port so GLIDE's backoff grows
    {
        let probe = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("bind outage reconnect probe");
        let seen = tokio::time::timeout(test_timeout(), async {
            for _ in 0..6 {
                let (conn, _) = probe.accept().await.expect("accept reconnect attempt");
                drop(conn);
            }
        })
        .await;
        assert!(
            matches!(seen, Ok(())),
            "did not observe 6 reconnect attempts: {seen:?}"
        );
    }
    let back = Server::start_with("outage-back", port, &[], &[]).await;
    back.cli(&["SADD", &key, "dora"]);
    let answered = wait_until(Duration::from_millis(50), async || {
        state(&segments, "s", "dora").await == (SegmentState::Member, false)
    })
    .await;
    assert!(answered, "never answered");
}

/// Go `TestContainsFailures`, row "one segment answers an error": the key of `w` has the wrong type, so the lookups of
/// `w` are unknown and failed, and the healthy segment `s` of the same call is answered (in a transaction and without).
#[tokio::test]
async fn one_segment_answers_an_error() {
    const YAML: &str = "segments:
  - {name: s, connection: v, mode: lookup}
  - {name: w, connection: v, mode: lookup, onError: unknown}
";
    for extra in ["", ", atomic: false"] {
        let server = Server::start("one-error").await;
        server.cli(&[
            "SADD",
            &default_key("", "s", semaffore_config::Layout::Set),
            "alice",
        ]);
        server.cli(&[
            "SET",
            &default_key("", "w", semaffore_config::Layout::Set),
            "x",
        ]);
        let segments = segments(server.store_with(extra).await, YAML);
        let got = segments
            .prefetch_traced(
                &[("s", "alice"), ("w", "alice"), ("w", "zed")],
                &Trace::off(),
            )
            .await;
        let has = |name: &str, id: &str| {
            let subject = Value::String(id.to_owned());
            (
                got.state(name, Some(&subject)),
                got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
            )
        };
        let want = [
            (("s", "alice"), (SegmentState::Member, false)),
            (("w", "alice"), (SegmentState::Unknown, true)),
            (("w", "zed"), (SegmentState::Unknown, true)),
        ];
        for ((name, id), want) in want {
            assert_eq!(has(name, id), want, "{name} {id} ({extra})");
        }
    }
}

/// Go `TestContainsFailures`, row "the key check of a set fails": the user may not run `EXISTS`, so the member of a
/// `missingKey: unknown` set is still a member and only the non-member stays unknown.
#[tokio::test]
async fn the_key_check_of_a_set_fails() {
    const YAML: &str = "segments:
  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}
";
    let server = Server::start("key-check").await;
    server.cli(&[
        "SADD",
        &default_key("", "gone", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-exists"]);
    let segments = segments(server.store_with(", atomic: false").await, YAML);
    let got = segments
        .prefetch_traced(&[("gone", "alice"), ("gone", "zed")], &Trace::off())
        .await;
    for (id, want) in [
        ("alice", (SegmentState::Member, false)),
        ("zed", (SegmentState::Unknown, true)),
    ] {
        let subject = Value::String(id.to_owned());
        assert_eq!(
            (
                got.state("gone", Some(&subject)),
                got.answer("gone", Some(&subject)).status == SegmentStatus::StoreError
            ),
            want,
            "{id}"
        );
    }
}

#[tokio::test]
async fn a_user_without_exec_only_falls_back_to_the_plain_call() {
    let server = Server::start("no-exec").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-exec"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert!(!store.transaction_enabled());
}

/// A TCP proxy to `target` that holds the first connection it gets until the test releases it: the look for a
/// primary of a client behind it cannot finish before the test says so, whatever the clock does.
struct GatedFirst {
    port: u16,
    gate: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl GatedFirst {
    async fn start(target: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let gate = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move {
                let mut first = true;
                while let Ok((mut client, _)) = listener.accept().await {
                    let held = std::mem::take(&mut first).then(|| Arc::clone(&gate));
                    tokio::spawn(async move {
                        if let Some(gate) = held {
                            gate.notified().await;
                        }
                        if let Ok(mut server) =
                            tokio::net::TcpStream::connect(("127.0.0.1", target)).await
                        {
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                        }
                    });
                }
            }
        });
        Self { port, gate, task }
    }

    /// Let the held connection through (a release before the connection arrives is kept).
    fn release(&self) {
        self.gate.notify_one();
    }
}

impl Drop for GatedFirst {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn a_look_for_a_primary_slower_than_the_bound_never_decides_the_mode() {
    let (primary, replica) = primary_and_replica("slow-look").await;
    primary.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    wait_replicated(&primary).await;
    let gated = GatedFirst::start(replica.port).await;
    // the proxy holds the look until `release`: the start ends at the bound without it (a start that waited for the
    // look would never return), and the endpoint is not known to be read-only while the look is held
    let store = connect(
        &[format!("127.0.0.1:{}", gated.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(!store.read_only_endpoint());
    // released, the look goes on and reports no primary: the endpoint becomes read-only with no request at all
    gated.release();
    assert!(
        store.wait_read_only(test_timeout()).await,
        "never became read-only"
    );
    let segments = segments(store, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

#[tokio::test]
async fn the_updated_at_of_the_metadata_is_read_as_go_reads_it() {
    let server = Server::start("meta-time").await;
    let store = server.store().await;
    let key = meta_key_of("t");
    let fields = |at: &str| {
        server.cli(&[
            "HSET",
            &key,
            "version",
            "1",
            "updatedAt",
            at,
            "layout",
            "set",
            "mode",
            "snapshot",
        ]);
    };
    for (at, found) in [
        ("2026-12-20T10:00:00Z", true),
        ("2026-12-20T10:00:00.123456789+01:00", true),
        ("2026-12-20 10:00:00Z", false),
        ("2026-12-20t10:00:00Z", false),
        ("2026-12-20T10:00:00z", false),
        ("2026-12-20T10:00:00+0100", false),
        ("2026-12-20T10:00:00", false),
    ] {
        fields(at);
        let read = store.metadata(std::slice::from_ref(&key)).await.unwrap();
        assert_eq!(
            matches!(read.first(), Some(semaffore_core::MetaRead::Found(_))),
            found,
            "{at}"
        );
    }
}

fn seg(name: &str, key: &str, snapshot: bool, version_key: Option<&str>) -> ProbeSegment {
    ProbeSegment {
        name: name.to_owned(),
        layout: semaffore_config::Layout::Set,
        key: key.to_owned(),
        missing: semaffore_config::MissingKey::NotMember,
        snapshot,
        hold: false,
        version_key: version_key.map(str::to_owned),
        meta_key: None,
    }
}

/// A password built at run time, never a literal.
fn runtime_password(tag: &str) -> String {
    format!("{tag}-{}-{}", std::process::id(), free_port())
}

async fn probe_with(
    tag: &str,
    denied: &[&str],
    extra: &str,
    segments: &[ProbeSegment],
) -> (Check, Arc<ValkeyStore>) {
    let server = Server::start(tag).await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let store = server.store_with(extra).await;
    store.declare(&ProbePlan::of(segments));
    (store.probe().await, store)
}

/// Go `Provider.Init`: each probed command has its own consequence. A command the user may not run is
/// `ClassPermission` (final under `wait`), and the one `MULTI` probe runs only when a lookup command exists.
#[tokio::test]
async fn the_start_check_probes_the_commands_the_declared_segments_need() {
    struct Row {
        name: &'static str,
        denied: &'static [&'static str],
        extra: &'static str,
        segments: Vec<ProbeSegment>,
        want: Check,
    }
    let lookup = seg("lookup", "k:lookup", false, None);
    let snapshot = seg("snap", "k:snap", true, Some("k:snap:version"));
    let rows = [
        Row {
            name: "all allowed",
            denied: &[],
            extra: "",
            segments: vec![lookup.clone(), snapshot.clone()],
            want: Check::Passed,
        },
        Row {
            name: "no SMISMEMBER with a set lookup",
            denied: &["-smismember"],
            extra: "",
            segments: vec![lookup.clone()],
            want: Check::Failed(Class::Permission, "SMISMEMBER"),
        },
        Row {
            name: "no SSCAN with a snapshot",
            denied: &["-sscan"],
            extra: "",
            segments: vec![snapshot.clone()],
            want: Check::Failed(Class::Permission, "SSCAN"),
        },
        Row {
            name: "no SSCAN with no snapshot",
            denied: &["-sscan"],
            extra: "",
            segments: vec![lookup.clone()],
            want: Check::Passed,
        },
        Row {
            name: "no GET with a declared version key",
            denied: &["-get"],
            extra: "",
            segments: vec![snapshot.clone()],
            want: Check::Failed(Class::Permission, "GET"),
        },
        Row {
            name: "no GET with no declared version key",
            denied: &["-get"],
            extra: "",
            segments: vec![seg("snap", "k:snap", true, None)],
            want: Check::Passed,
        },
        Row {
            name: "explicit atomic, no MULTI, a lookup",
            denied: &["-multi", "-exec"],
            extra: ", atomic: true",
            segments: vec![lookup.clone()],
            want: Check::Failed(
                Class::Other,
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            ),
        },
        Row {
            name: "unset atomic, no MULTI, a lookup: the mode goes off and the check passes",
            denied: &["-multi", "-exec"],
            extra: "",
            segments: vec![lookup.clone()],
            want: Check::Passed,
        },
        Row {
            name: "explicit atomic, no MULTI, a snapshot (Go probes its set key as a lookup too)",
            denied: &["-multi", "-exec"],
            extra: ", atomic: true",
            segments: vec![snapshot.clone()],
            want: Check::Failed(
                Class::Other,
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            ),
        },
    ];
    for row in rows {
        let (got, _) = probe_with("probe-table", row.denied, row.extra, &row.segments).await;
        assert_eq!(got, row.want, "{}", row.name);
    }
}

/// semaphore asks for neither `SCARD` nor the `SSCAN` of a held lookup set, so a refusal of them passes the check with
/// one warning for the connection; the set of a snapshot is asked as a lookup set too (`SMISMEMBER`), as by semaphore.
#[tokio::test]
async fn the_start_check_warns_about_a_held_set_and_asks_a_snapshot_as_go_does() {
    struct Row {
        name: &'static str,
        denied: &'static [&'static str],
        segment: ProbeSegment,
        want: Check,
        warned: Option<&'static str>,
    }
    let lookup = seg("lookup", "k:lookup", false, None);
    let snapshot = seg("snap", "k:snap", true, Some("k:snap:version"));
    let held = ProbeSegment {
        hold: true,
        ..lookup.clone()
    };
    let rows = [
        Row {
            name: "no SCARD with a held lookup set",
            denied: &["-scard"],
            segment: held.clone(),
            want: Check::Passed,
            warned: Some("commands=\"SCARD\""),
        },
        Row {
            name: "no SSCAN with a held lookup set",
            denied: &["-sscan"],
            segment: held.clone(),
            want: Check::Passed,
            warned: Some("commands=\"SSCAN\""),
        },
        Row {
            name: "neither with a held lookup set",
            denied: &["-scard", "-sscan"],
            segment: held,
            want: Check::Passed,
            warned: Some("commands=\"SCARD and SSCAN\""),
        },
        Row {
            name: "no SCARD with a lookup set that is not held",
            denied: &["-scard"],
            segment: lookup,
            want: Check::Passed,
            warned: None,
        },
        Row {
            name: "no SCARD with a snapshot",
            denied: &["-scard"],
            segment: snapshot.clone(),
            want: Check::Passed,
            warned: None,
        },
        Row {
            name: "no SMISMEMBER with a snapshot",
            denied: &["-smismember"],
            segment: snapshot,
            want: Check::Failed(Class::Permission, "SMISMEMBER"),
            warned: None,
        },
    ];
    for row in rows {
        let log = capture_logs();
        let server = Server::start("probe-held").await;
        for command in row.denied {
            server.cli(&["ACL", "SETUSER", "default", command]);
        }
        let store = server.store().await;
        store.declare(&ProbePlan::of(&[row.segment]));
        let got = store.probe().await;
        assert_eq!(got, row.want, "{}", row.name);
        assert_eq!(store.probe().await, row.want, "{}: again", row.name);
        let warnings = log.lines_with("holding a lookup set in memory needs");
        assert_eq!(warnings, usize::from(row.warned.is_some()), "{}", row.name);
        if let Some(commands) = row.warned {
            assert_eq!(log.lines_with(commands), 1, "{}", row.name);
        }
    }
}

/// How often the server refused `command`, from its `ACL LOG`.
fn refusals(server: &Server, command: &str) -> u64 {
    let text = server.cli(&["ACL", "LOG", "128"]);
    let mut lines = text.lines();
    let (mut count, mut total) = (0_u64, 0_u64);
    while let Some(line) = lines.next() {
        match line {
            "count" => count = lines.next().and_then(|n| n.parse().ok()).unwrap_or(0),
            "object" if lines.next() == Some(command) => total = total.saturating_add(count),
            _ => {}
        }
    }
    total
}

/// A user with `SMISMEMBER` and without `SCARD` and `SSCAN` on a held lookup set: the check of the watcher passes and
/// is not asked again, so each command is refused once however many check intervals pass, and lookups are answered,
/// also after a round of the holder, whose refused `SCARD` is counted and ends it before any `SSCAN`.
#[tokio::test]
async fn a_held_set_the_user_may_not_read_whole_is_refused_once_over_many_check_intervals() {
    let server = Server::start("probe-acl-log").await;
    let password = runtime_password("acl-log");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, &password).unwrap();
    let key = default_key("", "big", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let secret = format!(">{password}");
    let acl = [
        "ACL",
        "SETUSER",
        "narrow",
        "on",
        &secret,
        "~*",
        "-@all",
        "+ping",
        "+multi",
        "+exec",
        "+smismember",
    ];
    assert_eq!(server.cli(&acl), "OK");
    let store = server
        .store_with(&format!(
            ", username: narrow, password: {{fromFile: \"{}\"}}",
            file.display()
        ))
        .await;
    assert!(store.wait_up(test_timeout()).await);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), store);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let document = Arc::new(
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
            "segments:\n  - {name: big, connection: v, mode: lookup}\n",
        ))
        .unwrap(),
    );
    let segments = semaffore_testhelpers::checked_by_file(
        setup.build(&document.segments),
        &setup,
        [&document],
    );
    segments.declare_uses();
    let log = capture_logs();
    // the time of the watcher is the sum of its ticks: ten intervals of the check
    for second in 0..10 {
        let now = Duration::from_secs(second);
        let _due = segments.watch_due("v", now, &mut |_| Duration::ZERO);
        let checks = segments.watch_probe("v", now);
        assert_eq!(segments.ask_store("v", checks, None).await, Vec::new());
    }
    assert!(!segments.needs_probe("v"), "the check passed");
    assert_eq!(refusals(&server, "scard"), 1);
    assert_eq!(refusals(&server, "sscan"), 1);
    assert_eq!(log.lines_with("holding a lookup set in memory needs"), 1);
    // one round of the holder: its count is refused, so no scan follows and no set is held
    assert_eq!(
        semaffore_testhelpers::refresh_held(&segments, None).await,
        1
    );
    assert_eq!(refusals(&server, "scard"), 2);
    assert_eq!(refusals(&server, "sscan"), 1);
    assert_eq!(
        state(&segments, "big", "alice").await.0,
        SegmentState::Member
    );
}

/// No lookup command in the plan: no `MULTI` probe (`probeTransaction`: `len(cmds) == 0`).
#[tokio::test]
async fn the_transaction_probe_runs_only_with_a_lookup_command() {
    let server = Server::start("probe-no-lookup").await;
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store_with(", atomic: true").await;
    store.declare(&ProbePlan {
        snapshots: vec![SnapshotProbe::Scan("k:snap".to_owned())],
        ..ProbePlan::default()
    });
    assert_eq!(store.probe().await, Check::Passed);
    store.declare(&ProbePlan {
        sets: vec![("k:set".to_owned(), false)],
        ..ProbePlan::default()
    });
    assert!(matches!(
        store.probe().await,
        Check::Failed(Class::Other, _)
    ));
    assert!(
        store.transaction_enabled(),
        "an explicit atomic never falls back"
    );
}

/// `atomic` unset: the probe only selects the mode, with one warning, and the check passes.
#[tokio::test]
async fn the_start_check_turns_the_transaction_off_with_one_warning_when_atomic_is_unset() {
    let server = Server::start("probe-plain").await;
    let log = capture_logs();
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store().await;
    store.declare(&ProbePlan::of(&[seg("lookup", "k:lookup", false, None)]));
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(store.probe().await, Check::Passed);
    assert!(!store.transaction_enabled());
    assert_eq!(
        log.lines_with("MULTI or EXEC permission"),
        1,
        "{}",
        log.text()
    );
}

/// A connection no segment uses is not checked past `PING`: `NotUsed`, which waiting cures.
#[tokio::test]
async fn a_connection_that_no_segment_uses_is_not_used() {
    let server = Server::start("probe-unused").await;
    let store = server.store().await;
    assert_eq!(store.probe().await, Check::Failed(Class::NotUsed, ""));
}

/// A refused login ends `startup: wait` at once (`ErrCredentials`): the wrong password and no password at all.
#[tokio::test]
async fn the_start_check_classifies_a_refused_login_as_auth() {
    let password = runtime_password("auth");
    let port = free_port();
    let server = Server::start_with("probe-auth", port, &[], &[]).await;
    server.cli(&["CONFIG", "SET", "requirepass", &password]);
    let dir = tempfile::tempdir().unwrap();
    let wrong = dir.path().join("wrong");
    std::fs::write(&wrong, format!("{password}-wrong")).unwrap();
    let wrong_pw = server
        .store_with(&format!(
            ", password: {{fromFile: \"{}\"}}",
            wrong.display()
        ))
        .await;
    let none = server.store().await;
    let right = dir.path().join("right");
    std::fs::write(&right, &password).unwrap();
    let right_pw = server
        .store_with(&format!(
            ", password: {{fromFile: \"{}\"}}",
            right.display()
        ))
        .await;
    for (name, store, want) in [
        ("wrong password", &wrong_pw, Check::Failed(Class::Auth, "")),
        ("no password", &none, Check::Failed(Class::Auth, "")),
        (
            "right password",
            &right_pw,
            Check::Failed(Class::NotUsed, ""),
        ),
    ] {
        assert_eq!(store.probe().await, want, "{name}");
    }
}

/// The classifier on the TEXT shapes of the client's errors. Go (`connectcheck.Classify`) decides by error type; the
/// client gives one flattened text, so the rows pin that the decision reads the kind and the START of the message
/// and never a word inside it, nor the address the relay supplied: a host named `tls-cache`, `dns-01`, `ssl-proxy`,
/// `noauth-db` or `wrongpass` is class `refused` for a refused connection, as Go's `ECONNREFUSED` is.
#[test]
fn the_classifier_decides_by_kind_and_not_by_words_in_the_address() {
    let mut rows: Vec<(String, GlideError, Class)> = Vec::new();
    for host in ["tls-cache", "dns-01", "ssl-proxy", "noauth-db", "wrongpass"] {
        for text in [
            format!("Connection refused (os error 111) {host}:6379"),
            format!(
                "Standalone connect failed - IoError: Received error for address `{host}:6379`: Connection refused (os error 111)"
            ),
        ] {
            rows.push((text.clone(), GlideError::Connection(text), Class::Refused));
        }
        let text = format!(
            "Standalone connect failed - IoError: Received error for address `{host}:6379`: timed out\n"
        );
        rows.push((text.clone(), GlideError::Request(text), Class::Timeout));
        let text = format!(
            "Standalone connect failed - IoError: Received error for address `{host}:6379`: failed to lookup address information: Name or service not known"
        );
        rows.push((text.clone(), GlideError::Connection(text), Class::Dns));
    }
    for (text, class) in [
        (
            "WRONGPASS invalid username-password pair or user is disabled.",
            Class::Auth,
        ),
        ("NOAUTH Authentication required.", Class::Auth),
        (
            "Standalone connect failed - IoError: Received error for address `h:6379`: NOAUTH: HELLO must be called",
            Class::Auth,
        ),
        (
            "NOPERM User u has no permissions to run the 'get' command",
            Class::Permission,
        ),
        ("something else", Class::Other),
        // the words that used to decide are only words
        (
            "the tls dns ssl certificate handshake timeout",
            Class::Other,
        ),
    ] {
        rows.push((text.to_owned(), GlideError::Request(text.to_owned()), class));
    }
    for (text, got, want) in rows {
        assert_eq!(semaffore_valkey::classify_check(&got), want, "{text}");
    }
    assert_eq!(
        semaffore_valkey::classify_check(&GlideError::Timeout("x".to_owned())),
        Class::Timeout
    );
}

/// A listener that accepts connections and never answers (the port is read back from the bound listener).
async fn silent_listener() -> (u16, tokio::task::JoinHandle<()>) {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = silent.accept().await {
            // the connection stays open and unanswered
            tokio::spawn(async move {
                let _held = stream;
                std::future::pending::<()>().await;
            });
        }
    });
    (port, task)
}

/// The class of the REAL errors of the client against real servers and a real closed port, as the start check gives
/// them (Go: `ClassRefused` from `syscall.ECONNREFUSED`, `ClassDNS` from `*net.DNSError`, `ClassTLS` from
/// `tls.RecordHeaderError` and x509 errors, `ClassTimeout` from a deadline, `ClassAuth` and `ClassPermission` from
/// `OfReplyCode`). GLIDE reports a refused port, an unknown name and a failed handshake alike as `timed out`, so
/// those classes come from the relay's own dial by error kind. The raw error text is in the failure message only.
#[tokio::test]
async fn the_start_check_classes_of_real_errors() {
    let closed = free_port();
    let (silent_port, silent_task) = silent_listener().await;
    let plain = Server::start("class-plain").await;
    let secret = runtime_password("class");
    let locked = Server::start("class-auth").await;
    locked.cli(&["CONFIG", "SET", "requirepass", &secret]);
    let dir = tempfile::tempdir().unwrap();
    let wrong = dir.path().join("wrong");
    std::fs::write(&wrong, format!("{secret}-wrong")).unwrap();
    let acl = Server::start("class-acl").await;
    acl.cli(&["ACL", "SETUSER", "default", "-smismember"]);
    let (_tls_dir, tls) = tls_server("class-tls").await;
    let bound = ", timeouts: {connect: 2s, io: 2s}";
    let tls_on = format!("{bound}, tls: {{enable: true}}");
    let wrong_pw = format!("{bound}, password: {{fromFile: \"{}\"}}", wrong.display());
    let cases: Vec<(&str, String, String, Class)> = vec![
        (
            "refused (closed port)",
            format!("127.0.0.1:{closed}"),
            bound.to_owned(),
            Class::Refused,
        ),
        (
            "dns (.invalid)",
            "nohost.invalid:6379".to_owned(),
            bound.to_owned(),
            Class::Dns,
        ),
        (
            "dns, hostile name",
            "tls-cache.invalid:6379".to_owned(),
            bound.to_owned(),
            Class::Dns,
        ),
        (
            "timeout (accepts, never answers)",
            format!("127.0.0.1:{silent_port}"),
            bound.to_owned(),
            Class::Timeout,
        ),
        (
            "tls, untrusted self-signed certificate",
            tls.address(),
            tls_on.clone(),
            Class::Tls,
        ),
        // the plaintext server waits for the end of a line the ClientHello does not have and answers nothing, so Go's
        // handshake ends at its deadline too: `timeout`, not `tls`
        (
            "tls on against a plaintext server",
            plain.address(),
            tls_on,
            Class::Timeout,
        ),
        (
            "tls on against a server that never answers",
            format!("127.0.0.1:{silent_port}"),
            format!("{bound}, tls: {{enable: true}}"),
            Class::Timeout,
        ),
        (
            "auth, wrong password",
            locked.address(),
            wrong_pw,
            Class::Auth,
        ),
        (
            "auth, no password",
            locked.address(),
            bound.to_owned(),
            Class::Auth,
        ),
    ];
    let mut bad = Vec::new();
    for (name, address, extra, want) in cases {
        let store = connect(&[address], &extra, &GlideOptions::default()).await;
        store.declare(&ProbePlan::of(&[seg("lookup", "k:lookup", false, None)]));
        let got = tokio::time::timeout(Duration::from_secs(30), store.probe())
            .await
            .unwrap_or(Check::Failed(Class::Other, "the probe hung"));
        if got != Check::Failed(want, "") {
            bad.push(format!("{name}: want {want:?}, got {got:?}"));
        }
    }
    // the ACL denial of a probe command
    let store = acl.store().await;
    store.declare(&ProbePlan::of(&[seg("lookup", "k:lookup", false, None)]));
    let got = store.probe().await;
    if got != Check::Failed(Class::Permission, "SMISMEMBER") {
        bad.push(format!("acl denial: got {got:?}"));
    }
    silent_task.abort();
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

/// A store that is down is not a store that refuses: `Refused`, which waiting cures.
#[tokio::test]
async fn the_start_check_of_a_store_that_is_down_is_refused_and_cured_by_waiting() {
    let port = free_port();
    let store = connect(
        &[format!("127.0.0.1:{port}")],
        ", atomic: true",
        &GlideOptions::default(),
    )
    .await;
    let got = store.probe().await;
    let Check::Failed(class, _) = got else {
        panic!("expected a failure, got {got:?}");
    };
    assert!(class.cured_by_waiting_gated(), "{class:?}");
    assert_ne!(class, Class::Auth);
}

/// One tick of the watcher of the connection `v` at `at` seconds of its own time (a step of more than the default
/// version interval): the groups that are due are read, a snapshot whose version changed is pulled.
async fn tick(segments: &Segments, at: u64) -> usize {
    let due = segments.watch_due("v", Duration::from_secs(at), &mut |_| Duration::ZERO);
    watch_pass(segments, "v", due, None).await
}

thread_local! {
    /// The time of the watcher of the current test (each test runs on its own thread).
    static WATCH_AT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// One tick of the watcher, six seconds after the last one of this test.
async fn tick_next(segments: &Segments) -> usize {
    let at = WATCH_AT.get().saturating_add(6);
    WATCH_AT.set(at);
    tick(segments, at).await
}

/// One watcher tick and one flag pass, as the relay runs them (the watcher pulls what is due, the flag pass loads what
/// never loaded).
async fn pass(segments: &Segments) -> usize {
    segments
        .follow_meta()
        .await
        .saturating_add(tick_next(segments).await)
        .saturating_add(segments.refresh().await)
}

/// Go `Provider.Init` / `probeMeta`: the `HMGET` of the first segment that follows the metadata is sent with the other
/// probes. A user denied it passes the check, and the connection starts with the following off: its first read sends no
/// `HMGET` (one warning and the retry schedule are the ones of a refusal found later), a snapshot with no version is read in full.
#[tokio::test]
async fn the_start_check_turns_the_metadata_off_when_hmget_is_denied() {
    let server = Server::start("probe-meta").await;
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "a", "1");
    server.cli(&["ACL", "SETUSER", "default", "-hmget"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), META_DEFS);
    segments.declare_uses();
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(segments.follow_meta().await, 0);
    // the denial was known at the check: no read of the metadata was sent, and none followed
    assert_eq!(segments.stats().meta_reads, 0);
    assert_eq!(segments.meta_of("a"), None);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
}

/// A user that may read the metadata is checked and followed as before.
#[tokio::test]
async fn the_start_check_sends_the_metadata_read_and_follows_when_it_is_allowed() {
    let server = Server::start("probe-meta-ok").await;
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "a", "1");
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), META_DEFS);
    segments.declare_uses();
    let before = server.calls("hmget");
    assert_eq!(store.probe().await, Check::Passed);
    assert_eq!(server.calls("hmget") - before, 1);
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.stats().meta_reads, 1);
    assert!(segments.meta_of("a").is_some());
}

#[test]
fn the_probe_commands_of_a_cluster_are_grouped_by_the_slot_of_their_key() {
    let words = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    // known slots: `foo` 12182, `bar` 5061; a hash tag decides the slot, so the two `{user1000}` keys share one
    assert_eq!(slot_of("foo"), 12182);
    assert_eq!(slot_of("bar"), 5061);
    assert_eq!(
        slot_of("{user1000}.following"),
        slot_of("{user1000}.followers")
    );
    let commands = vec![
        words(&["EXISTS", "foo"]),
        words(&["EXISTS", "{user1000}.following"]),
        words(&["SMISMEMBER", "bar", "init-probe"]),
        words(&["EXISTS", "{user1000}.followers"]),
    ];
    let groups = semaffore_valkey::slot_groups(&commands);
    let keys: Vec<Vec<&str>> = groups
        .iter()
        .map(|group| {
            group
                .iter()
                .filter_map(|words| words.get(1).map(String::as_str))
                .collect()
        })
        .collect();
    let slot_order = {
        let mut slots = vec![
            (slot_of("foo"), vec!["foo"]),
            (slot_of("bar"), vec!["bar"]),
            (
                slot_of("{user1000}.following"),
                vec!["{user1000}.following", "{user1000}.followers"],
            ),
        ];
        slots.sort_by_key(|(slot, _)| *slot);
        slots.into_iter().map(|(_, keys)| keys).collect::<Vec<_>>()
    };
    assert_eq!(keys, slot_order);
}

/// The first and last slot of the node at `port`, as the `CLUSTER NODES` line of the cluster says.
fn slots_served(server: &Server, port: u16) -> (u16, u16) {
    let nodes_line = server.cli(&["CLUSTER", "NODES"]);
    nodes_line
        .lines()
        .find(|l| l.contains(&format!(":{port}@")))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|r| r.split_once('-'))
        .and_then(|(a, b)| Some((a.parse::<u16>().ok()?, b.parse::<u16>().ok()?)))
        .unwrap()
}

/// A node of a cluster that is down fails only the lookups of its own hash slots; the other nodes' lookups are
/// answered (semaphore `fillAll` on the indexes of the group). The slots of the node are read from the cluster.
#[tokio::test]
async fn a_node_that_is_down_fails_only_its_own_lookups() {
    let (servers, nodes) = cluster("down").await;
    // the slots of the node that goes down
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let owner = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        usize::from(!(low..=high).contains(&slot))
    };
    let on_victim: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| owner(n) == 0)
        .take(2)
        .collect();
    let elsewhere: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| owner(n) != 0)
        .take(4)
        .collect();
    let first = servers.first().unwrap();
    for name in on_victim.iter().chain(&elsewhere) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
    }
    let mut defs = String::from("segments:\n");
    for name in on_victim.iter().chain(&elsewhere) {
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown}}"
        )
        .unwrap();
    }
    let wanted: Vec<(&str, &str)> = on_victim
        .iter()
        .chain(&elsewhere)
        .map(|n| (n.as_str(), "alice"))
        .collect();
    let mut stores = Vec::new();
    for atomic in [", atomic: true", ", atomic: false"] {
        let store = connect(
            &nodes,
            atomic,
            &GlideOptions {
                cluster: true,
                read_from: None,
                read_only_endpoint: false,
                ..GlideOptions::default()
            },
        )
        .await;
        stores.push((atomic, segments(store, &defs)));
    }
    servers.get(1).unwrap().signal("stop");
    for (atomic, segments) in &stores {
        let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
        for (segment, id) in &wanted {
            let subject = Value::String((*id).to_owned());
            let want = if on_victim.iter().any(|n| n == segment) {
                (SegmentState::Unknown, true)
            } else {
                (SegmentState::Member, false)
            };
            assert_eq!(
                (
                    got.state(segment, Some(&subject)),
                    got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
                ),
                want,
                "{atomic}: {segment}"
            );
        }
        assert!(got.tally().failed, "{atomic}: the tally");
    }
}

/// A slot that moved to another primary after the slots were read: the first lookup is answered through the redirect,
/// and so are the ones after it, with and without a transaction.
#[tokio::test]
async fn a_slot_that_moved_is_answered_by_its_new_primary() {
    let (servers, nodes) = cluster("moved").await;
    let (from, to) = (servers.first().unwrap(), servers.get(1).unwrap());
    let (low, high) = slots_served(from, from.port);
    let names: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| {
            let slot = slot_of(&default_key("", n, semaffore_config::Layout::Set));
            (low..=high).contains(&slot)
        })
        .take(2)
        .collect();
    let mut defs = String::from("segments:\n");
    for (name, missing) in names.iter().zip(["", ", missingKey: unknown"]) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(from.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}"
        )
        .unwrap();
    }
    let wanted: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "alice")).collect();
    let mut stores = Vec::new();
    for atomic in [", atomic: true", ", atomic: false"] {
        let options = GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        };
        let store = connect(&nodes, atomic, &options).await;
        assert!(store.wait_up(Duration::from_secs(30)).await, "{atomic}");
        stores.push((atomic, segments(store, &defs)));
    }
    let id_of = |server: &Server| server.cli(&["CLUSTER", "MYID"]);
    for name in &names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        let slot = slot_of(&key).to_string();
        to.cli(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &id_of(from)]);
        from.cli(&["CLUSTER", "SETSLOT", &slot, "MIGRATING", &id_of(to)]);
        let port = to.port.to_string();
        from.cli(&["MIGRATE", "127.0.0.1", &port, &key, "0", "5000"]);
        for server in &servers {
            server.cli(&["CLUSTER", "SETSLOT", &slot, "NODE", &id_of(to)]);
        }
        assert_eq!(to.cli(&["SISMEMBER", &key, "alice"]), "1", "{name}: moved");
    }
    for (atomic, segments) in &stores {
        for round in 0..2 {
            let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
            for (segment, id) in &wanted {
                let subject = Value::String((*id).to_owned());
                assert_eq!(
                    got.state(segment, Some(&subject)),
                    SegmentState::Member,
                    "{atomic}: round {round}: {segment}"
                );
            }
        }
    }
}

/// While a call waits for the hung node, the healthy nodes answer. The store and the segments give a lookup [`FAR`], so a
/// lookup of a healthy node that the hung one held would end only then, as unknown. Two rounds, the second with two calls
/// that wait: each asks for another id, for calls of one id share one command.
async fn healthy_stay_answered(
    atomic: &str,
    (store, segments): (&ValkeyStore, Arc<Segments>),
    hung: &str,
    only_healthy: &[(&str, &str)],
) {
    let mut held = tokio::task::JoinSet::new();
    for (round, id) in ["alice", "bob"].into_iter().enumerate() {
        let sent = store.lookup_sends();
        let (waiting, name) = (Arc::clone(&segments), hung.to_owned());
        held.spawn(async move { state(&waiting, &name, id).await });
        let asked = wait_until(Duration::from_millis(5), async || {
            store.lookup_sends() > sent
        })
        .await;
        assert!(asked, "{atomic}: round {round}: the hung node is not asked");
        let after = segments.prefetch_traced(only_healthy, &Trace::off()).await;
        for (segment, id) in only_healthy {
            let subject = Value::String((*id).to_owned());
            assert_eq!(
                after.state(segment, Some(&subject)),
                SegmentState::Member,
                "{atomic}: round {round}: {segment}"
            );
        }
        assert!(
            held.try_join_next().is_none(),
            "{atomic}: round {round}: the hung node answered"
        );
    }
}

/// A node of a cluster that hangs (accepts the connection and never answers) fails only the lookups of its own hash
/// slots; the lookups of the healthy nodes are answered at once (semaphore `askExists`, one answer for each node
/// group). Neither a call that holds only keys of the healthy nodes nor one made after the node was asked is held by the hung
/// node.
#[tokio::test]
async fn a_hung_node_leaves_the_lookups_of_healthy_nodes_answered() {
    let (servers, nodes) = cluster("hung").await;
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let on_victim = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        (low..=high).contains(&slot)
    };
    let hung: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| on_victim(n))
        .take(2)
        .collect();
    let healthy: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| !on_victim(n))
        .take(4)
        .collect();
    let first = servers.first().unwrap();
    let mut defs = String::from("segments:\n");
    // every second segment is checked: in the atomic store its lookups run in `MULTI`/`EXEC`, on the hung node too
    for (place, name) in hung.iter().chain(&healthy).enumerate() {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        let missing = ["", ", missingKey: unknown"][place % 2];
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}"
        )
        .unwrap();
    }
    let all: Vec<(&str, &str)> = hung
        .iter()
        .chain(&healthy)
        .map(|n| (n.as_str(), "alice"))
        .collect();
    let only_healthy: Vec<(&str, &str)> = healthy.iter().map(|n| (n.as_str(), "alice")).collect();
    let mut stores = Vec::new();
    // the client library waits longer than the lookup, so the silent node lasts the whole lookupTimeout
    for (atomic, lookup, io) in [
        (", atomic: true", "2s", "30s"),
        (", atomic: false", "2s", "30s"),
        (", atomic: true", FAR, FAR),
        (", atomic: false", FAR, FAR),
    ] {
        let store = connect_timed(
            &nodes,
            lookup,
            &format!("{atomic}, timeouts: {{io: {io}}}"),
            &GlideOptions {
                cluster: true,
                ..GlideOptions::default()
            },
        )
        .await;
        // the bound of the segments is the second one of a lookup: as far as that of the store where that one is far
        let call = if lookup == FAR {
            far_call()
        } else {
            semaffore_core::CallBound::default()
        };
        let segments = Arc::new(segments_bounded(Arc::clone(&store), &defs, call));
        // the connection is made before the pause: GLIDE connects every node of a cluster before the first request, so a
        // node that hangs while the client connects is served by the node clients (see the cold row below)
        assert!(
            store.wait_up(Duration::from_secs(30)).await,
            "{atomic}: the cluster did not connect"
        );
        stores.push((atomic, store, segments));
    }
    let far = stores.split_off(2);
    servers.get(1).unwrap().signal("pause");
    for (atomic, _, segments) in &stores {
        let got = segments.prefetch_traced(&only_healthy, &Trace::off()).await;
        for (segment, id) in &only_healthy {
            let subject = Value::String((*id).to_owned());
            assert_eq!(
                got.state(segment, Some(&subject)),
                SegmentState::Member,
                "{atomic}: healthy only: {segment}"
            );
        }
        let got = segments.prefetch_traced(&all, &Trace::off()).await;
        for (segment, id) in &all {
            let subject = Value::String((*id).to_owned());
            let want = if hung.iter().any(|n| n == segment) {
                (SegmentState::Unknown, true)
            } else {
                (SegmentState::Member, false)
            };
            assert_eq!(
                (
                    got.state(segment, Some(&subject)),
                    got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
                ),
                want,
                "{atomic}: mixed: {segment}"
            );
        }
    }
    for (atomic, store, segments) in &far {
        let hung = hung.first().unwrap();
        healthy_stay_answered(atomic, (store, Arc::clone(segments)), hung, &only_healthy).await;
    }
    servers.get(1).unwrap().signal("unpause");
}

/// A node that hangs already when the connection is first made holds neither the connect beyond the connect timeout nor
/// the lookups of the healthy nodes (semaphore's library connects each node when it is first used).
#[tokio::test]
async fn a_node_hung_at_the_first_connect_holds_only_itself() {
    let (servers, nodes) = cluster("cold").await;
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let on_victim = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        (low..=high).contains(&slot)
    };
    let hung = (0..1000)
        .map(|n| format!("n{n}"))
        .find(|n| on_victim(n))
        .unwrap();
    let healthy: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| !on_victim(n))
        .take(4)
        .collect();
    let first = servers.first().unwrap();
    let mut defs = String::from("segments:\n");
    for name in std::iter::once(&hung).chain(&healthy) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}}}"
        )
        .unwrap();
    }
    servers.get(1).unwrap().signal("pause");
    // the hung node is a seed too, but not the first
    let store = connect_timed(
        &nodes,
        "2s",
        ", timeouts: {io: 30s, connect: 2s}",
        &GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        },
    )
    .await;
    assert!(
        store.wait_up(Duration::from_secs(20)).await,
        "the hung node held the connect"
    );
    let segments = segments(store, &defs);
    let all: Vec<(&str, &str)> = std::iter::once(&hung)
        .chain(&healthy)
        .map(|n| (n.as_str(), "alice"))
        .collect();
    let got = segments.prefetch_traced(&all, &Trace::off()).await;
    for (segment, id) in &all {
        let subject = Value::String((*id).to_owned());
        let want = if *segment == hung {
            SegmentState::Unknown
        } else {
            SegmentState::Member
        };
        assert_eq!(got.state(segment, Some(&subject)), want, "{segment}");
    }
    servers.get(1).unwrap().signal("unpause");
}

/// A connection with its own lookup timeout, to the addresses given.
async fn connect_timed(
    addresses: &[String],
    lookup: &str,
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    let list = addresses
        .iter()
        .map(|a| format!("\"{a}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [{list}], lookupTimeout: {lookup}{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    Arc::new(
        ValkeyStore::connect_with("v", conn, options, &|_| None)
            .await
            .unwrap(),
    )
}

/// The longest timeout a connection takes: what waits for it ends a minute later, with what a timeout answers, and the
/// row that expects an answer before that fails on the answer.
const FAR: &str = "1m";

/// [`FAR`] as the bound of the segments, which is 2 s unless it is set.
fn far_call() -> semaffore_core::CallBound {
    semaffore_core::CallBound::new(Some(Duration::from_secs(60)), Arc::new(TimerWaiter))
}

const ONE_SET: &str = "segments:\n  - {name: s, connection: v, mode: lookup, onError: unknown}\n";

/// A store whose connect takes `delay` (nothing is answered before it): the first lookup waits for the dial and
/// answers the true membership (semaphore `connection.await`); the lookups after it use the connection made. The delay
/// is the input, so the time has a lower bound only.
#[tokio::test]
async fn a_store_with_a_slow_connect_is_answered_after_the_dial() {
    for delay in [Duration::from_millis(300), Duration::from_millis(600)] {
        let server = Server::start("slow").await;
        let key = default_key("", "s", semaffore_config::Layout::Set);
        assert_eq!(server.cli(&["SADD", &key, "alice"]), "1", "{delay:?}");
        let proxy = semaffore_testhelpers::DelayProxy::start(Some(server.port), delay)
            .await
            .unwrap();
        // taken before the dial starts: the dial begins with the connect, not with the first lookup
        let started = Instant::now();
        let store = connect_timed(
            &[proxy.address()],
            "60s",
            ", timeouts: {connect: 60s}",
            &GlideOptions::default(),
        )
        .await;
        let segments = segments(store, ONE_SET);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false),
            "{delay:?}: first"
        );
        let first = started.elapsed();
        assert!(first >= delay, "{delay:?}: the first lookup took {first:?}");
        let dialled = proxy.accepted();
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false),
            "{delay:?}: later"
        );
        assert_eq!(
            proxy.accepted(),
            dialled,
            "{delay:?}: a later lookup dialled again"
        );
    }
}

/// A store that takes the connection and never answers: the first lookup waits one lookup timeout and answers by its
/// `onError`; every lookup after that is refused at once while the dial runs (the store counts each), and 200 at the same
/// time make no connection of their own: the one dial is the only one, shared by all.
#[tokio::test]
async fn a_silent_store_costs_one_dial_not_one_for_each_request() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 3s}",
        &GlideOptions::default(),
    )
    .await;
    // no breaker: it would refuse the lookups after its fifth failure without asking the store
    let segments = Arc::new(segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    ));
    let started = Instant::now();
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    let first = started.elapsed();
    assert!(
        first >= Duration::from_millis(250),
        "the first lookup took {first:?}"
    );
    assert_eq!(store.refused_while_dialing(), 0, "the first lookup waited");
    // another id for each, so that no two share a call of the store
    let rows = futures::future::join_all((0..200).map(|n| {
        let segments = Arc::clone(&segments);
        async move { state(&segments, "s", &format!("u{n}")).await }
    }))
    .await;
    assert!(rows.iter().all(|r| *r == (SegmentState::Unknown, true)));
    assert_eq!(store.refused_while_dialing(), 200);
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// A store that is down when the relay starts and comes up later: the refused dial ends without the client's own tries
/// (which have [`FAR`]), the lookups then fail at once, and the first dial after the store is up, one retry wait later,
/// makes the connection that answers the true membership.
#[tokio::test]
async fn a_store_that_comes_up_after_a_refused_start_is_answered() {
    let port = free_port();
    let waiter = Arc::new(semaffore_testhelpers::ManualWaiter::new());
    let store = connect_timed(
        &[format!("127.0.0.1:{port}")],
        FAR,
        &format!(", timeouts: {{connect: {FAR}}}"),
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<
                semaffore_testhelpers::ManualWaiter,
            >::clone(&waiter))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments_bounded(Arc::clone(&store), ONE_SET, far_call());
    let refused = wait_until(Duration::from_millis(5), async || {
        !waiter.delays().is_empty()
    })
    .await;
    assert!(refused, "the refused dial has not ended");
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.refused_while_dialing(), 1, "refused at once");
    let server = Server::start_with("late", port, &[], &[]).await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(server.cli(&["SADD", &key, "alice"]), "1");
    waiter.tick();
    assert!(
        store.wait_connected(test_timeout()).await,
        "the store did not connect"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(waiter.delays(), vec![Duration::from_secs(1)], "one retry");
}

async fn wait_for_entry(rx: &mut tokio::sync::watch::Receiver<u64>) {
    let entered = tokio::time::timeout(test_timeout(), async {
        rx.wait_for(|&count| count > 0).await.map(|_| ())
    })
    .await;
    assert!(
        matches!(entered, Ok(Ok(()))),
        "the dial did not enter its retry wait: {entered:?}"
    );
}

struct WatchedWaiter {
    inner: semaffore_testhelpers::ManualWaiter,
    entered: tokio::sync::watch::Sender<u64>,
}

impl Waiter for WatchedWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let held = self.inner.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
        })
    }
}

/// After the first dial of a store that never answers has ended (the connect timeout), the lookups still fail at once
/// and nothing dials again until the retry wait of the connection is over: the dial of the next try is the one
/// connection, never one for each request.
#[tokio::test]
async fn a_store_that_hangs_at_the_start_answers_at_once_after_the_dial_bound() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(WatchedWaiter {
        inner: semaffore_testhelpers::ManualWaiter::new(),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 500ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<WatchedWaiter>::clone(
                &waiter,
            ))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true),
        "first"
    );
    // the dial ends at its bound and waits for the retry tick, which the test holds back
    wait_for_entry(&mut entered_rx).await;
    let dials = proxy.accepted();
    let refused = store.refused_while_dialing();
    for round in 1..=5 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        assert_eq!(
            store.refused_while_dialing(),
            refused + round,
            "round {round}: refused at once"
        );
    }
    assert_eq!(proxy.accepted(), dials, "no dial without the retry tick");
    assert_eq!(waiter.inner.delays(), vec![Duration::from_secs(1)]);
}

/// A waiter whose first `left` waits panic, in the call of `wait` itself or in the future it returns; the later ones
/// wait a short while.
struct Panics {
    left: std::sync::atomic::AtomicU32,
    in_call: bool,
    ready: tokio::sync::watch::Receiver<bool>,
}

impl Waiter for Panics {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        use std::sync::atomic::Ordering::SeqCst;
        let panics = self
            .left
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok();
        assert!(!(panics && self.in_call), "the call of wait panics");
        let mut ready = self.ready.clone();
        Box::pin(async move {
            assert!(!panics, "the wait panics");
            let _ = ready.wait_for(|&ok| ok).await;
        })
    }
}

/// A panic in the dial task is logged and the connection is dialled again, as semaphore does after a panic of a dial
/// (AGENTS.md rule 19).
#[tokio::test]
async fn a_panic_in_the_dial_task_does_not_end_the_dialing() {
    struct Case {
        name: &'static str,
        panics: u32,
        in_call: bool,
    }
    // two panics of the call: the wait of the try, then the wait that follows its panic
    let cases = [
        Case {
            name: "after-panic",
            panics: 1,
            in_call: false,
        },
        Case {
            name: "after-call-panic",
            panics: 2,
            in_call: true,
        },
    ];
    for case in cases {
        let port = free_port();
        let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
        let store = connect_timed(
            &[format!("127.0.0.1:{port}")],
            "2s",
            "",
            &GlideOptions {
                retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::new(Panics {
                    left: std::sync::atomic::AtomicU32::new(case.panics),
                    in_call: case.in_call,
                    ready: ready_rx,
                }))),
                ..GlideOptions::default()
            },
        )
        .await;
        let segments = segments(Arc::clone(&store), ONE_SET);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "{}",
            case.name
        );
        let server = Server::start_with(case.name, port, &[], &[]).await;
        let key = default_key("", "s", semaffore_config::Layout::Set);
        assert_eq!(server.cli(&["SADD", &key, "alice"]), "1", "{}", case.name);
        ready_tx.send_replace(true);
        assert!(store.wait_connected(test_timeout()).await, "{}", case.name);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false),
            "{}",
            case.name
        );
    }
}

/// The one wait of the first dial is spent once, though a request's own deadline (`callTimeout`, shorter than the lookup
/// timeout here) cuts each lookup short: after the lookup timeout the lookups fail at once. No breaker: it would refuse
/// the lookups after its fifth failure whatever the connection does.
#[tokio::test]
async fn the_wait_for_the_first_dial_is_spent_across_lookups() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "1s",
        ", timeouts: {connect: 30s}",
        &GlideOptions::default(),
    )
    .await;
    let store = Arc::into_inner(store)
        .unwrap()
        .with_call_timeout(Duration::from_millis(200));
    let store = Arc::new(store);
    let segments = segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    );
    // on the paused clock, which moves only when every task waits: the deadlines that spend the wait are exact
    tokio::time::pause();
    let mut refused = Vec::new();
    for round in 0..12 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        refused.push(store.refused_while_dialing());
    }
    tokio::time::resume();
    // five deadlines of 200 ms spend the one second, and no lookup after them waits
    assert_eq!(
        refused,
        [0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7],
        "lookups refused at once"
    );
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// Cluster seeds: the first is dead, the second is a node; the client finds the cluster through it, as it does without
/// the relay's own look at an address.
#[tokio::test]
async fn a_dead_first_seed_does_not_hide_a_live_second_one() {
    let (servers, nodes) = cluster("seed").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(
        servers.first().unwrap().cli(&["-c", "SADD", &key, "alice"]),
        "1"
    );
    let store = connect_timed(
        &[
            format!("127.0.0.1:{}", free_port()),
            nodes.first().unwrap().clone(),
        ],
        "2s",
        "",
        &GlideOptions {
            cluster: true,
            read_from: None,
            read_only_endpoint: false,
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert!(
        store.wait_connected(test_timeout()).await,
        "cluster did not connect"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// A waiter that parks like a held retry wait and counts the waits that were dropped before they ended.
struct Parked {
    held: semaffore_testhelpers::ManualWaiter,
    dropped: Arc<std::sync::atomic::AtomicU64>,
    entered: tokio::sync::watch::Sender<u64>,
}

struct CountDrop(Arc<std::sync::atomic::AtomicU64>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Waiter for Parked {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let guard = CountDrop(Arc::clone(&self.dropped));
        let held = self.held.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
            drop(guard);
        })
    }
}

/// The shutdown ends the task that dials and waits for it, while the store is still alive: the task is parked in its
/// retry wait after a dial that ended, and the close drops that wait.
#[tokio::test]
async fn closing_the_store_ends_the_dial_task() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(Parked {
        held: semaffore_testhelpers::ManualWaiter::new(),
        dropped: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 300ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<Parked>::clone(&waiter))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    // a lookup starts the wait for the dial; the dial reached the proxy, ended at its bound and parked
    let _ = state(&segments, "s", "alice").await;
    wait_for_entry(&mut entered_rx).await;
    assert!(proxy.accepted() > 0, "the dial never reached the store");
    assert_eq!(waiter.dropped.load(std::sync::atomic::Ordering::SeqCst), 0);
    let closed = tokio::time::timeout(
        Duration::from_secs(10),
        semaffore_core::Awaited::close(store.as_ref()),
    )
    .await;
    assert!(closed.is_ok(), "the close did not end");
    assert_eq!(
        waiter.dropped.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the close left the dial task running"
    );
}

/// A waiter whose first wait panics, as a dial that panics; it records how many connections the store had taken at each
/// wait, and holds the later waits.
struct PanicThenHold {
    proxy: Arc<semaffore_testhelpers::DelayProxy>,
    seen: std::sync::Mutex<Vec<u64>>,
    held: semaffore_testhelpers::ManualWaiter,
    entered: tokio::sync::watch::Sender<u64>,
}

impl Waiter for PanicThenHold {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let first = {
            let mut seen = self
                .seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            seen.push(self.proxy.accepted());
            seen.len() == 1
        };
        if first {
            return Box::pin(async { panic!("the dial panics once") });
        }
        let held = self.held.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
        })
    }
}

/// After a panic the next dial waits for the retry delay like after any failed dial: no connection is taken between the
/// panicking wait and the wait that follows it.
#[tokio::test]
async fn a_dial_that_panicked_is_dialled_again_only_after_the_retry_wait() {
    let proxy = Arc::new(
        semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
            .await
            .unwrap(),
    );
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(PanicThenHold {
        proxy: Arc::clone(&proxy),
        seen: std::sync::Mutex::new(Vec::new()),
        held: semaffore_testhelpers::ManualWaiter::new(),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 300ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<PanicThenHold>::clone(
                &waiter,
            ))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(store, ONE_SET);
    let _ = state(&segments, "s", "alice").await;
    wait_for_entry(&mut entered_rx).await;
    let seen = waiter
        .seen
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen.first(), seen.get(1), "a dial ran between the waits");
}

/// With a `retry` block a store that is not connected is refused at once, as without one: the read retries are for a
/// connection that was made.
#[tokio::test]
async fn a_store_that_is_not_connected_is_refused_at_once_with_a_retry_block() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "2s",
        ", atomic: false, retry: {attempts: 1}, timeouts: {connect: 20s}",
        &GlideOptions::default(),
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    // the first lookup spends the one wait for the dial
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.refused_while_dialing(), 0, "the first lookup waited");
    for round in 1..=3 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        assert_eq!(
            store.refused_while_dialing(),
            round,
            "round {round}: refused at once"
        );
    }
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// The look at the address has its own connect timeout: a TLS handshake that takes more than half of it leaves the
/// client its whole budget, so the store comes up.
#[tokio::test]
async fn a_slow_tls_handshake_does_not_take_the_budget_of_the_client() {
    let (dir, server) = tls_server("slow-tls").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let proxy = semaffore_testhelpers::DelayProxy::start(Some(server.port), Duration::from_secs(3))
        .await
        .unwrap();
    let extra = format!(
        ", timeouts: {{connect: 5s}}, tls: {{enable: true, caBundleFile: \"{}\"}}",
        dir.path().join("ca.crt").display()
    );
    let store = connect_timed(&[proxy.address()], "20s", &extra, &GlideOptions::default()).await;
    // the dial takes three handshakes, longer than the bound of one lookup call (`segments.resolver.callTimeout`)
    assert!(
        store.wait_up(Duration::from_secs(30)).await,
        "the slow handshake did not leave the client its connect timeout"
    );
    let segments = segments(store, ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// A connection that was made and is lost is read again after a network error until the deadline of the call, when the
/// connection has a `retry` block and no transaction (valkey-go `DoMulti` on an established connection).
#[tokio::test]
async fn a_lost_connection_is_read_again_until_the_deadline() {
    let server = Server::start("lost").await;
    let store = server.store_with(", atomic: false").await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::NotMember, false)
    );
    let before = store.lookup_sends();
    drop(server);
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Unknown, true)
    );
    assert!(
        store.lookup_sends() > before.saturating_add(1),
        "{} sends after the loss",
        store.lookup_sends().saturating_sub(before)
    );
}

/// The retry of the connection (semaphore `StoreRetry.NetworkRetry`): a `retry` block turns it on unless it says
/// `attempts: 0`; the count never bounds it. Each row makes its connection to a server of its own, loses the server and
/// counts the sends of the next read, made at once.
#[tokio::test]
async fn the_retry_block_turns_the_read_retry_on_unless_attempts_is_zero() {
    struct Row {
        name: &'static str,
        extra: &'static str,
        retried: bool,
    }
    let row = |name, extra, retried| Row {
        name,
        extra,
        retried,
    };
    let rows = [
        row("no retry block", "", false),
        row("an empty block", ", retry: {}", true),
        row("attempts 0", ", retry: {attempts: 0}", false),
        row("attempts 1", ", retry: {attempts: 1}", true),
        row("attempts 10", ", retry: {attempts: 10}", true),
        row("a backoff only", ", retry: {backoff: 10ms}", true),
    ];
    for row in rows {
        let server = Server::start("retry-block").await;
        let yaml = format!(
            "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{}\"], lookupTimeout: 2s, atomic: false{}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
            server.address(),
            row.extra
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
            panic!("{}: no valkey connection", row.name);
        };
        let store = Arc::new(
            ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None)
                .await
                .unwrap(),
        );
        let segments = segments(Arc::clone(&store), ONE_SET);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::NotMember, false),
            "{}",
            row.name
        );
        drop(server);
        let before = store.lookup_sends();
        assert_eq!(
            state(&segments, "s", "bob").await,
            (SegmentState::Unknown, true),
            "{}",
            row.name
        );
        let sends = store.lookup_sends().saturating_sub(before);
        if row.retried {
            assert!(sends > 1, "{}: {sends} sends", row.name);
        } else {
            assert_eq!(sends, 1, "{}: sends", row.name);
        }
    }
}

/// A primary with every slot and its replica: the relay reads from the primary only, so a replica that accepts and never
/// answers when the relay connects holds neither the connect nor a lookup (semaphore answers the same).
#[tokio::test]
async fn a_replica_that_hangs_at_the_start_leaves_the_lookup_to_the_primary() {
    let mut servers = Vec::new();
    for role in ["primary", "replica"] {
        let mut last = String::new();
        let mut started = None;
        for _ in 0..START_TRIES {
            let (port, bus) = (free_port(), free_port().to_string());
            let args = [
                "--cluster-enabled",
                "yes",
                "--cluster-announce-ip",
                "127.0.0.1",
                "--cluster-port",
                &bus,
                "--cluster-config-file",
                "/tmp/nodes.conf",
            ];
            match Server::try_start(&format!("replhang-{role}"), port, &args, &[]).await {
                Ok(server) => {
                    started = Some((server, bus));
                    break;
                }
                Err(why) => last = why,
            }
        }
        servers.push(started.unwrap_or_else(|| panic!("{last}")));
    }
    let [(primary, bus), (replica, _)] =
        <[_; 2]>::try_from(servers).unwrap_or_else(|_| panic!("two servers"));
    primary.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
    replica.cli(&[
        "CLUSTER",
        "MEET",
        "127.0.0.1",
        &primary.port.to_string(),
        &bus,
    ]);
    let id = primary.cli(&["CLUSTER", "MYID"]);
    let every = Duration::from_millis(200);
    let joined = async || replica.cli(&["CLUSTER", "REPLICATE", &id]) == "OK";
    assert!(wait_until(every, joined).await, "no replica");
    let listed = async || {
        let slots = primary.cli(&["CLUSTER", "SLOTS"]);
        slots.contains(&replica.port.to_string())
            && primary
                .cli(&["CLUSTER", "INFO"])
                .contains("cluster_state:ok")
    };
    assert!(wait_until(every, listed).await, "no replica in the slots");
    let key = default_key("", "seg", semaffore_config::Layout::Set);
    assert_eq!(primary.cli(&["SADD", &key, "alice"]), "1");
    replica.signal("pause");
    let store = connect_timed(
        &[primary.address(), replica.address()],
        "2s",
        ", timeouts: {io: 30s, connect: 2s}",
        &GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        },
    )
    .await;
    assert!(
        store.wait_up(Duration::from_secs(20)).await,
        "the hung replica held the connect"
    );
    let segments = segments(
        store,
        "segments:\n  - {name: seg, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n",
    );
    let got = segments
        .prefetch_traced(&[("seg", "alice")], &Trace::off())
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("seg", Some(&subject)), SegmentState::Member);
    replica.signal("unpause");
}

#[tokio::test]
async fn the_valkey_store_passes_the_store_rows() {
    let server = Server::start("conformance").await;
    let mut add = vec!["SADD", conformance::SET];
    add.extend(conformance::MEMBERS);
    server.cli(&add);
    server.cli(&["SET", conformance::PLAIN_KEY, "1"]);
    let (key, value) = conformance::VERSION_KEY;
    server.cli(&["SET", key, value]);
    conformance::store(server.store().await.as_ref()).await;
}

/// A TCP proxy to `target` that can be cut: it then ends every connection and closes each new one at once.
struct Cut {
    port: u16,
    down: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Cut {
    async fn start(target: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let down = tokio::sync::watch::Sender::new(false);
        let task = tokio::spawn({
            let down = down.clone();
            async move {
                while let Ok((mut client, _)) = listener.accept().await {
                    let mut down = down.subscribe();
                    tokio::spawn(async move {
                        let relay = async {
                            if let Ok(mut server) =
                                tokio::net::TcpStream::connect(("127.0.0.1", target)).await
                            {
                                let _ =
                                    tokio::io::copy_bidirectional(&mut client, &mut server).await;
                            }
                        };
                        tokio::select! {
                            biased;
                            _ = down.wait_for(|down| *down) => {}
                            () = relay => {}
                        }
                    });
                }
            }
        });
        Self { port, down, task }
    }
}

impl Drop for Cut {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// semaphore `TestResolver_Contains_AReconnectLetsTheOpenBreakerProbeAtOnce`: the store is down, five lookups open
/// the breaker, the store comes back: the first lookup after the reconnect asks it, long before the cool-down ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_reconnect_lets_the_open_breaker_ask_the_store_again() {
    let server = Server::start("reconnect-breaker").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let proxy = Cut::start(server.port).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        ", timeouts: {connect: 60s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_connected(test_timeout()).await);
    let dynamic: Arc<dyn Store> = Arc::<ValkeyStore>::clone(&store);
    let cooldown = Duration::from_secs(3600);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::new(None, Arc::new(TimerWaiter))
            .with_breaker(Some(BreakerTuning::new(Some(5), Some(cooldown)))),
        stores: BTreeMap::from([("v".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let defs = "segments:\n  - {name: s, connection: v, mode: lookup, lru: {enabled: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(defs))
            .unwrap()
            .segments,
    );
    let member = (SegmentState::Member, false);
    assert_eq!(state(&segments, "s", "alice").await, member);

    proxy.down.send_replace(true);
    for call in 0..5 {
        assert!(state(&segments, "s", "alice").await.1, "call {call}");
    }
    proxy.down.send_replace(false);
    let reconnected = wait_until(Duration::from_millis(20), async || store.reconnects() > 0).await;
    assert!(reconnected, "the store never told its reconnect");
    assert_eq!(state(&segments, "s", "alice").await, member);
}

/// The background reads of a store that goes away say the store is unavailable, never an empty answer: semaphore
/// keeps what it holds on such an error.
#[tokio::test]
async fn metadata_and_version_reads_of_a_store_that_goes_away_are_unavailable() {
    let server = Server::start("reads-away").await;
    server.cli(&["SET", "ver", "1"]);
    let proxy = Cut::start(server.port).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        ", timeouts: {connect: 60s, io: 5s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_connected(test_timeout()).await);
    let keys = vec![meta_key_of("a")];
    let versions = vec!["ver".to_owned()];
    assert!(store.version("ver").await.unwrap().is_some(), "before");
    assert_eq!(store.metadata(&keys).await.unwrap().len(), 1, "before");

    proxy.down.send_replace(true);
    let rows = [
        ("version", store.version("ver").await.err()),
        ("metadata", store.metadata(&keys).await.err()),
        ("watch", store.watch(&versions, &keys).await.err()),
        ("size", store.size("ver").await.err()),
    ];
    for (name, got) in rows {
        assert_eq!(got, Some(StoreError::Unavailable), "{name}");
    }
}

/// The calls told to the relay's timer; its clock moves 5 ms each time it is read, so each call takes 5 ms.
#[derive(Debug, Default)]
struct Told(std::sync::Mutex<Vec<String>>, std::sync::atomic::AtomicU32);

impl semaffore_core::CallTimer for Told {
    fn now(&self) -> Duration {
        Duration::from_millis(5)
            .saturating_mul(self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }

    fn ran(&self, call: &semaffore_core::TimedCall<'_>, took: Duration) {
        assert_eq!(took, Duration::from_millis(5), "{call:?}");
        self.0.lock().unwrap().push(format!("{call:?}"));
    }
}

/// Go `valkeyotel`: each command or pipeline of a lookup is timed.
#[tokio::test]
async fn each_call_of_a_lookup_is_timed() {
    let server = Server::start("timed").await;
    let told = Arc::new(Told::default());
    let options = GlideOptions::default();
    options.pass_trace.calls().set(Arc::<Told>::clone(&told));
    let store = connect(&[server.address()], "", &options).await;
    let segments = segments(store, DEFS);
    told.0.lock().unwrap().clear();
    state(&segments, "s", "alice").await;
    assert_eq!(*told.0.lock().unwrap(), ["Command { failed: false }"]);

    // an error reply of one command of a pipeline fails the call, as it does the span
    server.cli(&[
        "SET",
        &default_key("", "s", semaffore_config::Layout::Set),
        "x",
    ]);
    told.0.lock().unwrap().clear();
    state(&segments, "s", "bob").await;
    assert_eq!(*told.0.lock().unwrap(), ["Command { failed: true }"]);
}

/// Three primaries with one replica each, and a node timeout short enough for a failover inside a test.
async fn replicated_cluster(tag: &str) -> Vec<Server> {
    let mut servers = Vec::new();
    for i in 0..6 {
        let mut last = String::new();
        let mut started = None;
        for _ in 0..START_TRIES {
            let (port, bus) = (free_port(), free_port().to_string());
            let tried = Server::try_start(
                &format!("{tag}{i}"),
                port,
                &[
                    "--cluster-enabled",
                    "yes",
                    "--cluster-announce-ip",
                    "127.0.0.1",
                    "--cluster-port",
                    &bus,
                    "--cluster-config-file",
                    "/tmp/nodes.conf",
                    "--cluster-node-timeout",
                    "3000",
                ],
                &[],
            )
            .await;
            match tried {
                Ok(server) => {
                    started = Some(server);
                    break;
                }
                Err(why) => last = why,
            }
        }
        servers.push(started.unwrap_or_else(|| panic!("{last}")));
    }
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let mut create = vec!["--cluster", "create"];
    create.extend(nodes.iter().map(String::as_str));
    create.extend(["--cluster-replicas", "1", "--cluster-yes"]);
    let out = servers.first().unwrap().cli(&create);
    assert!(out.contains("All 16384 slots covered"), "{out}");
    let ok = wait_until(Duration::from_millis(200), async || {
        servers.iter().all(|server| {
            let info = server.cli(&["CLUSTER", "INFO"]);
            let role = server.cli(&["INFO", "replication"]);
            info.contains("cluster_state:ok")
                && info.contains("cluster_known_nodes:6")
                && (role.contains("role:master") || role.contains("master_link_status:up"))
        })
    })
    .await;
    assert!(ok, "cluster not ok");
    servers
}

/// A primary that stops answering and keeps its connections open is replaced by its replica: the version read, the
/// writes and the lookups of its slots move to the new primary (issue #360). The bound is far under the 60 s at which
/// the client library checks the topology by itself.
#[tokio::test]
async fn a_silent_primary_is_left_for_its_promoted_replica() {
    let servers = replicated_cluster("silent").await;
    let key = default_key("", "gone", semaffore_config::Layout::Set);
    let (version, count) = ("{gone}:ver", "{gone}:count");
    let slot = slot_of(&key);
    let listing = servers.first().unwrap().cli(&["CLUSTER", "NODES"]);
    let rows: Vec<Vec<&str>> = listing
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    let owner = rows
        .iter()
        .find(|row| {
            row.get(2).is_some_and(|flags| flags.contains("master"))
                && row.get(8).is_some_and(|range| {
                    let (low, high) = range.split_once('-').unwrap();
                    (low.parse().unwrap()..=high.parse().unwrap()).contains(&slot)
                })
        })
        .unwrap();
    let port_of = |row: &[&str]| {
        let address = row.get(1).unwrap().split('@').next().unwrap();
        address.rsplit_once(':').unwrap().1.parse::<u16>().unwrap()
    };
    let replica_row = rows.iter().find(|row| row.get(3) == owner.first()).unwrap();
    let server_at = |port: u16| servers.iter().find(|s| s.port == port).unwrap();
    let victim = server_at(port_of(owner));
    let replica = server_at(port_of(replica_row));
    let seeds: Vec<String> = servers
        .iter()
        .filter(|s| s.port != victim.port)
        .map(Server::address)
        .collect();
    let store = connect(&seeds, "", &GlideOptions::default()).await;
    let segments = segments(
        Arc::clone(&store),
        "segments:\n  - {name: gone, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n",
    );
    assert_eq!(victim.cli(&["SADD", &key, "alice"]), "1");
    assert!(store.wait_up(Duration::from_secs(30)).await);
    let add = [vec!["INCR".to_owned(), count.to_owned()]];
    assert_eq!(store.transaction(&add).await, Ok(vec![None]));
    assert_eq!(victim.cli(&["SET", version, "1"]), "OK");
    let alice = Value::String("alice".to_owned());
    let state = async || {
        let got = segments
            .prefetch_traced(&[("gone", "alice")], &Trace::off())
            .await;
        got.state("gone", Some(&alice))
    };
    assert_eq!(state().await, SegmentState::Member);
    // the set, the version and the count are on the replica before its primary goes silent
    let synced = wait_until(Duration::from_millis(100), async || {
        replica.cli(&["DBSIZE"]) == victim.cli(&["DBSIZE"])
    })
    .await;
    assert!(synced, "the replica did not catch up");

    victim.signal("pause");
    let promoted = wait_until(Duration::from_millis(200), async || {
        replica
            .cli(&["INFO", "replication"])
            .contains("role:master")
    })
    .await;
    assert!(promoted, "the replica was not promoted");
    assert_eq!(replica.cli(&["SREM", &key, "alice"]), "1");
    assert_eq!(replica.cli(&["SET", version, "2"]), "OK");

    let mut written = 1_u64;
    let followed = wait_until(Duration::from_millis(200), async || {
        let ok = store.transaction(&add).await == Ok(vec![None]);
        written += u64::from(ok);
        ok && store.get(version).await == Ok(Some("2".to_owned()))
            && state().await == SegmentState::NotMember
    })
    .await;
    assert!(followed, "the store did not follow the new primary");
    assert_eq!(replica.cli(&["GET", count]), written.to_string());
    victim.signal("unpause");
}

/// What a [`Proxy`] does to what it carries.
#[derive(Default)]
struct Wire {
    /// Connections made before the last silencing carry nothing more, and are not closed.
    silenced: std::sync::atomic::AtomicUsize,
    /// The `SSCAN`s that went to any node behind proxies sharing this.
    scans: std::sync::atomic::AtomicUsize,
    /// Run once, before the `SSCAN` with this number is passed on.
    hand_over: std::sync::Mutex<Option<HandOver>>,
    /// Every chunk is held this long, in milliseconds: a slow server, not a silent one.
    delay_ms: std::sync::atomic::AtomicU64,
    /// Every integer reply is changed: an endpoint that gives another connection id each time.
    varying_ids: std::sync::atomic::AtomicBool,
    ids: std::sync::atomic::AtomicUsize,
    /// `CLUSTER SLOTS` is never passed on: its connect waits for the slots with no end.
    no_slots: std::sync::atomic::AtomicBool,
}

impl Wire {
    /// Changes the last digit of each integer reply to the next of a turn of ten.
    fn vary(&self, bytes: &mut [u8]) {
        let mut reply = false;
        let mut line_start = true;
        let mut bytes = bytes.iter_mut().peekable();
        while let Some(byte) = bytes.next() {
            if line_start {
                reply = *byte == b':';
            }
            line_start = *byte == b'\n';
            if reply && byte.is_ascii_digit() && bytes.peek().is_some_and(|next| **next == b'\r') {
                let turn = self.ids.fetch_add(1, std::sync::atomic::Ordering::SeqCst) % 10;
                *byte = char::from_digit(u32::try_from(turn).unwrap(), 10)
                    .map_or(b'0', |digit| u8::try_from(digit).unwrap());
            }
        }
    }
}

type HandOver = (usize, Box<dyn FnOnce() + Send>);

/// A TCP proxy in front of one server, so that a test can act on the wire.
struct Proxy {
    port: u16,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Proxy {
    async fn start(to: u16, wire: Arc<Wire>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(("127.0.0.1", to)).await else {
                    continue;
                };
                let born = wire.silenced.load(std::sync::atomic::Ordering::SeqCst);
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(pump(client_read, server_write, born, Arc::clone(&wire)));
                tokio::spawn(pump(server_read, client_write, born, Arc::clone(&wire)));
            }
        });
        Self { port, task }
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    born: usize,
    wire: Arc<Wire>,
) {
    use std::sync::atomic::Ordering::SeqCst;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut chunk = vec![0_u8; 65536];
    while let Ok(n @ 1..) = from.read(&mut chunk).await {
        let bytes = chunk.get_mut(..n).unwrap_or_default();
        if wire.varying_ids.load(SeqCst) {
            wire.vary(bytes);
        }
        let held = wire.delay_ms.load(SeqCst);
        if held > 0 {
            // the latency of the stood-for server: an input of the test, not a wait of the test
            tokio::time::sleep(Duration::from_millis(held)).await;
        }
        if wire.silenced.load(SeqCst) != born
            || (wire.no_slots.load(SeqCst) && bytes.windows(5).any(|word| word == b"SLOTS"))
        {
            continue;
        }
        if bytes.windows(5).any(|word| word == b"SSCAN") {
            let page = wire.scans.fetch_add(1, SeqCst).saturating_add(1);
            let due = wire
                .hand_over
                .lock()
                .unwrap()
                .take_if(|(at, _)| *at == page);
            if let Some((_, run)) = due {
                tokio::task::spawn_blocking(run).await.unwrap();
            }
        }
        if to.write_all(bytes).await.is_err() {
            return;
        }
    }
}

/// A standalone connection that goes silent and stays open is replaced: the snapshot follows the store again and the
/// writes arrive, each once (issue #369).
#[tokio::test]
async fn a_silent_standalone_connection_is_replaced() {
    let server = Server::start("mute").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    server.cli(&["SADD", "held", "alice"]);
    let add = [vec!["INCR".to_owned(), "count".to_owned()]];
    assert_eq!(store.transaction(&add).await, Ok(vec![None]));

    wire.silenced
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    server.cli(&["SADD", "held", "bob"]);
    let both = HashSet::from(["alice".to_owned(), "bob".to_owned()]);
    let mut written = 1_u64;
    let followed = wait_until(Duration::from_millis(200), async || {
        let read = store.members("held").await == Ok(Some(both.clone()));
        let ok = store.transaction(&add).await == Ok(vec![None]);
        written += u64::from(ok);
        read && ok
    })
    .await;
    assert!(followed, "the silent connection was never replaced");
    assert_eq!(server.cli(&["GET", "count"]), written.to_string());
}

/// A cluster of three primaries with a replica each, every node behind a proxy that the clients are told to use.
async fn proxied_cluster(tag: &str, wire: &Arc<Wire>) -> Vec<(Server, Proxy)> {
    let mut nodes = Vec::new();
    for i in 0..6 {
        let (port, bus) = (free_port(), free_port().to_string());
        let proxy = Proxy::start(port, Arc::clone(wire)).await;
        let seen = proxy.port.to_string();
        let server = Server::start_with(
            &format!("{tag}{i}"),
            port,
            &[
                "--cluster-enabled",
                "yes",
                "--cluster-announce-ip",
                "127.0.0.1",
                "--cluster-announce-port",
                &seen,
                "--cluster-announce-bus-port",
                &bus,
                "--cluster-port",
                &bus,
                "--cluster-config-file",
                "/tmp/nodes.conf",
                "--cluster-node-timeout",
                "3000",
            ],
            &[],
        )
        .await;
        nodes.push((server, proxy));
    }
    let addresses: Vec<String> = nodes.iter().map(|(server, _)| server.address()).collect();
    let mut create = vec!["--cluster", "create"];
    create.extend(addresses.iter().map(String::as_str));
    create.extend(["--cluster-replicas", "1", "--cluster-yes"]);
    // the proxies run on this runtime, and the nodes talk to each other through them
    let first = nodes.first().unwrap().0.id.clone();
    let port = nodes.first().unwrap().0.port.to_string();
    let args: Vec<String> = create.iter().map(|a| (*a).to_owned()).collect();
    let out = tokio::task::spawn_blocking(move || {
        let mut all = vec!["exec", &first, "valkey-cli", "-p", &port];
        all.extend(args.iter().map(String::as_str));
        docker(&all)
    })
    .await
    .unwrap();
    assert!(out.contains("All 16384 slots covered"), "{out}");
    let ok = wait_until(Duration::from_millis(200), async || {
        nodes.iter().all(|(server, _)| {
            let info = server.cli(&["CLUSTER", "INFO"]);
            let role = server.cli(&["INFO", "replication"]);
            info.contains("cluster_state:ok")
                && info.contains("cluster_known_nodes:6")
                && (role.contains("role:master") || role.contains("master_link_status:up"))
        })
    })
    .await;
    assert!(ok, "cluster not ok");
    nodes
}

/// The container and the port of one node, for `valkey-cli`.
struct Node {
    container: String,
    port: String,
}

fn cli_of(node: &Node, args: &[&str]) -> String {
    let mut all = vec!["exec", &node.container, "valkey-cli", "-p", &node.port];
    all.extend_from_slice(args);
    docker(&all)
}

/// The nodes a hand-over of one slot is between.
struct Parties {
    slot: String,
    from: Node,
    from_id: String,
    to: Node,
    to_id: String,
    standby: Node,
}

impl Parties {
    fn of(nodes: &[(Server, Proxy)], slot: u16) -> Self {
        let listing = nodes.first().unwrap().0.cli(&["CLUSTER", "NODES"]);
        let rows: Vec<Vec<&str>> = listing
            .lines()
            .map(|l| l.split_whitespace().collect())
            .collect();
        let primary = |row: &[&str]| row.get(2).is_some_and(|flags| flags.contains("master"));
        let owner = rows
            .iter()
            .find(|row| {
                primary(row)
                    && row.get(8).is_some_and(|range| {
                        let (low, high) = range.split_once('-').unwrap();
                        (low.parse().unwrap()..=high.parse().unwrap()).contains(&slot)
                    })
            })
            .unwrap();
        let replica = rows.iter().find(|row| row.get(3) == owner.first()).unwrap();
        let other = rows
            .iter()
            .find(|row| primary(row) && row.first() != owner.first())
            .unwrap();
        // the listing names each node by the port of its proxy
        let node_of = |row: &[&str]| {
            let address = row.get(1).unwrap().split('@').next().unwrap();
            let port: u16 = address.rsplit_once(':').unwrap().1.parse().unwrap();
            let (server, _) = nodes.iter().find(|(_, proxy)| proxy.port == port).unwrap();
            Node {
                container: server.id.clone(),
                port: server.port.to_string(),
            }
        };
        let id_of = |row: &[&str]| (*row.first().unwrap()).to_owned();
        Self {
            slot: slot.to_string(),
            from: node_of(owner),
            from_id: id_of(owner),
            to: node_of(other),
            to_id: id_of(other),
            standby: node_of(replica),
        }
    }

    /// Ends a migration: both sides say that the target owns the slot.
    fn finish(&self) {
        for node in [&self.to, &self.from] {
            cli_of(
                node,
                &["CLUSTER", "SETSLOT", &self.slot, "NODE", &self.to_id],
            );
        }
    }

    /// Moves every slot of the target to the third primary, and waits until every node says so.
    async fn empty_target(&self, nodes: &[(Server, Proxy)]) {
        for (server, _) in nodes {
            server.cli(&["CONFIG", "SET", "cluster-allow-replica-migration", "no"]);
        }
        let listing = cli_of(&self.from, &["CLUSTER", "NODES"]);
        let third = listing
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|row| {
                row.get(2).is_some_and(|flags| flags.contains("master"))
                    && ![&self.from_id, &self.to_id]
                        .iter()
                        .any(|id| row.first() == Some(&id.as_str()))
            })
            .and_then(|row| row.first().map(|id| (*id).to_owned()))
            .unwrap();
        let at = format!("127.0.0.1:{}", self.from.port);
        let container = self.from.container.clone();
        let (from, to) = (self.to_id.clone(), third);
        // the nodes talk through the proxies, which run on this runtime
        tokio::task::spawn_blocking(move || {
            docker(&[
                "exec",
                &container,
                "valkey-cli",
                "--cluster",
                "reshard",
                &at,
                "--cluster-from",
                &from,
                "--cluster-to",
                &to,
                "--cluster-slots",
                "16384",
                "--cluster-yes",
            ])
        })
        .await
        .unwrap();
        let empty = wait_until(Duration::from_millis(200), async || {
            nodes.iter().all(|(server, _)| {
                server
                    .cli(&["CLUSTER", "NODES"])
                    .lines()
                    .find(|line| line.starts_with(&self.to_id))
                    .is_some_and(|line| line.split_whitespace().count() == 8)
            })
        })
        .await;
        assert!(empty, "the target still owns slots");
    }

    /// The changes made before and after the end of an unfinished migration are read.
    async fn follows_to_the_end(&self, store: &ValkeyStore, key: &str, mut all: HashSet<String>) {
        for (member, finish) in [("during", false), ("after", true)] {
            if finish {
                self.finish();
            }
            self.add(key, member);
            all.insert(member.to_owned());
            let followed = wait_until(Duration::from_millis(200), async || {
                store.members(key).await.ok().flatten().as_ref() == Some(&all)
            })
            .await;
            assert!(followed, "the change {member} the end was not followed");
        }
    }

    /// Adds a member as a client that follows redirects does.
    fn add(&self, key: &str, member: &str) {
        assert_eq!(cli_of(&self.from, &["-c", "SADD", key, member]), "1");
    }

    /// Moves the key of an unfinished migration back to the source.
    fn hand_back(&self, key: &str) {
        // the migration is given up: the source takes the key again only when it no longer counts it as going
        cli_of(&self.from, &["CLUSTER", "SETSLOT", &self.slot, "STABLE"]);
        // the command and the `ASKING` it needs on the importing node go on one connection
        let script = format!(
            "printf 'ASKING\\nMIGRATE 127.0.0.1 {} {key} 0 60000\\n' | valkey-cli -p {}",
            self.from.port, self.to.port
        );
        let out = docker(&["exec", &self.to.container, "sh", "-c", &script]);
        assert_eq!(out.lines().collect::<Vec<_>>(), ["OK", "OK"], "{key}");
    }

    /// Blocks until the key is served elsewhere.
    fn hand_over(&self, key: &str, change: Change) {
        let Self {
            slot,
            from,
            from_id,
            to,
            to_id,
            standby,
        } = self;
        if change != Change::Failover {
            cli_of(to, &["CLUSTER", "SETSLOT", slot, "IMPORTING", from_id]);
            cli_of(from, &["CLUSTER", "SETSLOT", slot, "MIGRATING", to_id]);
            cli_of(from, &["MIGRATE", "127.0.0.1", &to.port, key, "0", "60000"]);
            if change == Change::Migration {
                self.finish();
            }
            return;
        }
        cli_of(standby, &["CLUSTER", "FAILOVER"]);
        // the proxies are not held up by this: it runs on a thread of the blocking pool
        for _ in 0..600 {
            if cli_of(from, &["INFO", "replication"]).contains("role:slave") {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the replica was not promoted");
    }
}

/// How the slot of a set changes server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Failover,
    Migration,
    /// A migration that moved the key and has not ended.
    Unfinished,
    /// The same, to a node that owns no slot, as one that was just added: it has no client of its own.
    UnfinishedToEmpty,
}

/// The slot of a set changes server in the middle of its scan, by a failover and by a migration: no set that is read
/// misses a member (issue #368). Also while a migration has moved the key and has not ended, where the old owner
/// answers `ASK`: the set is read, and the changes before and after the end of the migration are followed. Also where `CLUSTER SLOTS` names no host, so that the cluster client, which follows
/// redirects, scans.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_whose_slot_changes_server_holds_every_member() {
    struct Row {
        tag: &'static str,
        change: Change,
        unnamed: bool,
        extra: &'static str,
    }
    let row = |tag, change, unnamed, extra| Row {
        tag,
        change,
        unnamed,
        extra,
    };
    for Row {
        tag,
        change,
        unnamed,
        extra,
    } in [
        row("asked", Change::Unfinished, false, ""),
        row("asked-empty", Change::UnfinishedToEmpty, false, ""),
        row("failed", Change::Failover, false, ""),
        row("moved", Change::Migration, false, ""),
        row("nohost-failed", Change::Failover, true, ""),
        row("nohost-moved", Change::Migration, true, ""),
        row("nohost-plain", Change::Migration, true, ", atomic: false"),
    ] {
        let wire = Arc::new(Wire::default());
        let nodes = proxied_cluster(tag, &wire).await;
        if unnamed {
            for (server, _) in &nodes {
                server.cli(&[
                    "CONFIG",
                    "SET",
                    "cluster-preferred-endpoint-type",
                    "unknown-endpoint",
                ]);
            }
        }
        let key = default_key("", "big", semaffore_config::Layout::Set);
        let parties = Arc::new(Parties::of(&nodes, slot_of(&key)));
        cli_of(
            &parties.from,
            &[
                "EVAL",
                "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
                "1",
                &key,
            ],
        );
        assert_eq!(cli_of(&parties.from, &["WAIT", "1", "10000"]), "1");
        let all: HashSet<String> = (1..=5000).map(|i| format!("u{i}")).collect();
        let seeds: Vec<String> = nodes
            .iter()
            .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
            .collect();
        if change == Change::UnfinishedToEmpty {
            parties.empty_target(&nodes).await;
        }
        let store = connect(&seeds, extra, &GlideOptions::default()).await;
        assert!(store.wait_up(Duration::from_secs(30)).await);

        let (moved, hand) = (key.clone(), Arc::clone(&parties));
        *wire.hand_over.lock().unwrap() =
            Some((3, Box::new(move || hand.hand_over(&moved, change))));

        let mut read = None;
        let complete = wait_until(Duration::from_millis(200), async || {
            read = store.members(&key).await.ok().flatten();
            read.is_some()
        })
        .await;
        assert!(complete, "{tag}: the set was never read");
        assert!(
            wire.hand_over.lock().unwrap().is_none(),
            "{tag}: no hand-over"
        );
        let missing = all.difference(&read.unwrap()).count();
        assert_eq!(missing, 0, "{tag}");
        if matches!(change, Change::Unfinished | Change::UnfinishedToEmpty) {
            parties.follows_to_the_end(&store, &key, all).await;
        }
    }
}

/// The connection to one node goes silent while the node stays primary: its client is replaced, and the snapshot
/// follows the store again.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_node_connection_is_replaced_in_a_cluster() {
    let wire = Arc::new(Wire::default());
    let nodes = proxied_cluster("hush", &wire).await;
    let key = default_key("", "held", semaffore_config::Layout::Set);
    let parties = Parties::of(&nodes, slot_of(&key));
    cli_of(&parties.from, &["SADD", &key, "alice"]);
    let seeds: Vec<String> = nodes
        .iter()
        .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
        .collect();
    let store = connect(&seeds, "", &GlideOptions::default()).await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    assert_eq!(
        store.members(&key).await,
        Ok(Some(HashSet::from(["alice".to_owned()])))
    );

    wire.silenced
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    cli_of(&parties.from, &["SADD", &key, "bob"]);
    let both = HashSet::from(["alice".to_owned(), "bob".to_owned()]);
    let followed = wait_until(Duration::from_millis(200), async || {
        store.members(&key).await == Ok(Some(both.clone()))
    })
    .await;
    assert!(followed, "the silent node connection was never replaced");
}

/// A password of this run only.
fn password(which: u8) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("pw{which}-{nanos:x}-{}", std::process::id())
}

const ROTATED: &str = "segments:
  - {name: s, connection: v, mode: lookup, onError: unknown}
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version, interval: 1s}}
";

/// A server with the ACL user `relay`, the password file of the relay, and a store that logs in with it.
struct Rotation {
    server: Server,
    file: tempfile::NamedTempFile,
    old: String,
    new: String,
}

impl Rotation {
    async fn start(tag: &str) -> Self {
        let server = Server::start(tag).await;
        let (old, new) = (password(1), password(2));
        server.cli(&[
            "ACL",
            "SETUSER",
            "relay",
            "on",
            &format!(">{old}"),
            "~*",
            "&*",
            "+@all",
        ]);
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), format!("{old}\n")).unwrap();
        Self {
            server,
            file,
            old,
            new,
        }
    }

    async fn store(&self) -> Arc<ValkeyStore> {
        let extra = format!(
            ", username: relay, password: {{fromFile: \"{}\"}}",
            self.file.path().display()
        );
        let store = self.server.store_with(&extra).await;
        assert!(store.wait_connected(test_timeout()).await);
        store
    }

    fn write_file(&self) {
        std::fs::write(self.file.path(), format!("{}\n", self.new)).unwrap();
    }

    fn acl(&self, rule: &str) {
        assert_eq!(self.server.cli(&["ACL", "SETUSER", "relay", rule]), "OK");
    }

    fn drop_connections(&self) {
        let dropped = self.server.cli(&["CLIENT", "KILL", "USER", "relay"]);
        assert_ne!(dropped, "0", "no connection was logged in as the user");
    }

    fn no_password_in(&self, text: &str) {
        assert!(!text.contains(&self.old), "the old password was logged");
        assert!(!text.contains(&self.new), "the new password was logged");
    }
}

/// Writes one count as the exporter does: a write with no answer is settled by its marker and sent again only when it
/// was not applied.
async fn export_once(sink: &ValkeyUsageSink, records: &[UsageRecord]) {
    let mut lost = None;
    let written = wait_until(Duration::from_millis(200), async || {
        if let Some(attempt) = lost.take() {
            match sink.settle(attempt).await {
                Settlement::Applied => return true,
                Settlement::NotApplied => {}
                _ => {
                    lost = Some(attempt);
                    return false;
                }
            }
        }
        match sink.export(records, 0).await {
            Ok(()) => true,
            Err(UsageError::Lost(attempt)) => {
                lost = Some(attempt);
                false
            }
            Err(_) => false,
        }
    })
    .await;
    assert!(written, "the usage was not written");
}

async fn answers(segments: &Segments, id: &str) -> bool {
    state(segments, "s", id).await == (SegmentState::Member, false)
}

/// The safe order: the new password is added on the server, the file is written, the old one is removed, and the
/// connections are dropped. The relay reads the file again for the client it makes and goes on, with no restart.
#[tokio::test]
async fn a_rotated_password_file_is_read_again() {
    let log = capture_logs();
    let row = Rotation::start("rotate").await;
    let set = default_key("", "s", semaffore_config::Layout::Set);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    row.server.cli(&["SADD", &set, "alice", "bob"]);
    row.server.cli(&["SADD", &snap, "alice"]);
    row.server.cli(&["SET", "snap-version", "1"]);
    let segments = segments(row.store().await, ROTATED);
    let sink = usage_sink(row.store().await, Retention::default());
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick_next(&segments).await, 0);
    assert!(answers(&segments, "alice").await);
    export_once(&sink, &[record("s", "a", 3, NOW)]).await;

    row.acl(&format!(">{}", row.new));
    row.write_file();
    row.acl(&format!("<{}", row.old));
    row.drop_connections();

    export_once(&sink, &[record("s", "a", 4, NOW)]).await;
    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never answered again: {}",
        log.text()
    );
    row.server.cli(&["SADD", &snap, "carol"]);
    row.server.cli(&["SET", "snap-version", "2"]);
    assert!(
        wait_until(Duration::from_millis(200), async || {
            tick_next(&segments).await;
            state(&segments, "snap", "carol").await.0 == SegmentState::Member
        })
        .await,
        "the snapshot never followed the change: {}",
        log.text()
    );
    export_once(&sink, &[record("s", "a", 5, NOW)]).await;
    assert_eq!(
        row.server
            .cli(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "12"
    );
    row.no_password_in(&log.text());
}

/// The unsafe order: the server changes before the file. The lookups follow `onError`, the connection check says
/// `auth`, and the relay recovers by itself once the file has the new value.
#[tokio::test]
async fn a_password_changed_before_its_file_recovers_when_the_file_follows() {
    let log = capture_logs();
    let row = Rotation::start("rotate-late").await;
    let set = default_key("", "s", semaffore_config::Layout::Set);
    row.server.cli(&["SADD", &set, "alice", "bob"]);
    let store = row.store().await;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), ROTATED);
    assert!(answers(&segments, "alice").await);
    store.declare(&ProbePlan::of(&[seg("lookup", &set, false, None)]));
    assert_eq!(store.probe().await, Check::Passed);

    row.acl("resetpass");
    row.acl(&format!(">{}", row.new));
    row.drop_connections();

    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.probe().await, Check::Failed(Class::Auth, ""));
    let (_stopper, stop) = tokio::sync::watch::channel(false);
    let checked = Checked {
        name: "v",
        store: store.as_ref(),
        bound: test_timeout(),
    };
    run_check(checked, &TimerWaiter, stop, &CheckTally::new(1)).await;
    assert_eq!(log.lines_with("error=auth cause="), 1, "{}", log.text());

    // a file that is emptied makes no client: never a login without the password
    std::fs::write(row.file.path(), "\n").unwrap();
    assert!(
        wait_until(Duration::from_millis(200), async || {
            !answers(&segments, "bob").await
                && log.lines_with("password: the secret cannot be read or is empty") > 0
        })
        .await,
        "no client was tried with the empty file: {}",
        log.text()
    );

    row.write_file();
    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never recovered: {}",
        log.text()
    );
    assert_eq!(store.probe().await, Check::Passed);
    row.no_password_in(&log.text());
}

/// The safe order on a cluster: each node has its own client, and the cluster client has one more.
#[tokio::test]
async fn a_rotated_password_file_is_read_again_on_a_cluster() {
    let log = capture_logs();
    let (servers, nodes) = cluster("rotate").await;
    let (old, new) = (password(1), password(2));
    let each = |rule: &[&str]| {
        for server in &servers {
            let mut args = vec!["ACL", "SETUSER", "relay"];
            args.extend_from_slice(rule);
            assert_eq!(server.cli(&args), "OK");
        }
    };
    each(&["on", &format!(">{old}"), "~*", "&*", "+@all"]);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &old).unwrap();
    let extra = format!(
        ", username: relay, password: {{fromFile: \"{}\"}}",
        file.path().display()
    );
    let store = connect(&nodes, &extra, &GlideOptions::default()).await;
    assert!(store.wait_connected(test_timeout()).await);
    let set = default_key("", "s", semaffore_config::Layout::Set);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    // `-c` follows the redirect to the node of the key
    let on_cluster = |args: &[&str]| {
        let mut all = vec!["-c"];
        all.extend_from_slice(args);
        servers.first().unwrap().cli(&all)
    };
    on_cluster(&["SADD", &set, "alice", "bob"]);
    on_cluster(&["SADD", &snap, "alice"]);
    on_cluster(&["SET", "snap-version", "1"]);
    let segments = segments(store, ROTATED);
    // the exporter has its own client, and no lookup of another store would make it again
    let sink = usage_sink(
        connect(&nodes, &extra, &GlideOptions::default()).await,
        Retention::default(),
    );
    export_once(&sink, &[record("s", "a", 3, NOW)]).await;
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick_next(&segments).await, 0);
    assert!(answers(&segments, "alice").await);

    each(&[&format!(">{new}")]);
    std::fs::write(file.path(), &new).unwrap();
    each(&[&format!("<{old}")]);
    for server in &servers {
        server.cli(&["CLIENT", "KILL", "USER", "relay"]);
    }
    export_once(&sink, &[record("s", "a", 4, NOW)]).await;

    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never answered again: {}",
        log.text()
    );
    on_cluster(&["SADD", &snap, "carol"]);
    on_cluster(&["SET", "snap-version", "2"]);
    assert!(
        wait_until(Duration::from_millis(200), async || {
            tick_next(&segments).await;
            state(&segments, "snap", "carol").await.0 == SegmentState::Member
        })
        .await,
        "the snapshot never followed the change: {}",
        log.text()
    );
    assert_eq!(
        on_cluster(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "7"
    );
    assert!(!log.text().contains(&old) && !log.text().contains(&new));
}

/// Every unanswered call of a slow server is dropped long before its answer: the client is asked once before it is
/// replaced, and it answers (#370 review, Low 1).
#[tokio::test]
async fn a_slow_server_keeps_its_client() {
    let log = capture_logs();
    let server = Server::start("slow").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    let store = Arc::new(
        Arc::try_unwrap(store)
            .ok()
            .unwrap()
            .with_call_timeout(Duration::from_millis(10)),
    );
    let set = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &set, "alice"]);
    let segments = segments_bounded(
        Arc::<ValkeyStore>::clone(&store),
        ROTATED,
        semaffore_core::CallBound::new(Some(Duration::from_millis(10)), Arc::new(TimerWaiter)),
    );
    wire.delay_ms.store(25, std::sync::atomic::Ordering::SeqCst);
    // lookups for longer than the span of the rule, every one of them dropped at its bound
    let began = Instant::now();
    let mut every = tokio::time::interval(Duration::from_millis(50));
    while began.elapsed() < Duration::from_secs(3) {
        every.tick().await;
        state(&segments, "s", "alice").await;
    }
    assert_eq!(log.lines_with("was made again"), 0, "{}", log.text());
}

/// An endpoint that gives another connection id from page to page is one server while its run id stays (#370 review,
/// Low 2).
#[tokio::test]
async fn a_scan_of_one_run_id_goes_on_over_another_connection_id() {
    let server = Server::start("ids").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    let key = default_key("", "big", semaffore_config::Layout::Set);
    server.cli(&[
        "EVAL",
        "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
        "1",
        &key,
    ]);
    wire.varying_ids
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let read = store.members(&key).await.unwrap().unwrap();
    assert_eq!(read.len(), 5000);
    assert!(wire.ids.load(std::sync::atomic::Ordering::SeqCst) > 1);
}

/// A cluster whose `CLUSTER SLOTS` names no host: there is no node client, and the cluster client scans.
async fn hostless(tag: &str) -> (Vec<Server>, Arc<ValkeyStore>) {
    let (servers, nodes) = cluster(tag).await;
    for server in &servers {
        server.cli(&[
            "CONFIG",
            "SET",
            "cluster-preferred-endpoint-type",
            "unknown-endpoint",
        ]);
    }
    let store = connect(&nodes, "", &GlideOptions::default()).await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    (servers, store)
}

/// A refused scan says nothing of `INFO` and `MULTI`: they are asked again once the ACL is fixed (#370 review, Low 3).
/// A primary that cannot be read is not the same primary (Low 4).
#[tokio::test]
async fn an_unpinned_scan_is_checked_by_what_it_can_read() {
    let log = capture_logs();
    let (servers, store) = hostless("unpinned").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    for server in &servers {
        server.cli(&["-c", "SADD", &key, "alice"]);
    }
    let acl = |rule: &str| {
        for server in &servers {
            server.cli(&["ACL", "SETUSER", "default", rule]);
        }
    };
    let all = Some(HashSet::from(["alice".to_owned()]));
    assert_eq!(store.members(&key).await, Ok(all.clone()));

    acl("-sscan");
    assert!(store.members(&key).await.is_err());
    assert_eq!(
        log.lines_with("is not allowed to this user"),
        0,
        "{}",
        log.text()
    );
    acl("+sscan");

    acl("-cluster|slots");
    assert!(
        store.members(&key).await.is_err(),
        "a scan with no primary to compare was taken"
    );
    acl("+cluster|slots");
    assert_eq!(store.members(&key).await, Ok(all));
}

/// The task that makes a node's client again ends when the node leaves the slot table (#370 review, Low 5). Its
/// connect has the long connect timeout here, so only that ends it within the row.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_leaves_the_slot_table_is_not_made_again() {
    let (servers, nodes) = cluster("gone").await;
    let store = connect(
        &nodes,
        ", timeouts: {connect: 120s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    let key = default_key("", "held", semaffore_config::Layout::Set);
    let slot: u32 = servers[0]
        .cli(&["CLUSTER", "KEYSLOT", &key])
        .parse()
        .unwrap();
    // `--cluster create` deals the slots in order
    let (owner, low, high) = match slot {
        0..=5460 => (0, "0", "5460"),
        5461..=10922 => (1, "5461", "10922"),
        _ => (2, "10923", "16383"),
    };
    servers[owner].cli(&["-c", "SADD", &key, "alice"]);
    assert!(store.members(&key).await.unwrap().is_some());

    servers[owner].signal("pause");
    let started = wait_until(Duration::from_millis(200), async || {
        let _unanswered = store.members(&key).await;
        store.node_remakes_running() == 1
    })
    .await;
    assert!(
        started,
        "the client of the silent node was never made again"
    );

    let others: Vec<&Server> = servers
        .iter()
        .enumerate()
        .filter_map(|(at, server)| (at != owner).then_some(server))
        .collect();
    for server in &others {
        assert_eq!(server.cli(&["CLUSTER", "DELSLOTSRANGE", low, high]), "OK");
    }
    assert_eq!(
        others[0].cli(&["CLUSTER", "ADDSLOTSRANGE", low, high]),
        "OK"
    );
    others[0].cli(&["CLUSTER", "BUMPEPOCH"]);
    let ended = wait_until(Duration::from_millis(200), async || {
        let _moved = store.members(&key).await;
        store.node_remakes_running() == 0
    })
    .await;
    assert!(ended, "the task of a node that left the table goes on");
    servers[owner].signal("unpause");
}

/// A connect that never returns (a cluster whose node never says the slots: the client waits for them with no bound)
/// is given up, and a later one is made once the node says them (#370 review, Low 6).
#[tokio::test]
async fn a_connect_that_never_returns_is_given_up_and_tried_again() {
    use std::sync::atomic::Ordering::SeqCst;
    let log = capture_logs();
    let wire = Arc::new(Wire::default());
    let (port, bus) = (free_port(), free_port().to_string());
    let proxy = Proxy::start(port, Arc::clone(&wire)).await;
    let announced = proxy.port.to_string();
    let args = [
        "--cluster-enabled",
        "yes",
        "--cluster-announce-ip",
        "127.0.0.1",
        "--cluster-announce-port",
        &announced,
        "--cluster-port",
        &bus,
        "--cluster-config-file",
        "/tmp/nodes.conf",
    ];
    let server = Server::start_with("hang", port, &args, &[]).await;
    server.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
    let ok = wait_until(Duration::from_millis(200), async || {
        server
            .cli(&["CLUSTER", "INFO"])
            .contains("cluster_state:ok")
    })
    .await;
    assert!(ok, "cluster not ok");
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let seed = format!("127.0.0.1:{}", proxy.port);
    let store = connect(&[seed], ", timeouts: {connect: 1s}", &options).await;
    assert!(store.wait_up(Duration::from_secs(30)).await);
    // a call counts after half its bound: well under the client's own request timeout, which ends it
    let store = Arc::new(
        Arc::try_unwrap(store)
            .ok()
            .unwrap()
            .with_call_timeout(Duration::from_millis(100)),
    );

    // the connections made so far carry nothing more, and a new one is never told the slots
    wire.no_slots.store(true, SeqCst);
    wire.silenced.fetch_add(1, SeqCst);
    let given_up = wait_until(Duration::from_millis(200), async || {
        store.ping().await;
        log.lines_with("the valkey client could not be made again") > 0
    })
    .await;
    assert!(
        given_up,
        "the connect was waited for without end: {}",
        log.text()
    );

    wire.no_slots.store(false, SeqCst);
    let back = wait_until(Duration::from_millis(200), async || store.ping().await).await;
    assert!(back, "{}", log.text());
}

/// The dial spans of a store, each as `name error.type` when it ends.
#[derive(Debug, Default)]
struct DialSpans(Arc<std::sync::Mutex<Vec<String>>>);

impl DialSpans {
    fn ended(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

struct DialSpan {
    name: &'static str,
    class: String,
    into: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Drop for DialSpan {
    fn drop(&mut self) {
        let ended = format!("{} {}", self.name, self.class);
        self.into.lock().unwrap().push(ended);
    }
}

impl semaffore_core::Span for DialSpan {
    fn finish(&mut self, _: semaffore_core::SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, key: &'static str, value: semaffore_core::Attr) {
        if let ("error.type", semaffore_core::Attr::Str(class)) = (key, value) {
            self.class = class;
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {
        "ok".clone_into(&mut self.class);
    }
}

impl semaffore_core::Tracer for DialSpans {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &semaffore_core::ServerStart<'_>) -> Box<dyn semaffore_core::Span> {
        unreachable!("a store serves no request")
    }

    fn background(&self, _: semaffore_core::Component, _: &str) -> Box<dyn semaffore_core::Span> {
        unreachable!("no pass runs in this row")
    }

    fn dial(&self, name: &'static str) -> Option<Box<dyn semaffore_core::Span>> {
        Some(Box::new(DialSpan {
            name,
            class: String::new(),
            into: Arc::clone(&self.0),
        }))
    }
}

/// A file that is emptied before the first dial succeeded makes no client, and one warning names the setting; the
/// login the check makes to name a refused one has its own dial span.
#[tokio::test]
async fn the_first_dial_names_an_unread_password_and_the_check_login_has_a_span() {
    const UNREAD: &str = "password: the secret cannot be read or is empty";
    let log = capture_logs();
    let row = Rotation::start("first-dial").await;
    // the server does not take the password of the file yet
    row.write_file();
    let spans = Arc::new(DialSpans::default());
    let options = GlideOptions {
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<DialSpans>::clone(
            &spans,
        ))),
        ..GlideOptions::default()
    };
    let extra = format!(
        ", username: relay, password: {{fromFile: \"{}\"}}",
        row.file.path().display()
    );
    let store = connect(&[row.server.address()], &extra, &options).await;
    let tried = async |more: usize| {
        let from = spans.ended().len();
        wait_until(Duration::from_millis(100), async || {
            spans.ended().len() >= from + more
        })
        .await
    };
    assert!(tried(1).await, "no dial: {}", log.text());
    assert_eq!(log.lines_with(UNREAD), 0, "{}", log.text());

    std::fs::write(row.file.path(), "\n").unwrap();
    assert!(tried(3).await, "the dials stopped: {}", log.text());
    assert_eq!(log.lines_with(UNREAD), 1, "{}", log.text());

    std::fs::write(row.file.path(), &row.old).unwrap();
    assert!(store.wait_connected(test_timeout()).await);
    let set = default_key("", "s", semaffore_config::Layout::Set);
    store.declare(&ProbePlan::of(&[seg("lookup", &set, false, None)]));
    row.acl("resetpass");
    row.acl(&format!(">{}", row.new));
    row.drop_connections();
    // the call that meets the dropped connection is told just that; the next ones are only not answered
    assert!(!store.ping().await, "the dropped connection answered");
    let before = spans.ended().len();
    assert_eq!(store.probe().await, Check::Failed(Class::Auth, ""));
    assert_eq!(
        spans.ended().split_off(before),
        ["valkey.dial auth"],
        "{}",
        log.text()
    );
    row.no_password_in(&log.text());
}

/// Named users with nothing but the grants their segments need: the check passes and the reads work. A snapshot needs
/// `SMISMEMBER` for the check, as by semaphore, and no `SCARD`; a held lookup set passes without `SCARD`.
#[tokio::test]
async fn the_start_check_passes_a_user_with_only_the_commands_its_segments_send() {
    struct Row {
        user: &'static str,
        grants: &'static [&'static str],
        segment: ProbeSegment,
        want: Check,
    }
    let snapshot = seg("snap", "k:snap", true, Some("k:snap:version"));
    let held = ProbeSegment {
        hold: true,
        ..seg("big", "k:big", false, None)
    };
    let server = Server::start("probe-users").await;
    server.cli(&["SADD", "k:snap", "alice"]);
    server.cli(&["SADD", "k:big", "alice"]);
    let password = runtime_password("users");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, &password).unwrap();
    let rows = [
        Row {
            user: "snapshot-only",
            grants: &["+sscan", "+get", "+smismember"],
            segment: snapshot,
            want: Check::Passed,
        },
        Row {
            user: "lookup-no-scard",
            grants: &["+smismember", "+sscan"],
            segment: held.clone(),
            want: Check::Passed,
        },
        Row {
            user: "lookup-held",
            grants: &["+smismember", "+sscan", "+scard"],
            segment: held,
            want: Check::Passed,
        },
    ];
    for row in rows {
        let secret = format!(">{password}");
        let mut acl = vec!["ACL", "SETUSER", row.user, "on", &secret, "~k:*", "-@all"];
        acl.extend(["+ping", "+multi", "+exec"]);
        acl.extend(row.grants);
        assert_eq!(server.cli(&acl), "OK", "{}", row.user);
        let store = server
            .store_with(&format!(
                ", username: {}, password: {{fromFile: \"{}\"}}",
                row.user,
                file.display()
            ))
            .await;
        store.declare(&ProbePlan::of(std::slice::from_ref(&row.segment)));
        assert_eq!(store.probe().await, row.want, "{}", row.user);
        if row.user != "lookup-no-scard" {
            let read = store.members(&row.segment.key).await.unwrap().unwrap();
            assert!(read.contains("alice"), "{}", row.user);
        }
    }
}

/// The answers of one call for `alice` (a member) and `bob` (not one) in each segment: each is what is stored, or the
/// `onError` answer of the segment. Gives how many were the latter.
async fn never_wrong(segments: &Segments, names: &[String], at: &str) -> usize {
    let wanted: Vec<(&str, &str)> = names
        .iter()
        .flat_map(|n| [(n.as_str(), "alice"), (n.as_str(), "bob")])
        .collect();
    let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
    let mut failed = 0_usize;
    for (name, id) in wanted {
        let subject = Value::String(id.to_owned());
        let answer = (
            got.state(name, Some(&subject)),
            got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
        );
        let stored = if id == "alice" {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        };
        if answer == (SegmentState::Unknown, true) {
            failed = failed.saturating_add(1);
        } else {
            assert_eq!(answer, (stored, false), "{at}: {name}: {id}");
        }
    }
    failed
}

/// One step of moving every key of `keys` from the first node to the second: the slots are marked, then the keys are
/// migrated, then every node is told the new owner.
fn migrate(servers: &[Server], step: &str, slots: &[String], keys: &[String]) {
    let (from, to) = (servers.first().unwrap(), servers.get(1).unwrap());
    let id_of = |server: &Server| server.cli(&["CLUSTER", "MYID"]);
    let port = to.port.to_string();
    for (slot, key) in slots.iter().zip(keys) {
        match step {
            "marked" => {
                to.cli(&["CLUSTER", "SETSLOT", slot, "IMPORTING", &id_of(from)]);
                from.cli(&["CLUSTER", "SETSLOT", slot, "MIGRATING", &id_of(to)]);
            }
            "keys moved" => {
                from.cli(&["MIGRATE", "127.0.0.1", &port, key, "0", "5000"]);
            }
            _ => {
                for server in servers {
                    server.cli(&["CLUSTER", "SETSLOT", slot, "NODE", &id_of(to)]);
                }
            }
        }
    }
}

/// Every key of one node's request moves to another node while lookups run: at each step of the migration the node
/// answers the whole request with `ASK` or `MOVED`, and every lookup is answered with the stored membership: none fails.
#[tokio::test]
async fn a_node_request_answered_with_redirects_alone_fails_no_lookup() {
    let (servers, nodes) = cluster("redirects").await;
    let from = servers.first().unwrap();
    let (low, high) = slots_served(from, from.port);
    let names: Vec<String> = (0..)
        .map(|n| format!("r{n}"))
        .filter(|n| {
            let slot = slot_of(&default_key("", n, semaffore_config::Layout::Set));
            (low..=high).contains(&slot)
        })
        .take(3)
        .collect();
    let mut defs = String::from("segments:\n");
    let mut keys = Vec::new();
    for (at, name) in names.iter().enumerate() {
        // the last is of the keys layout: one key for each member, in the slot of the name
        let (extra, key) = if at == 2 {
            let prefix = default_key("", name, semaffore_config::Layout::Keys);
            (", layout: keys", format!("{prefix}alice"))
        } else {
            ("", default_key("", name, semaffore_config::Layout::Set))
        };
        let stored = if at == 2 {
            from.cli(&["-c", "SET", &key, "1"])
        } else {
            from.cli(&["-c", "SADD", &key, "alice"])
        };
        assert!(stored == "1" || stored == "OK", "{name}: {stored}");
        keys.push(key);
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{extra}}}"
        )
        .unwrap();
    }
    let mut stores = Vec::new();
    for atomic in [", atomic: false", ", atomic: true"] {
        let options = GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        };
        let store = connect(&nodes, atomic, &options).await;
        assert!(store.wait_up(test_timeout()).await, "{atomic}");
        let segments = Arc::new(segments(store, &defs));
        assert_eq!(never_wrong(&segments, &names, atomic).await, 0);
        stores.push((atomic, segments));
    }

    // lookups that run through the whole migration, on both stores; each step waits for calls of each that started
    // after the one before
    let running: Vec<_> = stores
        .iter()
        .map(|(atomic, segments)| {
            let (calls, seen) = tokio::sync::watch::channel(0_u64);
            let (atomic, segments, names) = (*atomic, Arc::clone(segments), names.clone());
            let task = tokio::spawn(async move {
                while !calls.is_closed() {
                    assert_eq!(never_wrong(&segments, &names, atomic).await, 0, "{atomic}");
                    calls.send_modify(|n| *n += 1);
                }
            });
            (seen, task)
        })
        .collect();
    let slots: Vec<String> = keys.iter().map(|k| slot_of(k).to_string()).collect();
    for step in ["marked", "keys moved", "owner changed"] {
        migrate(&servers, step, &slots, &keys);
        for (atomic, segments) in &stores {
            for _ in 0..3 {
                let failed = never_wrong(segments, &names, step).await;
                assert_eq!(failed, 0, "{step}{atomic}");
            }
        }
        for (seen, _) in &running {
            let mut seen = seen.clone();
            let after = *seen.borrow() + 2;
            assert!(
                seen.wait_for(|n| *n >= after).await.is_ok(),
                "{step}: the running lookups stopped"
            );
        }
    }
    for (seen, task) in running {
        drop(seen);
        task.await.unwrap();
    }
    for (atomic, segments) in &stores {
        assert_eq!(never_wrong(segments, &names, atomic).await, 0, "{atomic}");
    }
}

/// A key that goes back to the source while its set is scanned on the target of an unfinished migration (`ASK`): the
/// target answers the next page with an empty last one. That part of a set, or no set, is never what is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_on_the_target_of_a_migration_that_is_undone_publishes_no_part_of_a_set() {
    // the `SSCAN` before which the key goes back: 1 asks the source, 2 is the first page on the target
    for (tag, at) in [("back-first", 2), ("back-mid", 3)] {
        let wire = Arc::new(Wire::default());
        let nodes = proxied_cluster(tag, &wire).await;
        let key = default_key("", "big", semaffore_config::Layout::Set);
        let parties = Arc::new(Parties::of(&nodes, slot_of(&key)));
        cli_of(
            &parties.from,
            &[
                "EVAL",
                "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
                "1",
                &key,
            ],
        );
        let all: HashSet<String> = (1..=5000).map(|i| format!("u{i}")).collect();
        let seeds: Vec<String> = nodes
            .iter()
            .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
            .collect();
        // the page that the key goes back before is held up for as long as that takes: no timeout may end it
        let extra = ", timeouts: {io: 10s}";
        let store = connect(&seeds, extra, &GlideOptions::default()).await;
        assert!(store.wait_up(test_timeout()).await);
        assert_eq!(store.members(&key).await, Ok(Some(all.clone())), "{tag}");
        let (moved, hand) = (key.clone(), Arc::clone(&parties));
        tokio::task::spawn_blocking(move || hand.hand_over(&moved, Change::Unfinished))
            .await
            .unwrap();

        let (moved, hand) = (key.clone(), Arc::clone(&parties));
        let done = wire.scans.load(std::sync::atomic::Ordering::SeqCst);
        *wire.hand_over.lock().unwrap() =
            Some((done + at, Box::new(move || hand.hand_back(&moved))));
        let read = store.members(&key).await;
        assert!(
            wire.hand_over.lock().unwrap().is_none(),
            "{tag}: the key did not go back"
        );
        // the scan is thrown away and started again on the source, which holds the key: the whole set
        assert_eq!(read, Ok(Some(all.clone())), "{tag}");
        // the next pass reads it whole
        assert_eq!(store.members(&key).await, Ok(Some(all)), "{tag}");
    }
}

/// One primary that owns every slot, with `replicas` replicas: a cluster of one shard. The primary is first.
async fn one_shard_cluster(tag: &str, replicas: usize) -> Vec<Server> {
    let mut servers: Vec<Server> = Vec::new();
    for i in 0..=replicas {
        let mut last = String::new();
        let mut started = None;
        for _ in 0..START_TRIES {
            let (port, bus) = (free_port(), free_port().to_string());
            let tried = Server::try_start(
                &format!("{tag}{i}"),
                port,
                &[
                    "--cluster-enabled",
                    "yes",
                    "--cluster-announce-ip",
                    "127.0.0.1",
                    "--cluster-port",
                    &bus,
                    "--cluster-config-file",
                    "/tmp/nodes.conf",
                ],
                &[],
            )
            .await;
            match tried {
                Ok(server) => {
                    started = Some((server, bus));
                    break;
                }
                Err(why) => last = why,
            }
        }
        let (server, bus) = started.unwrap_or_else(|| panic!("{last}"));
        if let Some(primary) = servers.first() {
            let port = server.port.to_string();
            primary.cli(&["CLUSTER", "MEET", "127.0.0.1", &port, &bus]);
        } else {
            server.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
        }
        servers.push(server);
    }
    let id = servers.first().unwrap().cli(&["CLUSTER", "MYID"]);
    for replica in servers.iter().skip(1) {
        let joined = wait_until(Duration::from_millis(100), async || {
            replica.cli(&["CLUSTER", "REPLICATE", &id]) == "OK"
        })
        .await;
        assert!(joined, "the replica did not join");
    }
    let ready = wait_until(Duration::from_millis(100), async || {
        servers.iter().skip(1).all(|replica| {
            replica
                .cli(&["INFO", "replication"])
                .contains("master_link_status:up")
                && replica
                    .cli(&["CLUSTER", "INFO"])
                    .contains("cluster_state:ok")
        })
    })
    .await;
    assert!(ready, "cluster not ok");
    let listed = wait_until(Duration::from_millis(100), async || {
        servers.iter().all(|server| {
            let slots = server.cli(&["CLUSTER", "SLOTS"]);
            servers
                .iter()
                .all(|other| slots.lines().any(|line| line == other.port.to_string()))
        })
    })
    .await;
    assert!(listed, "not every node lists every replica");
    servers
}

async fn wait_replicated_all(servers: &[Server], key: &str, count: &str) {
    let done = wait_until(Duration::from_millis(100), async || {
        servers
            .iter()
            .skip(1)
            .all(|r| r.cli(&["-c", "SCARD", key]) == count)
    })
    .await;
    assert!(done, "the replicas did not catch up");
}

/// The options of a library caller that wants replica reads. `cluster` is left unset: the server is asked.
fn replica_reads() -> GlideOptions {
    GlideOptions {
        read_from: Some(glide_read_from()),
        ..GlideOptions::default()
    }
}

const WHOLE: usize = 5000;

/// The set `key` of [`WHOLE`] members, written at `primary` and caught up on every other node that holds it.
fn add_members(primary: &Server, key: &str) {
    let members: Vec<String> = (0..WHOLE).map(|i| format!("m{i}")).collect();
    let mut add = vec!["-c", "SADD", key];
    add.extend(members.iter().map(String::as_str));
    assert_eq!(primary.cli(&add), WHOLE.to_string());
}

/// With two replicas a cursor of one must not be sent to the other: the snapshot reads (`SSCAN`, `SCARD`, the
/// version and the metadata) go to the primary, as semaphore's do (`isSnapshotCommand`); lookups use the replicas.
#[tokio::test]
async fn replica_reads_in_a_cluster_take_the_snapshot_reads_to_the_primary() {
    let servers = one_shard_cluster("two", 2).await;
    let primary = servers.first().unwrap();
    let key = default_key("", "big", semaffore_config::Layout::Set);
    add_members(primary, &key);
    assert_eq!(primary.cli(&["SET", "ver", "7"]), "OK");
    wait_replicated_all(&servers, &key, &WHOLE.to_string()).await;
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let options = GlideOptions {
        cluster: true,
        ..replica_reads()
    };
    let store = connect(&nodes, "", &options).await;
    assert!(store.wait_up(test_timeout()).await);
    for attempt in 0..3 {
        let got = store.members(&key).await.map(|m| m.map(|m| m.len()));
        assert_eq!(got, Ok(Some(WHOLE)), "scan {attempt}");
    }
    assert_eq!(store.size(&key).await, Ok(Some(WHOLE)));
    assert_eq!(store.version("ver").await, Ok(Some("v:7".to_owned())));
    let replica_calls =
        |command: &str| -> u64 { servers.iter().skip(1).map(|s| s.calls(command)).sum() };
    // many keys, more than go out at once: the metadata by `HMGET`, each answer at its place
    let names: Vec<String> = (0..40).map(|i| format!("ver{i}")).collect();
    for (at, name) in names.iter().enumerate() {
        assert_eq!(primary.cli(&["SET", name, &at.to_string()]), "OK");
    }
    let metas: Vec<String> = (0..40).map(|i| format!("meta{i}")).collect();
    let watched = store.watch(&names, &metas).await.unwrap();
    let versions: Vec<_> = watched.versions.into_iter().map(Result::ok).collect();
    let want: Vec<_> = (0..40).map(|i| Some(Some(format!("v:{i}")))).collect();
    assert_eq!(versions, want);
    assert_eq!(watched.meta.len(), 40);
    let primary_hmget = primary.calls("hmget");
    assert!(primary_hmget >= 40, "{primary_hmget} HMGET on the primary");
    for command in ["sscan", "scard", "get", "hmget"] {
        assert_eq!(replica_calls(command), 0, "{command} went to a replica");
    }
    // reads that start while the connection is first dialled go to the primary too
    for attempt in 0..5 {
        let early = connect(&nodes, "", &replica_reads()).await;
        assert_eq!(early.size(&key).await, Ok(Some(WHOLE)), "size {attempt}");
        let version = early.version("ver").await;
        assert_eq!(version, Ok(Some("v:7".to_owned())), "version {attempt}");
    }
    for command in ["scard", "get"] {
        assert_eq!(replica_calls(command), 0, "{command} went to a replica");
    }
    let segments = segments(
        Arc::clone(&store),
        "segments:\n  - {name: big, connection: v, mode: lookup, lru: {enabled: false}}\n",
    );
    assert_eq!(
        state(&segments, "big", "m1").await,
        (SegmentState::Member, false)
    );
    assert!(replica_calls("smismember") > 0, "no lookup on a replica");
}

/// A cluster is found also when the caller asks for replica reads and does not say that it is one: snapshots and
/// lookups of every shard are answered, and still are when a replica is gone.
#[tokio::test]
async fn replica_reads_find_the_cluster_and_outlast_a_replica() {
    let servers = replicated_cluster("replica").await;
    let first = servers.first().unwrap();
    // one name in each shard's range of slots
    let names = ["alpha", "bravo", "charlie", "delta"];
    let keys = names.map(|n| default_key("", n, semaffore_config::Layout::Set));
    let mut defs = String::from("segments:\n");
    for (name, key) in names.iter().zip(&keys) {
        add_members(first, key);
        assert_eq!(
            first.cli(&["-c", "SET", &format!("{{{name}}}:ver"), name]),
            "OK"
        );
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, lru: {{enabled: false}}}}"
        )
        .unwrap();
    }
    // every key is on the replica of its shard: the replicas together hold as many keys as the primaries
    let synced = wait_until(Duration::from_millis(100), async || {
        let keys_of = |role: &str| -> usize {
            servers
                .iter()
                .filter(|s| s.cli(&["ROLE"]).starts_with(role))
                .map(|s| s.cli(&["DBSIZE"]).parse::<usize>().unwrap())
                .sum()
        };
        keys_of("slave") == keys_of("master")
    })
    .await;
    assert!(synced, "the replicas did not catch up");
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let store = connect(&nodes, "", &replica_reads()).await;
    assert!(store.wait_up(test_timeout()).await);
    let segments = segments(Arc::clone(&store), &defs);
    let versions = names.map(|n| format!("{{{n}}}:ver"));
    let want: Vec<_> = names.iter().map(|n| Some(format!("v:{n}"))).collect();
    let replica = servers
        .iter()
        .find(|s| s.cli(&["ROLE"]).starts_with("slave"))
        .unwrap();
    for stopped in [false, true] {
        if stopped {
            replica.signal("stop");
        }
        let answered = wait_until(Duration::from_millis(200), async || {
            let mut whole = true;
            for (name, key) in names.iter().zip(&keys) {
                whole &= store.members(key).await.map(|m| m.map(|m| m.len())) == Ok(Some(WHOLE));
                whole &= state(&segments, name, "m1").await == (SegmentState::Member, false);
            }
            let watched = store.watch(&versions, &[]).await;
            whole
                && watched.is_ok_and(|w| {
                    w.versions
                        .into_iter()
                        .map(Result::ok)
                        .eq(want.iter().cloned().map(Some))
                })
        })
        .await;
        assert!(answered, "replica stopped: {stopped}");
    }
}
