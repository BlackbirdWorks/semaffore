//! The whole relay (bootstrap, wiring, loader, router, flusher) on a real Valkey cluster of three nodes (9.1 by
//! digest): lookup segments whose keys lie on nodes other than the seed, and the usage export. The expected answers
//! are those of the Go relay on the same data. Feature `emulator`; the containers are started by the test, bounded by
//! `PING` polls, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use rstest::rstest;
use semaffore_testhelpers::NoWait;
use semaffore_testhelpers::word_of;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::{Registry, Status};
use semaffore_http::{AppState, router};
use semaffore_loader::Loader;
use semaffore_testhelpers::{FixedClock, free_port, wait_until};
use semaffore_usage::Flusher;
use semaffore_valkey::slot_of;
use tokio::net::TcpListener;
use tokio::process::Command;

const WORD_FIELD: &str = "password";

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";
/// The last slot of the first of the three nodes, the seed of the rows with one address.
const SEED_SLOTS_END: u16 = 5460;
/// Segments of the `set` layout; `delta` and `echo` check their key (`missingKey: unknown`), so they are read in a
/// transaction.
const SETS: [&str; 5] = ["alpha", "bravo", "charlie", "delta", "echo"];
/// Segments of the `keys` layout.
const KEYS: [&str; 3] = ["kalpha", "kbravo", "kcharlie"];
const MIXED: [&str; 5] = ["alpha", "bravo", "kalpha", "charlie", "kbravo"];
/// 2099-12-31T23:59:59Z, far in the future so that no expiry removes a usage key under the test.
const AT: i64 = 4_102_444_799;
/// The words of the API key of the flag set.
const TENANT: &str = "tenant caller";
/// How often a container is asked whether it is ready.
const POLL: Duration = Duration::from_millis(100);
/// The words of the password of the ACL users.
const USER_WORDS: &str = "store phrase";

fn api_key() -> String {
    word_of(TENANT)
}

async fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().await.unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A Valkey container, removed on drop.
struct Server {
    id: String,
    port: u16,
}

impl Server {
    /// A server that is up, with the arguments of `args` for the chosen port; a port taken in between is tried again.
    async fn start(cluster: bool) -> Self {
        for _ in 0..3 {
            let (port, bus) = (free_port().to_string(), free_port().to_string());
            let owner = semaffore_testhelpers::containers::owned();
            let image = semaffore_testhelpers::pulled(IMAGE);
            let mut args = vec![
                "run",
                "--label",
                &owner,
                "-d",
                "--network",
                "host",
                &image,
                "valkey-server",
                "--bind",
                "127.0.0.1",
                "--port",
                &port,
            ];
            if cluster {
                args.extend([
                    "--cluster-enabled",
                    "yes",
                    "--cluster-announce-ip",
                    "127.0.0.1",
                    "--cluster-port",
                    &bus,
                    "--cluster-config-file",
                    "/tmp/nodes.conf",
                ]);
            }
            let id = docker(&args).await;
            assert!(!id.is_empty(), "docker run gave no container id");
            let server = Self {
                id,
                port: port.parse().unwrap(),
            };
            let settled = wait_until(POLL, async || {
                server.cli(&["PING"]).await == "PONG" || !server.running().await
            })
            .await;
            if settled && server.running().await {
                return server;
            }
        }
        panic!("no valkey server started");
    }

    fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    async fn running(&self) -> bool {
        docker(&["inspect", "-f", "{{.State.Running}}", &self.id]).await == "true"
    }

    async fn cli(&self, args: &[&str]) -> String {
        let port = self.port.to_string();
        let mut all = vec!["exec", &self.id, "valkey-cli", "-p", &port];
        all.extend_from_slice(args);
        docker(&all).await
    }

    /// Calls the server has counted for a command (`INFO commandstats`).
    async fn calls(&self, command: &str) -> u64 {
        let info = self.cli(&["INFO", "commandstats"]).await;
        let prefix = format!("cmdstat_{command}:calls=");
        info.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|rest| rest.split(',').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    }
}

/// The commands of lookups the nodes were sent so far, the ones they refused (`CLUSTERDOWN`) included.
async fn lookups_sent(nodes: &[Server]) -> u64 {
    calls_of(nodes, &["multi", "smismember", "exists"]).await
}

/// The calls, the refused ones included, that one line of `INFO commandstats` counts for one of `commands`.
fn calls_in(line: &str, commands: &[&str]) -> u64 {
    let Some((name, counts)) = line
        .strip_prefix("cmdstat_")
        .and_then(|line| line.split_once(':'))
    else {
        return 0;
    };
    if !commands.contains(&name) {
        return 0;
    }
    let mut sent = 0_u64;
    for count in counts.trim().split(',') {
        if let Some(("calls" | "rejected_calls", n)) = count.split_once('=') {
            sent = sent.saturating_add(n.parse().unwrap());
        }
    }
    sent
}

/// The calls of these commands that the nodes have counted so far, the refused ones included.
async fn calls_of(nodes: &[Server], commands: &[&str]) -> u64 {
    let mut sent = 0_u64;
    for node in nodes {
        let info = node.cli(&["INFO", "commandstats"]).await;
        for line in info.lines() {
            sent = sent.saturating_add(calls_in(line, commands));
        }
    }
    sent
}

impl Drop for Server {
    fn drop(&mut self) {
        // a drop cannot await: the removal at the end of a test blocks
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", "-v", &self.id])
            .output();
    }
}

async fn cluster() -> Vec<Server> {
    cluster_with(&[]).await
}

/// A cluster of three nodes, each given `settings` after its start.
async fn cluster_with(settings: &[[&str; 2]]) -> Vec<Server> {
    let mut nodes = Vec::new();
    for _ in 0..3 {
        let node = Server::start(true).await;
        for [name, value] in settings {
            assert_eq!(node.cli(&["CONFIG", "SET", name, value]).await, "OK");
        }
        nodes.push(node);
    }
    let addresses: Vec<String> = nodes.iter().map(Server::address).collect();
    let mut create = vec!["--cluster", "create"];
    create.extend(addresses.iter().map(String::as_str));
    create.push("--cluster-yes");
    let out = nodes.first().unwrap().cli(&create).await;
    assert!(out.contains("All 16384 slots covered"), "{out}");
    for node in &nodes {
        let formed = wait_until(POLL, async || {
            node.cli(&["CLUSTER", "INFO"])
                .await
                .contains("cluster_state:ok")
        })
        .await;
        assert!(formed, "cluster not ok");
    }
    nodes
}

/// `alice` in every segment; `flags` go to `valkey-cli` before the command (`-c` follows a cluster's redirects).
async fn seed(server: &Server, flags: &[&str]) {
    let run = async |command: [&str; 3]| {
        let args: Vec<&str> = flags.iter().copied().chain(command).collect();
        server.cli(&args).await;
    };
    for name in SETS {
        run(["SADD", &format!("semaphore:segment:{{{name}}}"), "alice"]).await;
    }
    for name in KEYS {
        run(["SET", &format!("semaphore:segment:{name}:alice"), "1"]).await;
    }
}

/// One flag for each segment and `mixed`, which needs five of them in one evaluation.
fn flags() -> String {
    let names: Vec<&str> = SETS.iter().chain(&KEYS).copied().collect();
    let mut flags = flags_of(&names);
    let all = MIXED.map(|name| format!("(userId in segment(\"{name}\"))"));
    writeln!(flags, "{}", flag("mixed", &all.join(" and "))).unwrap();
    flags
}

fn flag(name: &str, query: &str) -> String {
    format!(
        "{name}:\n  variations: {{a: A, b: B}}\n  targeting:\n    - {{name: in, query: '{query}', variation: a}}\n  defaultRule: {{name: default, variation: b}}"
    )
}

/// One flag for each segment, of the same name.
fn flags_of(names: &[&str]) -> String {
    let mut flags = String::new();
    for name in names {
        writeln!(
            flags,
            "{}",
            flag(name, &format!("userId in segment(\"{name}\")"))
        )
        .unwrap();
    }
    flags
}

fn segments() -> String {
    let mut text = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
    for name in SETS {
        let missing = if ["delta", "echo"].contains(&name) {
            ", missingKey: unknown"
        } else {
            ""
        };
        writeln!(
            text,
            "  - {{name: {name}, connection: v, mode: lookup{missing}}}"
        )
        .unwrap();
    }
    for name in KEYS {
        writeln!(
            text,
            "  - {{name: {name}, connection: v, mode: lookup, layout: keys}}"
        )
        .unwrap();
    }
    text
}

struct Relay {
    base: String,
    http: reqwest::Client,
    flusher: Option<Arc<Flusher>>,
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    _dir: tempfile::TempDir,
}

impl Relay {
    /// The relay on the connection `v` (`connection` is its YAML), with the flag set `set`.
    async fn start(connection: &str, set: &str, more: &str) -> Self {
        Self::with_documents(connection, set, more, [flags(), segments()]).await
    }

    /// The relay with these flags and segments files.
    async fn with_documents(
        connection: &str,
        set: &str,
        more: &str,
        [flags, segments]: [String; 2],
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let set_file = format!(
            "name: {set}\napiKeys: [{}]\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
            api_key()
        );
        for (path, text) in [
            (format!("flagsets/{set}.yaml"), set_file),
            ("flags.yaml".to_owned(), flags),
            ("segs.yaml".to_owned(), segments),
        ] {
            let target = dir.path().join(path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, text).unwrap();
        }
        let yaml = include_str!("fixtures/valkey_cluster_01.txt")
            .replacen("@_@", &(dir.path().display()).to_string(), 1)
            .replace("@connection@", connection)
            .replace("@more@", more);
        let parts = Box::pin(from_bootstrap(
            &semaffore_testhelpers::bootstrap(&yaml).unwrap(),
            &|_| None,
        ))
        .await
        .unwrap();
        let registry = Arc::new(Registry::default());
        let status = Arc::new(Status::new());
        let mut loader = semaffore_testhelpers::Steps::new(
            Loader::new(
                parts.loader,
                parts.sources,
                Arc::clone(&registry),
                Arc::clone(&status),
            )
            .with_segments(parts.segment_setup),
        );
        loader.pass().await;
        let state = AppState {
            registry,
            status,
            clock: Arc::new(FixedClock(jiff::Timestamp::from_second(AT).unwrap())),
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
            // dated with the clock of the requests, not with the wall clock of the wiring
            flusher: parts.flushers.into_iter().next().map(|flusher| {
                let flusher = Arc::into_inner(flusher).expect("the wiring keeps no other handle");
                let clock = FixedClock(jiff::Timestamp::from_second(AT).unwrap());
                Arc::new(flusher.with_clock(Arc::new(clock)))
            }),
            stop,
            task,
            _dir: dir,
        }
    }

    /// The values of an evaluation for `alice`: the bulk route (`path` empty) or one flag (`/name`).
    async fn values(&self, path: &str) -> String {
        let body = self.evaluate(path).await;
        let one = |flag: &serde_json::Value| {
            format!(
                "{}={}",
                flag["key"].as_str().unwrap(),
                flag["value"].as_str().unwrap()
            )
        };
        body["flags"].as_array().map_or_else(
            || one(&body),
            |flags| flags.iter().map(one).collect::<Vec<_>>().join(" "),
        )
    }

    /// The body of an evaluation for `alice`.
    async fn evaluate(&self, path: &str) -> serde_json::Value {
        let response = self
            .http
            .post(format!("{}/ofrep/v1/evaluate/flags{path}", self.base))
            .header("Content-Type", "application/json")
            .header("X-API-Key", api_key())
            .body(r#"{"context":{"targetingKey":"alice","userId":"alice"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200, "{path}");
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap().unwrap();
    }
}

/// The text of a bulk answer: every flag `value`.
fn every(value: &str) -> String {
    let mut names: Vec<&str> = SETS.iter().chain(&KEYS).copied().collect();
    names.push("mixed");
    names.sort_unstable();
    names
        .iter()
        .map(|n| format!("{n}={value}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Which servers a connection names.
#[derive(Clone, Copy)]
enum Addresses {
    OneSeed,
    EveryNode,
    Standalone,
    /// Two addresses of one server that is no cluster.
    StandaloneTwice,
}

struct Case {
    addresses: Addresses,
    extra: &'static str,
    /// The bulk answer: every flag has this value.
    bulk: &'static str,
    /// Then one flag alone, on a key of the seed node.
    seed_flag: &'static str,
    /// The `MULTI` calls the servers of the row count for the bulk answer.
    transactions: u64,
}

fn case(
    addresses: Addresses,
    extra: &'static str,
    bulk: &'static str,
    seed_flag: &'static str,
    transactions: u64,
) -> Case {
    Case {
        addresses,
        extra,
        bulk,
        seed_flag,
        transactions,
    }
}

/// A seeded cluster whose keys lie on the nodes that the rows take them to lie on.
async fn seeded_cluster() -> Vec<Server> {
    let nodes = cluster().await;
    seed(nodes.first().unwrap(), &["-c"]).await;
    for name in ["bravo", "delta", "echo"] {
        assert!(slot_of(&format!("semaphore:segment:{{{name}}}")) > SEED_SLOTS_END);
    }
    for name in ["kalpha", "kbravo"] {
        assert!(slot_of(&format!("semaphore:segment:{name}:alice")) > SEED_SLOTS_END);
    }
    assert!(slot_of("semaphore:segment:kcharlie:alice") <= SEED_SLOTS_END);
    nodes
}

/// The seeded servers of a row, the nodes of its cluster (none without one) and the addresses of its connection.
async fn servers(wanted: Addresses) -> (Vec<Server>, Option<Server>, Vec<String>) {
    match wanted {
        Addresses::OneSeed => {
            let nodes = seeded_cluster().await;
            let listed = vec![nodes.first().unwrap().address()];
            (nodes, None, listed)
        }
        Addresses::EveryNode => {
            let nodes = seeded_cluster().await;
            let listed = nodes.iter().map(Server::address).collect();
            (nodes, None, listed)
        }
        Addresses::Standalone => {
            let alone = seeded_alone().await;
            let listed = vec![alone.address()];
            (Vec::new(), Some(alone), listed)
        }
        Addresses::StandaloneTwice => {
            let alone = seeded_alone().await;
            let listed = vec![alone.address(), format!("localhost:{}", alone.port)];
            (Vec::new(), Some(alone), listed)
        }
    }
}

async fn seeded_alone() -> Server {
    let alone = Server::start(false).await;
    seed(&alone, &[]).await;
    alone
}

#[rstest]
#[case::cluster_one_seed(case(Addresses::OneSeed, "", "A", "A", 2))]
#[case::cluster_every_node(case(Addresses::EveryNode, "", "A", "A", 2))]
#[case::cluster_no_transaction(case(Addresses::OneSeed, ", atomic: false", "A", "A", 0))]
// one client on a cluster: a key of another node answers MOVED, and the one batch of the bulk route fails
#[case::cluster_forced_single_client(case(
    Addresses::OneSeed,
    ", forceSingleClient: true",
    "B",
    "A",
    0
))]
#[case::cluster_database_number(case(Addresses::OneSeed, ", db: 1", "B", "B", 0))]
#[case::standalone(case(Addresses::Standalone, "", "A", "A", 1))]
#[case::standalone_forced_single_client(case(
    Addresses::Standalone,
    ", forceSingleClient: true",
    "A",
    "A",
    1
))]
// several addresses of a server that is no cluster are no connection
#[case::standalone_two_addresses(case(Addresses::StandaloneTwice, "", "B", "B", 0))]
#[tokio::test]
async fn lookups_on_a_cluster_answer_as_semaphore_does(#[case] c: Case) {
    let (nodes, alone, addresses) = servers(c.addresses).await;
    let listed: Vec<String> = addresses.iter().map(|a| format!("\"{a}\"")).collect();
    let connection = format!(
        "{{type: valkey, addresses: [{}], lookupTimeout: 10s, timeouts: {{connect: 10s, io: 10s}}{}}}",
        listed.join(", "),
        c.extra
    );
    // a row has a cluster or one server alone; the counts are read from whichever the relay asks
    let asked: Vec<&Server> = nodes.iter().chain(&alone).collect();
    for server in &asked {
        server.cli(&["CONFIG", "RESETSTAT"]).await;
    }
    let relay = Relay::start(&connection, "tenant", "").await;
    assert_eq!(relay.values("").await, every(c.bulk));
    let mut transactions = 0_u64;
    for server in &asked {
        transactions = transactions.saturating_add(server.calls("multi").await);
    }
    // a transaction that a redirect broke is not counted the same way, so only the answered rows are
    if c.bulk == "A" {
        assert_eq!(transactions, c.transactions);
    }
    assert_eq!(
        relay.values("/kcharlie").await,
        format!("kcharlie={}", c.seed_flag)
    );
    relay.stop().await;
}

#[rstest]
#[tokio::test]
async fn usage_of_a_cluster_is_written_and_read() {
    let nodes = cluster().await;
    let seed_node = nodes.first().unwrap();
    seed(seed_node, &["-c"]).await;
    // the keys of one flag set share a slot through its hash tag; the set is chosen off the seed node
    let set = ["tenant", "team", "shop", "mobile", "web"]
        .into_iter()
        .find(|name| slot_of(&format!("{{{name}}}")) > SEED_SLOTS_END)
        .unwrap();
    let connection = format!(
        "{{type: valkey, addresses: [\"{}\"], lookupTimeout: 10s, timeouts: {{io: 10s}}}}",
        seed_node.address()
    );
    let relay = Relay::start(
        &connection,
        set,
        "exporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n",
    )
    .await;
    for _ in 0..2 {
        assert_eq!(relay.values("/bravo").await, "bravo=A");
    }
    let flusher = relay.flusher.clone().unwrap();
    flusher.flush(&NoWait).await;
    for bucket in ["h:2099-12-31T23", "d:2099-12-31"] {
        let key = format!("semaphore:usage:v1:{{{set}}}:{bucket}");
        let fields = seed_node.cli(&["-c", "HGETALL", &key]).await;
        assert!(
            fields.contains("bravo") && fields.ends_with('2'),
            "{bucket}: {fields:?}"
        );
    }
    let last = format!("semaphore:usage:v1:{{{set}}}:last");
    assert_eq!(
        seed_node.cli(&["-c", "ZSCORE", &last, "bravo"]).await,
        AT.to_string()
    );
    relay.stop().await;
}

type Key = fn(&str) -> String;
/// Each segment layout with the key that holds `alice`.
const LAYOUTS: [(&str, Key); 2] = [("set", set_key), ("keys", member_key)];

/// The first name `<prefix><n>` whose key lies in `slots`.
fn name_in(slots: std::ops::RangeInclusive<u16>, prefix: &str, key: Key) -> String {
    (0..1000)
        .map(|n| format!("{prefix}{n}"))
        .find(|name| slots.contains(&slot_of(&key(name))))
        .unwrap()
}

fn set_key(name: &str) -> String {
    format!("semaphore:segment:{{{name}}}")
}

fn member_key(name: &str) -> String {
    format!("semaphore:segment:{name}:alice")
}

/// One lookup set of each layout, plain and with `missingKey: unknown`, in the slots of each of two nodes, with
/// `alice` stored in it: the names and the document of the segments.
async fn store_one_of_each(nodes: &[Server]) -> (Vec<String>, String) {
    let mut names = Vec::new();
    let mut segments = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
    for (node, slots) in [("seed", 0..=SEED_SLOTS_END), ("dead", 10923..=16383)] {
        for (layout, key) in LAYOUTS {
            for (checked, missing) in [("plain", ""), ("checked", ", missingKey: unknown")] {
                let name = name_in(slots.clone(), &format!("{node}-{layout}-{checked}-"), key);
                writeln!(
                    segments,
                    "  - {{name: {name}, connection: v, mode: lookup, layout: {layout}{missing}, lru: {{enabled: false}}}}"
                )
                .unwrap();
                let (write, value) = if layout == "set" {
                    ("SADD", "alice")
                } else {
                    ("SET", "1")
                };
                nodes
                    .first()
                    .unwrap()
                    .cli(&["-c", write, &key(&name), value])
                    .await;
                names.push(name);
            }
        }
    }
    (names, segments)
}

/// A stopped node leaves slots uncovered and every node answers `CLUSTERDOWN`. semaphore answers each segment's
/// `onError` at once, and so does this relay: a node client does not send a transaction again. Nothing is held or
/// cached, so each request reads the store. Every timeout of a lookup is a minute, the longest there is, and the answer
/// has half of that: a lookup that waits for one fails the row. One that is sent again is counted by the nodes.
///
/// Semaffore, unlike semaphore, also reconnects on `CLUSTERDOWN`, and asks each node that lookups failed at with a
/// command of the lookup's name. A node refuses such a command before it runs it, so only its name is counted and no
/// monitor or slow log shows its arguments: a probe cannot be told from a lookup sent again. A probe never opens a
/// transaction, so the transactions are what is counted, on both nodes. That a plain lookup is not sent again is held
/// by the scripted node of the adapter's `revival` rows, which sees every argument.
#[rstest]
#[tokio::test]
async fn a_cluster_that_is_down_answers_as_semaphore_does() {
    // the nodes call a stopped one failed after this; the default of 15 s is all wait
    let nodes = cluster_with(&[["cluster-node-timeout", "2000"]]).await;
    let (names, segments) = store_one_of_each(&nodes).await;
    let connection = format!(
        "{{type: valkey, addresses: [\"{}\"], lookupTimeout: 1m, timeouts: {{connect: 1m, io: 1m}}}}",
        nodes.first().unwrap().address()
    );
    let flags = flags_of(&names.iter().map(String::as_str).collect::<Vec<_>>());
    let more = "segments:\n  resolver: {callTimeout: 1m}\n";
    let relay = Relay::with_documents(&connection, "tenant", more, [flags, segments]).await;
    let mut up = Vec::new();
    for name in &names {
        let before = (
            lookups_sent(&nodes).await,
            calls_of(&nodes, &["multi"]).await,
        );
        let value = relay.values(&format!("/{name}")).await;
        assert_eq!(value, format!("{name}=A"), "up");
        let sent = lookups_sent(&nodes).await.saturating_sub(before.0);
        assert!(sent > 0, "{name}: no command of a lookup was counted");
        up.push(calls_of(&nodes, &["multi"]).await.saturating_sub(before.1));
    }
    docker(&["stop", "-t", "0", &nodes.last().unwrap().id]).await;
    for node in nodes.iter().take(2) {
        let down = wait_until(POLL, async || {
            node.cli(&["CLUSTER", "INFO"])
                .await
                .contains("cluster_state:fail")
        })
        .await;
        assert!(down, "cluster not down");
    }
    let counted = nodes.get(..2).unwrap();
    for (name, up) in names.iter().zip(up) {
        let before = calls_of(counted, &["multi"]).await;
        let path = format!("/{name}");
        let body = tokio::time::timeout(Duration::from_secs(30), relay.evaluate(&path))
            .await
            .unwrap_or_else(|_| panic!("{name}: the answer waited for a timeout"));
        let sent = calls_of(counted, &["multi"]).await.saturating_sub(before);
        assert!(
            sent <= up,
            "{name}: {sent} transactions, {up} before the outage"
        );
        assert_eq!(
            (body["value"].as_str(), body["reason"].as_str()),
            (Some("B"), Some("TARGETING_MATCH")),
            "{name}"
        );
    }
    relay.stop().await;
}

/// The client library asks for the primary with `INFO` at the connect; semaphore does not, so a user without it is
/// still served. The wanted answers are semaphore's on the same users.
#[rstest]
#[case::standalone(false, "noinfo", false)]
#[case::standalone_forced_single_client(false, "noinfo", true)]
#[case::standalone_nor_cluster(false, "noboth", false)]
#[case::standalone_nor_cluster_forced(false, "noboth", true)]
#[case::cluster(true, "noinfo", false)]
#[tokio::test]
async fn a_user_without_info_is_connected_as_semaphore_does(
    #[case] on_cluster: bool,
    #[case] user: &str,
    #[case] force: bool,
) {
    let servers = if on_cluster {
        let nodes = cluster().await;
        seed(nodes.first().unwrap(), &["-c"]).await;
        nodes
    } else {
        let alone = Server::start(false).await;
        seed(&alone, &[]).await;
        vec![alone]
    };
    let password = word_of(USER_WORDS);
    let secret = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(secret.path(), &password).unwrap();
    let denied: &[&str] = if user == "noboth" {
        &["-info", "-cluster"]
    } else {
        &["-info"]
    };
    for server in &servers {
        let grant = format!(">{password}");
        let mut args = vec!["ACL", "SETUSER", user, "on", &grant, "~*", "&*", "+@all"];
        args.extend(denied);
        assert_eq!(server.cli(&args).await, "OK");
    }
    let server = servers.first().unwrap();
    let connection = format!(
        "{{type: valkey, addresses: [\"{}\"], username: {user}, {WORD_FIELD}: {{fromFile: {}}}, forceSingleClient: {force}, lookupTimeout: 10s, timeouts: {{connect: 10s, io: 10s}}}}",
        server.address(),
        secret.path().display()
    );
    let relay = Relay::start(&connection, "tenant", "").await;
    assert_eq!(relay.values("/kcharlie").await, "kcharlie=A");
    relay.stop().await;
}

/// A node that hangs costs only its own segments, whichever of `lookupTimeout` and `callTimeout` is the smaller:
/// the store ends each node group itself at the smaller one and keeps the replies of the other groups.
#[rstest]
#[case::call_timeout_below_lookup_timeout("30s", "1s")]
#[case::call_timeout_above_lookup_timeout("1s", "30s")]
#[case::call_timeout_equal_to_lookup_timeout("1s", "1s")]
#[tokio::test]
async fn a_hung_node_leaves_the_segments_of_the_other_nodes_answered_at_either_bound(
    #[case] lookup: &str,
    #[case] call: &str,
) {
    let nodes = cluster().await;
    let healthy = name_in(0..=SEED_SLOTS_END, "healthy-", set_key);
    let hung = name_in(10923..=16383, "hung-", set_key);
    let mut segments = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
    for name in [&healthy, &hung] {
        writeln!(
            segments,
            "  - {{name: {name}, connection: v, mode: lookup, lru: {{enabled: false}}}}"
        )
        .unwrap();
        nodes
            .first()
            .unwrap()
            .cli(&["-c", "SADD", &set_key(name), "alice"])
            .await;
    }
    let flags = flags_of(&[&healthy, &hung]);
    let connection = format!(
        "{{type: valkey, addresses: [\"{}\"], lookupTimeout: {lookup}, timeouts: {{connect: 10s, io: 30s}}}}",
        nodes.first().unwrap().address()
    );
    let more = format!("segments:\n  resolver: {{callTimeout: {call}}}\n");
    let relay = Relay::with_documents(&connection, "tenant", &more, [flags, segments]).await;
    assert_eq!(
        relay.values("").await,
        format!("{healthy}=A {hung}=A"),
        "up"
    );
    docker(&["pause", &nodes.last().unwrap().id]).await;
    assert_eq!(relay.values("").await, format!("{healthy}=A {hung}=B"));
    relay.stop().await;
}
