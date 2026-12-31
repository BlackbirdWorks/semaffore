//! Rows against real Valkey servers (the GLIDE adapter), run in Docker. Feature `emulator`; every server is
//! started with `docker run -d`, waits for its readiness log stream and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "valkey/cluster.rs"]
mod cluster;
#[path = "valkey/connection.rs"]
mod connection;
#[path = "valkey/lookup.rs"]
mod lookup;
#[path = "valkey/replica.rs"]
mod replica;
#[path = "valkey/rotation.rs"]
mod rotation;
#[path = "valkey/snapshot.rs"]
mod snapshot;
#[path = "valkey/store/mod.rs"]
mod store;
#[path = "valkey/transaction.rs"]
mod transaction;
#[path = "valkey/usage.rs"]
mod usage;

use semaffore_config::Connection;
use semaffore_core::{
    ProbeSegment, SegmentSetup, Segments, Settlement, Store, SystemTicker, TimerWaiter, Trace,
    UsageError, UsageRecord, UsageSink,
};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::install_logs;
use semaffore_testhelpers::watch_pass;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::Command as Process;
use std::sync::Arc;
use std::time::Duration;

const WORD_FIELD: &str = "password";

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
        let image = semaffore_testhelpers::pulled(IMAGE);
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
        args.extend_from_slice(&[&image, "valkey-server", "--bind", "127.0.0.1", "--port"]);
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
    connect_bounded(addresses, extra, options, "2s").await
}

/// [`connect`] with its own `lookupTimeout`.
async fn connect_bounded(
    addresses: &[String],
    extra: &str,
    options: &GlideOptions,
    lookup: &str,
) -> Arc<ValkeyStore> {
    install_logs();
    let list = addresses
        .iter()
        .map(|a| format!("\"{a}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [{list}], retry: {{attempts: 1}}, lookupTimeout: {lookup}{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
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

/// A directory with a CA, a server certificate and its key, generated at run time (no key or certificate is
/// committed), readable by the container.
fn tls_material() -> tempfile::TempDir {
    signed_material(rcgen::IsCa::NoCa)
}

/// Like [`tls_material`], with the basic constraints of the server certificate chosen by the caller.
fn signed_material(leaf_is_ca: rcgen::IsCa) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "semaffore test ca");
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let mut leaf_params =
        rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    leaf_params.is_ca = leaf_is_ca;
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
    }
    readable(dir)
}

/// The directory and its files made readable by the container.
fn readable(dir: tempfile::TempDir) -> tempfile::TempDir {
    let mode = <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode;
    for name in ["ca.crt", "server.crt", "server.key"] {
        std::fs::set_permissions(dir.path().join(name), mode(0o644)).unwrap();
    }
    std::fs::set_permissions(dir.path(), mode(0o755)).unwrap();
    dir
}

/// Like [`tls_material`], with one self-signed certificate that is both the server's and the bundle (`openssl req
/// -x509`, which sets the CA mark unless told otherwise).
fn self_signed_material(ca_mark: bool) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params =
        rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    if ca_mark {
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    }
    let cert = params.self_signed(&key).unwrap().pem();
    for (name, text) in [
        ("ca.crt", cert.clone()),
        ("server.crt", cert),
        ("server.key", key.serialize_pem()),
    ] {
        std::fs::write(dir.path().join(name), text).unwrap();
    }
    readable(dir)
}

/// A TLS server (the certificate is signed by the generated CA) and the directory of its material.
async fn tls_server(tag: &str) -> (tempfile::TempDir, Server) {
    serve_tls(tag, tls_material()).await
}

/// A TLS server over the files of `dir`.
async fn serve_tls(tag: &str, dir: tempfile::TempDir) -> (tempfile::TempDir, Server) {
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

/// A connection with its own lookup timeout, to the addresses given.
async fn connect_timed(
    addresses: &[String],
    lookup: &str,
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    install_logs();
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

/// Whether bytes of the client go on to the server, after what the test does to them on the way.
#[cfg(test)]
async fn pass_on(bytes: &mut [u8], born: usize, wire: &Wire) -> bool {
    use std::sync::atomic::Ordering::SeqCst;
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
        return false;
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
    true
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    born: usize,
    wire: Arc<Wire>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut chunk = vec![0_u8; 65536];
    while let Ok(n @ 1..) = from.read(&mut chunk).await {
        let bytes = chunk.get_mut(..n).unwrap_or_default();
        if !pass_on(bytes, born, &wire).await {
            continue;
        }
        if to.write_all(bytes).await.is_err() {
            return;
        }
    }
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
            ", username: relay, {WORD_FIELD}: {{fromFile: \"{}\"}}",
            self.file.path().display()
        );
        let store = self.server.store_with(&extra).await;
        assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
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
