//! The whole relay (bootstrap, wiring, loader, router) over a Valkey connection whose address is a replica with no
//! primary, for example the local endpoint of a Global Datastore secondary. Feature `emulator`; the containers are
//! started by the test, bounded by `PING` loops, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

use std::process::Command as Process;
use std::sync::Arc;
use std::time::{Duration, Instant};

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::segments::default_key;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, router, serve};
use semaffore_testhelpers::FixedClock;
use tokio::net::TcpListener;

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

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
        let name = format!("semaffore-ro-{}-{tag}", std::process::id());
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
}

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", &self.id]);
    }
}

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

#[tokio::test]
async fn the_whole_relay_serves_segments_from_a_replica_only_endpoint() {
    let primary = Server::start("primary", None).await;
    let replica = Server::start("replica", Some(primary.port)).await;
    let key = default_key("", "beta", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &key, "alice"]);
    primary.cli(&["SET", "marker", "1"]);
    let deadline = Instant::now().checked_add(Duration::from_secs(30)).unwrap();
    while replica.cli(&["GET", "marker"]) != "1" {
        assert!(Instant::now() < deadline, "replica did not sync");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    // a bootstrap as for a primary: one address, no read-only setting
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{}\"], lookupTimeout: 2s}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:0\"}}\n",
        dir.path().display(),
        replica.port
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
    assert_eq!(
        parts.read_only,
        ["v"],
        "the connection says it is read-only"
    );
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let mut loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup);
    loader.pass().await;
    let state = AppState {
        registry,
        status,
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(parts.settings),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(serve(listener, router(state), async move {
        let _ = stopped.await;
    }));
    let http = reqwest::Client::new();
    let ready = http.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(ready.status(), 200);
    for (user, want) in [("alice", "A"), ("bob", "B")] {
        let answer = http
            .post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
            .header("Content-Type", "application/json")
            .body(format!(r#"{{"context":{{"userId":"{user}"}}}}"#))
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), 200, "{user}");
        let body: serde_json::Value =
            serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
        assert_eq!(body["value"], want, "{user}");
    }
    let _ = stop.send(());
    let _ = task.await;
}
