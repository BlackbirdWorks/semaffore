//! The start check through the real wiring (`app::run`, `from_bootstrap`) against a Valkey whose user may not run
//! `MULTI`. Feature `emulator`; the container is started by the test, bounded by `PING` loops, and removed on drop.
//! Semaphore `connectcheck`: `startup: wait` fails the start at once on a refusal and names the connection;
//! `startup: skip` (the default) only reports it.
#![cfg(feature = "emulator")]
#![cfg(test)]

use std::path::Path;
use std::process::Command as Process;
use std::time::{Duration, Instant};

use semaffore::app::{RunError, run};
use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::poll::{Check, Class};
use semaffore_testhelpers::capture_logs;

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

fn docker(args: &[&str]) -> String {
    let out = Process::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

use semaffore_testhelpers::free_port;

/// A Valkey container whose default user may do everything but `MULTI`, removed on drop.
struct Server {
    id: String,
    port: u16,
}

impl Server {
    async fn start() -> Self {
        let port = free_port();
        let name = format!("semaffore-nomulti-{}-{port}", std::process::id());
        let port_text = port.to_string();
        let id = docker(&[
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
        ]);
        assert!(!id.is_empty(), "docker run gave no container id");
        let server = Self { id, port };
        let deadline = Instant::now().checked_add(Duration::from_secs(60)).unwrap();
        while server.cli(&["PING"]) != "PONG" {
            assert!(Instant::now() < deadline, "valkey not ready in 60 s");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // the default user, so the connection needs no credentials
        server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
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

/// A flag set whose segments use the connection `v`: the check probes what its segments need.
fn write_flag_set(dir: &Path) {
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
}

fn bootstrap(dir: &Path, port: u16, startup: &str) -> String {
    let api_port = semaffore_testhelpers::free_port();
    format!(
        "version: 2\nstartTimeout: 3s\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], atomic: true{startup}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        dir.display()
    )
}

#[tokio::test]
async fn wait_with_atomic_and_a_user_without_multi_fails_the_start_at_startup_timeout_naming_the_connection()
 {
    // the capture installs the one global subscriber before `run` can install its own
    let _log = capture_logs();
    let server = Server::start().await;
    let dir = tempfile::tempdir().unwrap();
    write_flag_set(dir.path());
    let file = dir.path().join("relay.yaml");
    std::fs::write(&file, bootstrap(dir.path(), server.port, ", startup: wait")).unwrap();
    let started = Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(30), Box::pin(run(&file)))
        .await
        .expect("the start did not fail within 30 s");
    match ended {
        Err(RunError::ConnectionFailed(text)) => {
            assert!(
                text.starts_with("connection \"v\" (valkey at 127.0.0.1:"),
                "{text}"
            );
            assert!(
                RunError::ConnectionFailed(text.clone())
                    .to_string()
                    .starts_with("the start failed: connection \"v\" (valkey at"),
                "{text}"
            );
            assert!(text.contains("did not connect, error=other: the start-up check did not pass: the check failed"), "{text}");
        }
        other => panic!("expected the refusal of the start, got {other:?}"),
    }
    // semaphore: a transaction refused under `atomic: true` is a class that waiting may cure (`ClassOther`), so the
    // start fails at `startTimeout`, not at once
    assert!(
        started.elapsed() >= Duration::from_secs(3),
        "the check retried until startTimeout"
    );
}

#[tokio::test]
async fn skip_starts_the_relay_and_the_check_logs_the_refusal_once() {
    let server = Server::start().await;
    let dir = tempfile::tempdir().unwrap();
    write_flag_set(dir.path());
    let log = capture_logs();
    let yaml = bootstrap(dir.path(), server.port, "");
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let parts = Box::pin(from_bootstrap(&bootstrap)).await.unwrap();
    assert!(parts.waits.is_empty(), "skip waits for nothing");
    let (name, store) = parts.checks.first().unwrap();
    assert_eq!(name, "v");
    // the segments of the flag set are not loaded yet: nothing uses the connection
    assert_eq!(store.check().await, Check::Failed(Class::NotUsed, ""));
    // the relay itself runs on: the whole run does not end while the check only reports
    let file = dir.path().join("relay.yaml");
    std::fs::write(&file, &yaml).unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), Box::pin(run(&file))).await;
    assert!(ended.is_err(), "the relay started and keeps running");
    assert_eq!(
        log.lines_with("connection check failed"),
        1,
        "{}",
        log.text()
    );
}
