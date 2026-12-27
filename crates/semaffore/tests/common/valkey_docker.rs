//! A Valkey container of one row, run with the `docker` command. The `Server` of a test file holds its [`Container`]
//! and port; the container is removed when the `Container` is dropped.

use std::process::Command;
use std::time::Duration;

use semaffore_testhelpers::{free_port, wait_until};

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

/// The trimmed standard output of `docker` with these arguments.
///
/// # Panics
///
/// When `docker` cannot be run.
#[must_use]
pub fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A running container. It is removed on drop, also when the wait for it panics.
pub struct Container(String);

impl Container {
    /// The id of the container.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.0
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        // no `docker` here: a panic in a drop that runs during a panic would abort the test process
        let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
    }
}

/// `valkey-cli` in the container.
#[must_use]
pub fn cli(id: &str, port: u16, args: &[&str]) -> String {
    let port = port.to_string();
    let mut all = vec!["exec", id, "valkey-cli", "-p", &port];
    all.extend_from_slice(args);
    docker(&all)
}

/// Run a server on a free port, a replica of the server on `replica_of` when given, and wait until it answers: its
/// container and port. `name` makes the container name from the port.
///
/// # Panics
///
/// When no container starts or the server does not answer in time.
pub async fn start(name: impl FnOnce(u16) -> String, replica_of: Option<u16>) -> (Container, u16) {
    let port = free_port();
    start_at(&name(port), port, replica_of).await
}

/// [`start`] on a port that the caller names: a server that comes back where another one was.
///
/// # Panics
///
/// As [`start`].
pub async fn start_at(name: &str, port: u16, replica_of: Option<u16>) -> (Container, u16) {
    let port_text = port.to_string();
    let owner = semaffore_testhelpers::containers::owned();
    let mut args = vec![
        "run",
        "--label",
        &owner,
        "--rm",
        "-d",
        "--network",
        "host",
        "--name",
        name,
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
    // owns the container from here: a panic below removes it
    let container = Container(id);
    let ready = wait_until(
        Duration::from_millis(100),
        Duration::from_secs(60),
        async || {
            // off the runtime, which a blocking `docker exec` would stop
            let id = container.id().to_owned();
            tokio::task::spawn_blocking(move || cli(&id, port, &["PING"]))
                .await
                .unwrap()
                == "PONG"
        },
    )
    .await;
    assert!(ready, "valkey not ready in 60 s");
    (container, port)
}
