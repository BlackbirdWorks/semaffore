//! The built relay binary run as a process of its own, over a file store.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::StatusCode;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};

/// What the relay logs when a listener cannot bind because the port is in use.
const PORT_TAKEN: &str = "Address already in use";
const START_ATTEMPTS: u32 = 3;
const TICK: Duration = Duration::from_millis(50);
/// `provider_tests/bootstrap.yaml`.
const BOOTSTRAP: &str = include_str!("../../../../provider_tests/bootstrap.yaml");

/// The relay process, with its configuration and output in a directory of its own.
pub(crate) struct Relay {
    pub(crate) child: Child,
    /// The base URL of the client listener, on loopback. It listens on every address.
    pub(crate) api: String,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

/// A client with a bound on every request.
///
/// # Panics
///
/// When the client cannot be built.
#[must_use]
pub(crate) fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(test_timeout())
        .build()
        .unwrap()
}

/// `provider_tests/bootstrap.yaml` over the file store `store`, polled every `poll`, with these listeners.
fn bootstrap(store: &Path, poll: &str, admin_keys: &[String], ports: (u16, u16)) -> String {
    let mut config = BOOTSTRAP.to_owned();
    let replacements = [
        (r#"address: ":1031""#, format!(r#"address: ":{}""#, ports.0)),
        (r#"address: ":2031""#, format!(r#"address: ":{}""#, ports.1)),
        (
            "path: ./openfeature/provider_tests/store",
            format!("path: {}", store.display()),
        ),
        ("pollInterval: 1s", format!("pollInterval: {poll}")),
    ];
    for (from, to) in replacements {
        assert_eq!(config.matches(from).count(), 1, "bootstrap.yaml: {from}");
        config = config.replace(from, &to);
    }
    if !admin_keys.is_empty() {
        let keys = admin_keys.join(", ");
        config = format!("{config}auth:\n  adminKeys: [{keys}]\n");
    }
    config
}

impl Relay {
    /// Start the relay with `provider_tests/bootstrap.yaml` over the file store `store`, and wait until it is ready.
    /// The relay listens on every address and `free_port` looks at loopback only: a port that another address holds is
    /// worth another start, with other ports.
    ///
    /// # Panics
    ///
    /// When the relay does not get ready.
    pub(crate) async fn start(store: &Path, poll: &str, admin_keys: &[String]) -> Self {
        let mut attempt = 1;
        loop {
            match Self::start_once(store, poll, admin_keys).await {
                Ok(relay) => return relay,
                Err(log) if attempt < START_ATTEMPTS && log.contains(PORT_TAKEN) => {
                    attempt = attempt.saturating_add(1);
                }
                Err(log) => panic!("relay not ready:\n{log}"),
            }
        }
    }

    /// One start; the error is the log of a relay that did not get ready.
    async fn start_once(store: &Path, poll: &str, admin_keys: &[String]) -> Result<Self, String> {
        let dir = tempfile::tempdir().unwrap();
        let ports = (free_port(), free_port());
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, bootstrap(store, poll, admin_keys, ports)).unwrap();

        let log = dir.path().join("relay.log");
        let file = File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        for (name, _) in std::env::vars_os() {
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("SEMAPHORE_") || name.starts_with("OTEL_"))
            {
                command.env_remove(name);
            }
        }
        let child = command
            .env("SEMAPHORE_CONFIG", &path)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap();
        let mut relay = Self {
            child,
            api: format!("http://127.0.0.1:{}", ports.0),
            log,
            _dir: dir,
        };
        if relay.ready(ports).await {
            Ok(relay)
        } else {
            Err(std::fs::read_to_string(&relay.log).unwrap())
        }
    }

    /// Wait until the process listens on both ports and says it is ready, or ends.
    async fn ready(&mut self, (api, ops): (u16, u16)) -> bool {
        let client = http_client();
        let ready = wait_until(TICK, async || {
            if self.child.try_wait().unwrap().is_some() {
                return true;
            }
            // another process may hold a port this one failed to bind: its own log lines first
            let logged = std::fs::read_to_string(&self.log).unwrap();
            [api, ops]
                .iter()
                .all(|port| logged.contains(&format!(r#""address":":{port}""#)))
                && client
                    .get(format!("http://127.0.0.1:{ops}/readyz"))
                    .send()
                    .await
                    .is_ok_and(|response| response.status() == StatusCode::OK)
        })
        .await;
        ready && self.child.try_wait().unwrap().is_none()
    }

    /// The output of the process so far, for the message of a failed check.
    #[must_use]
    pub(crate) fn log_of(&self) -> String {
        let log = std::fs::read_to_string(&self.log).unwrap_or_else(|error| error.to_string());
        format!("log of the relay at {}:\n{log}", self.api)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
