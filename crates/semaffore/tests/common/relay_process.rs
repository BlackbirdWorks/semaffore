//! The built relay binary run as a process of its own, over a file store.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::StatusCode;
use semaffore_testhelpers::{free_port, signal_target, test_timeout, wait_until};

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
    /// The ports of the client and the ops listener.
    pub(crate) ports: (u16, u16),
    /// Holds the bootstrap file and the output.
    pub(crate) dir: tempfile::TempDir,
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

/// The connection of the flag sets in `provider_tests/bootstrap.yaml`.
const FILE_CONNECTION: &str = "{type: file, path: ./openfeature/provider_tests/store}";

/// `provider_tests/bootstrap.yaml` with the flag sets of `connection`, polled every `poll`, with these listeners.
///
/// # Panics
///
/// When the file no longer holds what is replaced.
#[must_use]
pub(crate) fn bootstrap(
    connection: &str,
    poll: &str,
    admin_keys: &[String],
    ports: (u16, u16),
) -> String {
    let mut config = BOOTSTRAP.to_owned();
    let replacements = [
        (r#"address: ":1031""#, format!(r#"address: ":{}""#, ports.0)),
        (r#"address: ":2031""#, format!(r#"address: ":{}""#, ports.1)),
        (FILE_CONNECTION, connection.to_owned()),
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
    /// Start the relay with the bootstrap file that `config` writes for the two ports, and wait until it is ready.
    /// The relay listens on every address and `free_port` looks at loopback only: a port that another address holds is
    /// worth another start, with other ports.
    ///
    /// # Panics
    ///
    /// When the relay does not get ready.
    pub(crate) async fn start_config(config: impl Fn((u16, u16)) -> String) -> Self {
        let mut attempt = 1;
        loop {
            let dir = tempfile::tempdir().unwrap();
            let ports = (free_port(), free_port());
            std::fs::write(dir.path().join("bootstrap.yaml"), config(ports)).unwrap();
            let mut relay = Self {
                child: Self::spawn(dir.path()),
                api: format!("http://127.0.0.1:{}", ports.0),
                ports,
                dir,
            };
            if relay.ready().await {
                return relay;
            }
            let log = std::fs::read_to_string(relay.log()).unwrap();
            assert!(
                attempt < START_ATTEMPTS && log.contains(PORT_TAKEN),
                "relay not ready:\n{log}"
            );
            attempt = attempt.saturating_add(1);
        }
    }

    /// The file of the output.
    fn log(&self) -> PathBuf {
        self.dir.path().join("relay.log")
    }

    /// The process of the relay with the bootstrap file of `dir`, its output in the log file there.
    pub(crate) fn spawn(dir: &Path) -> Child {
        let file = File::create(dir.join("relay.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        for (name, _) in std::env::vars_os() {
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("SEMAPHORE_") || name.starts_with("OTEL_"))
            {
                command.env_remove(name);
            }
        }
        command
            .env("SEMAPHORE_CONFIG", dir.join("bootstrap.yaml"))
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap()
    }

    /// SIGTERM, and the relay must end by itself.
    ///
    /// # Panics
    ///
    /// When it does not end.
    pub(crate) async fn stop(&mut self) {
        let target = signal_target(self.child.id()).unwrap();
        let sent = Command::new("kill")
            .args(["-TERM", &target.to_string()])
            .status()
            .unwrap();
        assert!(sent.success(), "kill");
        let ended = wait_until(TICK, async || self.child.try_wait().unwrap().is_some()).await;
        assert!(
            ended,
            "the relay did not end on SIGTERM and was killed: {}",
            self.log_of()
        );
    }

    /// Wait until the process listens on both ports and says it is ready, or ends.
    pub(crate) async fn ready(&mut self) -> bool {
        let (api, ops) = self.ports;
        let client = http_client();
        let ready = wait_until(TICK, async || {
            if self.child.try_wait().unwrap().is_some() {
                return true;
            }
            // another process may hold a port this one failed to bind: its own log lines first
            let logged = std::fs::read_to_string(self.log()).unwrap();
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
        let log = std::fs::read_to_string(self.log()).unwrap_or_else(|error| error.to_string());
        format!("log of the relay at {}:\n{log}", self.api)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        // SIGTERM, so the relay ends by itself and an instrumented build writes its coverage; no panic in a drop that may
        // run during a panic
        let running = matches!(self.child.try_wait(), Ok(None));
        let asked = running
            && signal_target(self.child.id()).is_some_and(|target| {
                Command::new("kill")
                    .args(["-TERM", &target.to_string()])
                    .status()
                    .is_ok_and(|status| status.success())
            });
        if !asked {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}
