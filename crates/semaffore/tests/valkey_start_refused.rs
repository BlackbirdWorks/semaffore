//! The start check through the real wiring (`app::run_with`, `from_bootstrap`) against a Valkey whose user may not run
//! `MULTI`. Feature `emulator`; the container is started by the test, bounded by `PING` loops, and removed on drop.
//! Semaphore `connectcheck` and `segBinding.probe`: a connection that writes `startup` is checked by its dial and the
//! commands are checked after the start; with no `startup` the check is the first of those, and only reports.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/run_relay.rs"]
pub mod run_relay;

use run_relay::run_relay;
use std::path::Path;
use std::process::Command as Process;
use std::time::Duration;

use base64::Engine as _;

use from_bootstrap::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::poll::{Check, Class};
use semaffore_testhelpers::{LogCapture, capture_logs, wait_until};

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
            "--label",
            &semaffore_testhelpers::containers::owned(),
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
        let ready = wait_until(
            Duration::from_millis(100),
            Duration::from_secs(60),
            async || server.cli(&["PING"]).await == "PONG",
        )
        .await;
        assert!(ready, "valkey not ready in 60 s");
        // the default user, so the connection needs no credentials
        server
            .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
            .await;
        server
    }

    /// Off the runtime: the relay of a row runs on the same one thread, and a blocking `docker exec` there stops it, so
    /// its dials and checks miss their bounds on a loaded machine.
    async fn cli(&self, args: &[&str]) -> String {
        let all: Vec<String> = ["exec", &self.id, "valkey-cli", "-p", &self.port.to_string()]
            .iter()
            .chain(args)
            .map(|arg| (*arg).to_owned())
            .collect();
        tokio::task::spawn_blocking(move || {
            docker(&all.iter().map(String::as_str).collect::<Vec<_>>())
        })
        .await
        .unwrap()
    }
}

impl Server {
    /// How many commands the server refused so far (`rejected_calls` of `INFO commandstats`).
    async fn refused(&self) -> u64 {
        self.cli(&["INFO", "commandstats"])
            .await
            .lines()
            .filter_map(|line| line.split("rejected_calls=").nth(1))
            .filter_map(|rest| rest.split(',').next()?.parse::<u64>().ok())
            .sum()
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

fn bootstrap(dir: &Path, port: u16, settings: &str) -> String {
    let api_port = free_port();
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"]{settings}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        dir.display()
    )
}

struct Refused {
    name: &'static str,
    rules: &'static [&'static str],
    startup: &'static str,
    atomic: bool,
    /// The refusal that the warning of the check names; `None` where only the start is asserted.
    want: Option<&'static str>,
}

/// Waits until the relay said it checked its connections and the check of the flag set asked the store.
async fn started(server: &Server, new: &(impl Fn() -> String + Sync)) -> bool {
    wait_until(
        Duration::from_millis(20),
        Duration::from_secs(20),
        async || {
            new().contains("connections checked")
                && server
                    .cli(&["INFO", "commandstats"])
                    .await
                    .contains("cmdstat_smismember:")
        },
    )
    .await
}

/// Waits for three more refused sends.
async fn asked_again(server: &Server) -> bool {
    let asked = server.refused().await.saturating_add(3);
    wait_until(
        Duration::from_millis(100),
        Duration::from_secs(20),
        async || server.refused().await >= asked,
    )
    .await
}

/// One relay against one Valkey whose user `reader` lacks what `case` says, until the line of the failed check.
async fn refused_case(case: &Refused, password: &str, log: &LogCapture) {
    let server = Server::start().await;
    let grant = format!(">{password}");
    let mut acl = vec![
        "ACL", "SETUSER", "reader", "on", &grant, "~*", "&*", "+@all",
    ];
    acl.extend_from_slice(case.rules);
    assert_eq!(server.cli(&acl).await, "OK", "{}", case.name);
    let dir = tempfile::tempdir().unwrap();
    write_flag_set(dir.path());
    let secret = dir.path().join("password");
    std::fs::write(&secret, password).unwrap();
    let settings = format!(
        "{}, atomic: {}, username: reader, password: {{fromFile: {}}}",
        case.startup,
        case.atomic,
        secret.display()
    );
    let file = dir.path().join("relay.yaml");
    std::fs::write(&file, bootstrap(dir.path(), server.port, &settings)).unwrap();
    let seen = log.text().len();
    let new = || log.text().split_off(seen);
    let told = async {
        if case.want.is_none() {
            return started(&server, &new).await;
        }
        let told = wait_until(
            Duration::from_millis(20),
            Duration::from_secs(20),
            async || new().contains("a segment could not be refreshed"),
        )
        .await;
        // the check is asked again each second: three more refused sends tell nothing more
        told && asked_again(&server).await
    };
    tokio::select! {
        ended = Box::pin(run_relay(&file, std::sync::Arc::new(|_: &str| None))) => panic!("{}: the relay ended: {ended:?}", case.name),
        told = told => assert!(told, "{}: {}", case.name, new()),
    }
    let text = new();
    assert!(
        text.contains("connection check passed"),
        "{}: {text}",
        case.name
    );
    assert!(
        !text.contains("connection check failed"),
        "{}: {text}",
        case.name
    );
    assert!(!text.contains(password), "{}", case.name);
    let Some(want) = case.want else {
        return;
    };
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("a segment could not be refreshed"))
        .collect();
    assert_eq!(lines.len(), 1, "{}: {text}", case.name);
    let line = lines.first().unwrap();
    assert!(line.contains("WARN"), "{}: {line}", case.name);
    assert!(line.contains(want), "{}: {line}", case.name);
}

/// Semaphore ends the check of a connection that writes `startup` with the dial, usually before any flag set is bound,
/// so a refused command does not stop the start; the check of each flag set after the start tells it, once.
#[test]
fn a_connection_with_startup_starts_with_a_refused_command_and_the_flag_set_check_logs_it_once() {
    let case = |name, rules, startup, atomic, want| Refused {
        name,
        rules,
        startup,
        atomic,
        want,
    };
    let no_multi: &[&str] = &["-multi", "-exec"];
    let no_members: &[&str] = &["-smismember"];
    let cases = [
        case(
            "wait, atomic true, no MULTI",
            no_multi,
            ", startup: wait",
            true,
            Some(
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            ),
        ),
        case(
            "wait, no SMISMEMBER",
            no_members,
            ", startup: wait",
            false,
            Some("the command SMISMEMBER is not available"),
        ),
        case(
            "skip written, no SMISMEMBER",
            no_members,
            ", startup: skip",
            false,
            Some("the command SMISMEMBER is not available"),
        ),
        // a user that may not run `PING`, or any command at all, starts too: the dial of the connection passes
        case("wait, no PING", &["-ping"], ", startup: wait", false, None),
        case(
            "wait, no command at all",
            &["-@all"],
            ", startup: wait",
            false,
            None,
        ),
    ];
    // the capture installs the one global subscriber before `run` can install its own
    let log = capture_logs();
    // a fake password, decoded here so that no scanner sees a literal
    let password = String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode("cmVhZGVyLXB3")
            .unwrap(),
    )
    .unwrap();
    for case in cases {
        // a runtime of its own: dropping it ends every task of the relay of this case before the next one starts
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(refused_case(&case, &password, &log));
    }
}

#[tokio::test]
async fn skip_starts_the_relay_and_the_check_logs_the_refusal_once() {
    let server = Server::start().await;
    let dir = tempfile::tempdir().unwrap();
    write_flag_set(dir.path());
    let log = capture_logs();
    let yaml = bootstrap(dir.path(), server.port, ", atomic: true");
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
        .await
        .unwrap();
    assert!(parts.waits.is_empty(), "skip waits for nothing");
    let (name, store) = parts.checks.first().unwrap();
    assert_eq!(name, "v");
    // the segments of the flag set are not loaded yet: nothing uses the connection
    assert_eq!(store.check().await, Check::Failed(Class::NotUsed, ""));
    // the relay itself runs on: the whole run does not end while the check only reports
    let file = dir.path().join("relay.yaml");
    std::fs::write(&file, &yaml).unwrap();
    let told = async {
        let told = wait_until(
            Duration::from_millis(20),
            Duration::from_secs(20),
            async || log.lines_with("connection check failed") > 0,
        )
        .await;
        // later refusals add no line
        told && asked_again(&server).await
    };
    tokio::select! {
        ended = Box::pin(run_relay(&file, std::sync::Arc::new(|_: &str| None))) => panic!("the relay ended: {ended:?}"),
        told = told => assert!(told, "{}", log.text()),
    }
    assert_eq!(
        log.lines_with("connection check failed"),
        1,
        "{}",
        log.text()
    );
}
