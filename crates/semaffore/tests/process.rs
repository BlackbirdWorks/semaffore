//! The relay as a process: its command line, its variables, and the signals it handles. Each row starts the real
//! binary on a free port and waits for what it asserts by polling, with a bound.

#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use semaffore::cli::{Environment, Flags, resolve};
use semaffore_testhelpers::free_port;

const BOUND: Duration = Duration::from_secs(20);
const SET: &str = "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n";

/// A directory with one flag set and a bootstrap file that serves it on `port`.
struct Site {
    dir: tempfile::TempDir,
}

impl Site {
    fn new(port: u16, extra: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("flagsets")).unwrap();
        std::fs::write(dir.path().join("flagsets").join("s.yaml"), SET).unwrap();
        let site = Self { dir };
        site.write(&site.bootstrap(port, extra));
        site
    }

    fn bootstrap(&self, port: u16, extra: &str) -> String {
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n{extra}",
            self.dir.path().display()
        )
    }

    fn write(&self, text: &str) {
        std::fs::write(self.config(), text).unwrap();
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("bootstrap.yaml")
    }
}

/// The relay process; its output goes to a file that the row reads.
struct Relay {
    child: Child,
    log: PathBuf,
}

impl Relay {
    fn start(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let log = dir.join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        command
            .args(args)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file));
        for name in [
            "SEMAPHORE_CONFIG",
            "SEMAPHORE_LISTEN",
            "SEMAPHORE_OPS_LISTEN",
            "SEMAPHORE_LOG_LEVEL",
            "SEMAPHORE_LOG_FORMAT",
            "SEMAPHORE_CACHE_DIR",
            "SEMAPHORE_SHUTDOWN_DRAIN_DELAY",
            "SEMAPHORE_SHUTDOWN_TIMEOUT",
        ] {
            command.env_remove(name);
        }
        let child = command.envs(env.iter().copied()).spawn().unwrap();
        Self { child, log }
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill -{name}");
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the output holds `text`, at most [`BOUND`].
    fn has_logged(&mut self, text: &str) -> bool {
        self.has_logged_times(text, 1)
    }

    /// Wait until the output holds `text` `times` times, at most [`BOUND`].
    fn has_logged_times(&mut self, text: &str, times: usize) -> bool {
        until(|| {
            self.output().matches(text).count() >= times || self.child.try_wait().unwrap().is_some()
        }) && self.output().matches(text).count() >= times
    }

    /// The exit code, when the process ends within [`BOUND`].
    fn code(&mut self) -> Option<i32> {
        let mut code = None;
        until(|| {
            code = self
                .child
                .try_wait()
                .unwrap()
                .map(|s| s.code().unwrap_or(-1));
            code.is_some()
        });
        code
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Poll `done` until it holds or [`BOUND`] is over.
fn until(mut done: impl FnMut() -> bool) -> bool {
    let began = Instant::now();
    while began.elapsed() < BOUND {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// The status of `GET path` on `port`, none when nothing answers.
fn status(port: u16, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    write!(stream, "GET {path} HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

fn ready(relay: &mut Relay, port: u16) -> bool {
    until(|| relay.child.try_wait().unwrap().is_some() || status(port, "/readyz") == Some(200))
        && status(port, "/readyz") == Some(200)
}

fn flags(config: Option<&str>) -> Flags {
    Flags {
        config: config.map(str::to_owned),
        ..Flags::default()
    }
}

#[test]
fn a_second_signal_ends_the_drain_at_once_with_code_1() {
    struct Case {
        name: &'static str,
        signals: [&'static str; 2],
    }
    let cases = [
        Case {
            name: "term then term",
            signals: ["TERM", "TERM"],
        },
        Case {
            name: "term then int",
            signals: ["TERM", "INT"],
        },
        Case {
            name: "int then term",
            signals: ["INT", "TERM"],
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "  shutdown: {drainDelay: 60s, timeout: 5s}\n");
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &["--config", config.to_str().unwrap()],
            &[],
        );
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        relay.signal(case.signals[0]);
        assert!(
            until(|| status(port, "/readyz") == Some(503)),
            "{}: readiness did not turn off",
            case.name
        );
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended during the drain delay on one signal",
            case.name
        );
        relay.signal(case.signals[1]);
        assert_eq!(relay.code(), Some(1), "{}", case.name);
        assert!(
            relay.output().contains("the drain delay was cut short"),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
}

#[test]
fn a_single_signal_ends_after_the_drain_delay_with_code_0() {
    let port = free_port();
    let site = Site::new(port, "  shutdown: {drainDelay: 1s, timeout: 5s}\n");
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &["--config", config.to_str().unwrap()],
        &[],
    );
    assert!(ready(&mut relay, port));
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0));
}

#[test]
fn sighup_reads_the_bootstrap_file_again_and_the_relay_keeps_serving() {
    struct Case {
        name: &'static str,
        text: fn(&Site, u16) -> String,
        logged: &'static str,
    }
    let cases = [
        Case {
            name: "the same file",
            text: |site, port| site.bootstrap(port, ""),
            logged: "the flag sources are the ones that run",
        },
        Case {
            name: "other flag sources",
            text: |site, port| site.bootstrap(port, "").replace("flagsets/", "other/"),
            logged: "the flag sources of the bootstrap file changed",
        },
        Case {
            name: "a file that does not load",
            text: |_, _| "version: 2\nbogus: true\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a file without flag sources",
            text: |_, _| "version: 2\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a source on a connection that does not run",
            text: |site, port| {
                site.bootstrap(port, "")
                    .replace("connection: control", "connection: nope")
            },
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &["--config", config.to_str().unwrap()],
            &[],
        );
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        site.write(&(case.text)(&site, port));
        relay.signal("HUP");
        assert!(
            relay.has_logged(case.logged),
            "{}: {}",
            case.name,
            relay.output()
        );
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended",
            case.name
        );
        // a second reload works as well: the signal is not used up
        relay.signal("HUP");
        assert!(relay.has_logged_times(case.logged, 2), "{}", case.name);
    }
}

/// The environment of a row, as the binary would read it.
fn environment(pairs: &'static [(&'static str, &'static str)]) -> Environment {
    Environment::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn given(g: &semaffore_config::Given) -> (&str, &str) {
    (g.value.as_str(), g.source.as_str())
}

#[test]
fn a_listen_flag_wins_over_its_variable() {
    struct Case {
        name: &'static str,
        flag: Option<&'static str>,
        env: &'static [(&'static str, &'static str)],
        want: Option<(&'static str, &'static str)>,
    }
    let variable = "environment variable SEMAPHORE_LISTEN";
    let cases = [
        Case {
            name: "the flag alone",
            flag: Some("a:1"),
            env: &[],
            want: Some(("a:1", "flag --listen")),
        },
        Case {
            name: "the variable alone",
            flag: None,
            env: &[("SEMAPHORE_LISTEN", "b:2")],
            want: Some(("b:2", variable)),
        },
        Case {
            name: "the flag beats the variable",
            flag: Some("a:1"),
            env: &[("SEMAPHORE_LISTEN", "b:2")],
            want: Some(("a:1", "flag --listen")),
        },
        Case {
            name: "an empty flag falls to the variable",
            flag: Some(""),
            env: &[("SEMAPHORE_LISTEN", "b:2")],
            want: Some(("b:2", variable)),
        },
        Case {
            name: "an empty variable is not set",
            flag: None,
            env: &[("SEMAPHORE_LISTEN", "")],
            want: None,
        },
    ];
    for case in cases {
        let flags = Flags {
            config: Some("f.yaml".to_owned()),
            listen: case.flag.map(str::to_owned),
            ..Flags::default()
        };
        let got = resolve(&flags, &environment(case.env));
        assert_eq!(
            got.overrides.listen.as_ref().map(given),
            case.want,
            "{}",
            case.name
        );
    }
}

#[test]
fn the_config_and_the_cache_dir_resolve_flag_then_variable() {
    struct Case {
        name: &'static str,
        flags: Flags,
        env: &'static [(&'static str, &'static str)],
        config: Option<&'static str>,
        cache_dir: Option<(&'static str, &'static str)>,
    }
    let cache = |dir: &str| Flags {
        config: Some("f.yaml".to_owned()),
        cache_dir: Some(dir.to_owned()),
        ..Flags::default()
    };
    let cases = [
        Case {
            name: "the config variable alone",
            flags: flags(None),
            env: &[("SEMAPHORE_CONFIG", "v.yaml")],
            config: Some("v.yaml"),
            cache_dir: None,
        },
        Case {
            name: "the config flag beats its variable",
            flags: flags(Some("f.yaml")),
            env: &[("SEMAPHORE_CONFIG", "v.yaml")],
            config: Some("f.yaml"),
            cache_dir: None,
        },
        Case {
            name: "no config",
            flags: flags(None),
            env: &[],
            config: None,
            cache_dir: None,
        },
        Case {
            name: "an empty cache dir flag beats the variable",
            flags: cache(""),
            env: &[("SEMAPHORE_CACHE_DIR", "/c")],
            config: Some("f.yaml"),
            cache_dir: Some(("", "flag --cache-dir")),
        },
        Case {
            name: "the cache dir variable",
            flags: flags(Some("f.yaml")),
            env: &[("SEMAPHORE_CACHE_DIR", "/c")],
            config: Some("f.yaml"),
            cache_dir: Some(("/c", "environment variable SEMAPHORE_CACHE_DIR")),
        },
    ];
    for case in cases {
        let got = resolve(&case.flags, &environment(case.env));
        assert_eq!(got.config, case.config.map(PathBuf::from), "{}", case.name);
        assert_eq!(
            got.overrides.cache_dir.as_ref().map(given),
            case.cache_dir,
            "{}",
            case.name
        );
    }
}

#[test]
fn the_other_variables_are_read_by_name() {
    let env = Environment::read(|name| match name {
        "SEMAPHORE_LOG_LEVEL" => Some("debug".to_owned()),
        "SEMAPHORE_LOG_FORMAT" => Some("text".to_owned()),
        "SEMAPHORE_OPS_LISTEN" => Some("o:3".to_owned()),
        "SEMAPHORE_SHUTDOWN_DRAIN_DELAY" => Some("2s".to_owned()),
        "SEMAPHORE_SHUTDOWN_TIMEOUT" => Some("3s".to_owned()),
        _ => None,
    });
    let got = resolve(&flags(Some("x")), &env).overrides;
    let sources = [
        (got.log_level, "debug", "SEMAPHORE_LOG_LEVEL"),
        (got.log_format, "text", "SEMAPHORE_LOG_FORMAT"),
        (got.ops_listen, "o:3", "SEMAPHORE_OPS_LISTEN"),
        (got.drain_delay, "2s", "SEMAPHORE_SHUTDOWN_DRAIN_DELAY"),
        (got.timeout, "3s", "SEMAPHORE_SHUTDOWN_TIMEOUT"),
    ];
    for (given, value, variable) in sources {
        let given = given.unwrap();
        assert_eq!(given.value, value, "{variable}");
        assert_eq!(given.source, format!("environment variable {variable}"));
    }
}

/// A row that starts the relay with arguments and variables and looks at where it serves and what it logs.
struct Row {
    name: &'static str,
    args: Vec<String>,
    env: Vec<(&'static str, String)>,
    /// The port that must answer.
    port: u16,
    want_log: &'static str,
    /// The log has no JSON line.
    plain: bool,
    /// Text that must not be in the log.
    absent: &'static str,
}

fn row(name: &'static str, port: u16) -> Row {
    Row {
        name,
        args: Vec::new(),
        env: Vec::new(),
        port,
        want_log: "",
        plain: false,
        absent: "",
    }
}

fn run_rows(rows: Vec<Row>) {
    for row in rows {
        // a row that moves a listener serves somewhere else than the file says
        let moved = row.args.iter().any(|a| a.contains("listen"))
            || row.env.iter().any(|(name, _)| name.contains("LISTEN"));
        let site = Site::new(if moved { free_port() } else { row.port }, "");
        let config = site.config();
        let mut args = vec!["--config".to_owned(), config.display().to_string()];
        args.extend(row.args.clone());
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let env: Vec<(&str, &str)> = row.env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let mut relay = Relay::start(site.dir.path(), &args, &env);
        assert!(
            ready(&mut relay, row.port),
            "{}: {}",
            row.name,
            relay.output()
        );
        if !row.want_log.is_empty() {
            assert!(
                relay.has_logged(row.want_log),
                "{}: {}",
                row.name,
                relay.output()
            );
        }
        let output = relay.output();
        if row.plain {
            assert!(
                !output.trim_start().starts_with('{'),
                "{}: {output}",
                row.name
            );
        }
        if !row.absent.is_empty() {
            assert!(!output.contains(row.absent), "{}: {output}", row.name);
        }
    }
}

#[test]
fn the_listen_flags_and_variables_move_the_listeners() {
    let (p1, p2, p3, p4) = (free_port(), free_port(), free_port(), free_port());
    run_rows(vec![
        Row {
            args: vec!["--listen".into(), format!("127.0.0.1:{p1}")],
            ..row("--listen", p1)
        },
        Row {
            env: vec![("SEMAPHORE_LISTEN", format!("127.0.0.1:{p2}"))],
            ..row("SEMAPHORE_LISTEN", p2)
        },
        Row {
            args: vec!["--listen".into(), format!("127.0.0.1:{p3}")],
            env: vec![("SEMAPHORE_LISTEN", "nonsense".into())],
            ..row("--listen over SEMAPHORE_LISTEN", p3)
        },
        Row {
            args: vec!["--ops-listen".into(), format!("127.0.0.1:{p4}")],
            want_log: "ops listening",
            ..row("--ops-listen", p4)
        },
    ]);
}

#[test]
fn the_log_and_cache_flags_and_variables_are_applied() {
    let (p1, p2, p3, p4, p5, p6) = (
        free_port(),
        free_port(),
        free_port(),
        free_port(),
        free_port(),
        free_port(),
    );
    let text = ["--log-format", "text", "--log-level", "info"];
    run_rows(vec![
        Row {
            args: text.map(String::from).to_vec(),
            plain: true,
            want_log: "listening",
            ..row("--log-format", p1)
        },
        Row {
            args: vec!["--log-level".into(), "error".into()],
            absent: "listening",
            ..row("--log-level", p2)
        },
        Row {
            env: vec![
                ("SEMAPHORE_LOG_FORMAT", "text".into()),
                ("SEMAPHORE_LOG_LEVEL", "info".into()),
            ],
            plain: true,
            want_log: "listening",
            ..row("SEMAPHORE_LOG_FORMAT", p3)
        },
        Row {
            env: vec![("SEMAPHORE_LOG_LEVEL", "error".into())],
            absent: "listening",
            ..row("SEMAPHORE_LOG_LEVEL", p4)
        },
        Row {
            args: vec!["--cache-dir".into(), "x".into()],
            want_log: "cacheDir",
            ..row("--cache-dir", p5)
        },
        Row {
            env: vec![("SEMAPHORE_CACHE_DIR", "x".into())],
            want_log: "cacheDir",
            ..row("SEMAPHORE_CACHE_DIR", p6)
        },
    ]);
}

#[test]
fn the_config_variable_starts_the_relay_and_the_flag_wins_over_it() {
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config().display().to_string();
    let mut by_variable = Relay::start(site.dir.path(), &[], &[("SEMAPHORE_CONFIG", &config)]);
    assert!(ready(&mut by_variable, port), "{}", by_variable.output());
    drop(by_variable);
    let other = free_port();
    let site = Site::new(other, "");
    let config = site.config().display().to_string();
    let mut flagged = Relay::start(
        site.dir.path(),
        &["--config", &config],
        &[("SEMAPHORE_CONFIG", "/nonexistent/boot.yaml")],
    );
    assert!(ready(&mut flagged, other), "{}", flagged.output());
}

#[test]
fn the_variables_of_the_shutdown_are_applied() {
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config().display().to_string();
    let mut relay = Relay::start(
        site.dir.path(),
        &["--config", &config],
        &[
            ("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "60s"),
            ("SEMAPHORE_SHUTDOWN_TIMEOUT", "4s"),
        ],
    );
    assert!(ready(&mut relay, port));
    relay.signal("TERM");
    assert!(until(|| status(port, "/readyz") == Some(503)));
    assert!(
        relay.child.try_wait().unwrap().is_none(),
        "the drain delay of the variable was not kept"
    );
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(1));
}

#[test]
fn a_bad_flag_or_variable_is_refused_with_its_source() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        env: &'static [(&'static str, &'static str)],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "--listen",
            args: &["--listen", "nonsense"],
            env: &[],
            want: "server.listeners[0].address: invalid value: set by flag --listen: expected host:port such as :1031",
        },
        Case {
            name: "SEMAPHORE_LISTEN",
            args: &[],
            env: &[("SEMAPHORE_LISTEN", "nonsense")],
            want: "server.listeners[0].address: invalid value: set by environment variable SEMAPHORE_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "--ops-listen",
            args: &["--ops-listen", "nonsense"],
            env: &[],
            want: "server.listeners[1].address: invalid value: set by flag --ops-listen: expected host:port such as :1031",
        },
        Case {
            name: "SEMAPHORE_OPS_LISTEN",
            args: &[],
            env: &[("SEMAPHORE_OPS_LISTEN", "nonsense")],
            want: "server.listeners[1].address: invalid value: set by environment variable SEMAPHORE_OPS_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "--log-level",
            args: &["--log-level", "bogus"],
            env: &[],
            want: "observability.logging.level: invalid value: set by flag --log-level: allowed values: debug, info, warn or error",
        },
        Case {
            name: "SEMAPHORE_LOG_LEVEL",
            args: &[],
            env: &[("SEMAPHORE_LOG_LEVEL", "bogus")],
            want: "observability.logging.level: invalid value: set by environment variable SEMAPHORE_LOG_LEVEL: allowed values: debug, info, warn or error",
        },
        Case {
            name: "--log-format",
            args: &["--log-format", "bogus"],
            env: &[],
            want: "observability.logging.format: invalid value: set by flag --log-format: allowed values: json or text",
        },
        Case {
            name: "SEMAPHORE_LOG_FORMAT",
            args: &[],
            env: &[("SEMAPHORE_LOG_FORMAT", "bogus")],
            want: "observability.logging.format: invalid value: set by environment variable SEMAPHORE_LOG_FORMAT: allowed values: json or text",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_TIMEOUT",
            args: &[],
            env: &[("SEMAPHORE_SHUTDOWN_TIMEOUT", "nonsense")],
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT: expected a positive duration such as \"30s\"",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_TIMEOUT zero",
            args: &[],
            env: &[("SEMAPHORE_SHUTDOWN_TIMEOUT", "0s")],
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_DRAIN_DELAY",
            args: &[],
            env: &[("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "-1s")],
            want: "server.shutdown.drainDelay: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_DRAIN_DELAY: expected a duration such as \"10s\" (\"0s\" for none)",
        },
    ];
    for case in cases {
        let site = Site::new(free_port(), "");
        let config = site.config().display().to_string();
        let mut args = vec!["--config", config.as_str()];
        args.extend(case.args);
        let mut relay = Relay::start(site.dir.path(), &args, case.env);
        assert_eq!(relay.code(), Some(1), "{}: {}", case.name, relay.output());
        assert!(
            relay.output().contains(case.want),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
}

#[test]
fn the_command_line_answers_as_semaphore_does() {
    struct Case {
        name: &'static str,
        args: &'static [&'static str],
        code: i32,
        out: &'static str,
    }
    let cases = [
        Case {
            name: "unknown flag",
            args: &["--bogus"],
            code: 2,
            out: "--bogus",
        },
        Case {
            name: "unknown flag after a good line",
            args: &["--config=x.yaml", "--bogus"],
            code: 2,
            out: "--bogus",
        },
        Case {
            name: "unknown flag after help",
            args: &["--help", "--bogus"],
            code: 2,
            out: "--bogus",
        },
        Case {
            name: "a flag without its value",
            args: &["--config"],
            code: 2,
            out: "--config",
        },
        Case {
            name: "--listen without its value",
            args: &["--listen"],
            code: 2,
            out: "--listen",
        },
        Case {
            name: "--version",
            args: &["--version"],
            code: 0,
            out: "semaffore",
        },
        Case {
            name: "-v",
            args: &["-v"],
            code: 0,
            out: "semaffore",
        },
        Case {
            name: "--help",
            args: &["--help"],
            code: 0,
            out: "--ops-listen",
        },
        Case {
            name: "-h",
            args: &["-h"],
            code: 0,
            out: "--cache-dir",
        },
        Case {
            name: "help wins over version",
            args: &["--version", "--help"],
            code: 0,
            out: "--log-format",
        },
        Case {
            name: "no bootstrap file",
            args: &[],
            code: 1,
            out: "no bootstrap file given: use --config or SEMAPHORE_CONFIG",
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut relay = Relay::start(dir.path(), case.args, &[]);
        assert_eq!(
            relay.code(),
            Some(case.code),
            "{}: {}",
            case.name,
            relay.output()
        );
        assert!(
            relay.output().contains(case.out),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
}
