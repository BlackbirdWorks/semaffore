//! `startTimeout` with a flag source that never answers: the start fails at the bound with one error line, as
//! semaphore's does. The line names the bound that was in force, so a configured value that is ignored shows.

#![cfg(test)]

use std::fmt::Debug;
use std::fs::File;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use semaffore::app::{Bounds, RunError, run_with, tell_bounds};
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::{capture_logs, install_logs, wait_until};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};

/// The made-up credentials of the S3 connection, base64 as `fromEnvB64` reads them.
const ACCESS_KEY: &str = "dGVzdC1hY2Nlc3M=";
const SECRET_KEY: &str = "dGVzdC1zZWNyZXQ=";
const LINE: &str =
    "flag data: the start timeout is over and a flag source was never read: the relay is not ready";
/// Not the default of one minute, and no round number that another bound of the start has.
const BOUND: Duration = Duration::from_millis(1200);
const CONFIGURED: &str = "1200ms";
const FIELD: &str = r#""startTimeout":"1.2s""#;

/// A bootstrap file whose one flag source is an S3 endpoint that takes the connection and never answers: the listener
/// is bound and never accepted.
struct Silent {
    /// Dropped, the port refuses the connection.
    endpoint: Option<TcpListener>,
    dir: tempfile::TempDir,
}

impl Silent {
    fn new(api: &str, start_timeout: &str) -> Self {
        Self::naming(
            api,
            start_timeout,
            "flags: {sources: [{connection: s, key: a.yaml}]}",
        )
    }

    /// `named` is the line of the bootstrap file that names the source.
    fn naming(api: &str, start_timeout: &str, named: &str) -> Self {
        let endpoint = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = endpoint.local_addr().unwrap().port();
        let dir = tempfile::tempdir().unwrap();
        let silent = Self {
            endpoint: Some(endpoint),
            dir,
        };
        std::fs::write(
            silent.config(),
            format!(
                "version: 2\nstartTimeout: {start_timeout}\nconnections:\n  s: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{port}\", pathStyle: true, bucket: b, credentials: {{type: static, accessKeyId: {{fromEnvB64: AK}}, secretAccessKey: {{fromEnvB64: SK}}}}}}\n{named}\nserver:\n  listeners:\n    - {{name: api, address: \"{api}\"}}\n"
            ),
        )
        .unwrap();
        silent
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("bootstrap.yaml")
    }
}

const SET_SOURCE: &str = "flagSets: {sources: [{connection: s, prefix: sets/}]}";

/// The process: exit code, the one line and the value on it.
#[tokio::test]
async fn a_flag_source_that_never_answers_fails_the_start_at_the_timeout() {
    let silent = Silent::naming(
        &format!("127.0.0.1:{}", semaffore_testhelpers::free_port()),
        CONFIGURED,
        SET_SOURCE,
    );
    let log = silent.dir.path().join("relay.log");
    let out = File::create(&log).unwrap();
    let started = Instant::now();
    let mut relay = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", silent.config())
        .env("AK", ACCESS_KEY)
        .env("SK", SECRET_KEY)
        .stdin(Stdio::null())
        .stderr(out.try_clone().unwrap())
        .stdout(out)
        .spawn()
        .unwrap();
    // a far ceiling, not an assertion of speed: a start that never ends must fail here and leave no process
    let mut status = None;
    let ended = wait_until(
        Duration::from_millis(20),
        Duration::from_secs(120),
        async || {
            status = relay.try_wait().unwrap();
            status.is_some()
        },
    )
    .await;
    let waited = started.elapsed();
    if !ended {
        relay.kill().unwrap();
        relay.wait().unwrap();
    }
    let text = std::fs::read_to_string(&log).unwrap();
    assert_eq!(status.and_then(|status| status.code()), Some(1), "{text}");
    assert!(waited >= BOUND, "{waited:?} {text}");
    let lines: Vec<&str> = text.lines().filter(|line| line.contains(LINE)).collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines[0].contains(FIELD), "{text}");
}

/// Run the relay on `silent` until it ends by itself and give its exit code and log.
async fn run_to_its_end(silent: &Silent, access: &str) -> (Option<i32>, String) {
    let log = silent.dir.path().join("relay.log");
    let out = File::create(&log).unwrap();
    let mut relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", silent.config())
            .env("AK", access)
            .env("SK", SECRET_KEY)
            .stdin(Stdio::null())
            .stderr(out.try_clone().unwrap())
            .stdout(out)
            .spawn()
            .unwrap(),
    );
    let mut status = None;
    let ended = wait_until(
        Duration::from_millis(20),
        Duration::from_secs(120),
        async || {
            status = relay.0.try_wait().unwrap();
            status.is_some()
        },
    )
    .await;
    assert!(ended, "the relay did not end");
    let code = status.and_then(|status| status.code());
    (code, std::fs::read_to_string(&log).unwrap())
}

/// The first line of `text` that holds `part`.
fn line<'a>(text: &'a str, part: &str) -> &'a str {
    text.lines()
        .find(|line| line.contains(part))
        .unwrap_or_else(|| panic!("no {part}: {text}"))
}

/// The made-up marker, `marker-value`, base64 as the environment gives it.
const MARKER_KEY: &str = "bWFya2VyLXZhbHVl";

/// Semaphore `noteTimeout`: the line of the bound names each unread source with its cause. The start lines and the line
/// of the bound hold no other content of the bootstrap file and no value of the environment.
#[tokio::test]
async fn the_line_of_the_bound_names_each_unread_source_and_its_cause() {
    struct Case {
        name: &'static str,
        /// The endpoint refuses the connection; else it takes it and never answers.
        refused: bool,
        start_timeout: &'static str,
        want: [&'static str; 3],
    }
    for case in [
        Case {
            name: "a source that never answers",
            refused: false,
            start_timeout: CONFIGURED,
            want: [
                "s/a/",
                "timeout",
                "the read took longer than the start deadline allowed",
            ],
        },
        Case {
            name: "a source that fails",
            refused: true,
            // room for the retries of the client, so that the failure is told before the bound
            start_timeout: "20s",
            want: ["causes", "s/a/", "unavailable"],
        },
    ] {
        let api = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
        let mut silent = Silent::new(&api, case.start_timeout);
        // a source of `flagSets.sources`: the `flags` block is never one of the unread sources of the line
        let config = std::fs::read_to_string(silent.config()).unwrap();
        let config = config.replace(
            "flags: {sources: [{connection: s, key: a.yaml}]}",
            "flagSets: {sources: [{connection: s, prefix: a/}]}",
        );
        std::fs::write(silent.config(), config).unwrap();
        if case.refused {
            silent.endpoint = None;
        }
        let (code, text) = run_to_its_end(&silent, MARKER_KEY).await;
        assert_eq!(code, Some(1), "{}: {text}", case.name);
        let bound = line(&text, LINE);
        for part in case.want {
            assert!(bound.contains(part), "{}: {part}: {bound}", case.name);
        }
        assert_eq!(
            text.matches("relay: starting").count(),
            1,
            "{}: {text}",
            case.name
        );
        let start = line(&text, "relay: starting");
        for part in [
            r#""drainDelay":"0ns""#,
            r#""shutdownTimeout":"15s""#,
            r#""drainTimeout":"0ns""#,
            r#""worstCaseStop":"23s""#,
        ] {
            assert!(start.contains(part), "{}: {part}: {start}", case.name);
        }
        let zero = line(&text, "the drain delay is 0");
        for told in [bound, start, zero] {
            for marker in ["marker", MARKER_KEY, SECRET_KEY, "127.0.0.1", "us-east-1"] {
                assert!(!told.contains(marker), "{}: {marker}: {told}", case.name);
            }
        }
    }
}

/// The start line has the bounds and their sum; the warning is for a sum over 30 s, the note for no drain delay.
#[test]
fn the_start_lines_say_how_long_a_stop_can_take() {
    struct Case {
        name: &'static str,
        /// Drain delay, shutdown timeout, exporter drain timeout, in seconds.
        stages: [u64; 3],
        worst: &'static str,
        warned: usize,
        noted: usize,
    }
    let case = |name, stages, worst, warned, noted| Case {
        name,
        stages,
        worst,
        warned,
        noted,
    };
    for case in [
        case("the defaults", [0, 15, 0], "23s", 0, 1),
        case("30 s is inside the grace period", [2, 10, 10], "30s", 0, 0),
        // the last wait of the runtime for blocked threads takes this one over
        case("2 s, 15 s and 10 s", [2, 15, 10], "35s", 1, 0),
        case("over 30 s", [3, 10, 10], "31s", 1, 0),
    ] {
        let logs = capture_logs();
        let [delay, timeout, drain] = case.stages.map(Duration::from_secs);
        tell_bounds(Bounds {
            start_timeout: Duration::from_secs(60),
            drain_delay: delay,
            shutdown_timeout: timeout,
            drain_timeout: drain,
        });
        for part in [
            semaffore_http::server::VERSION,
            "startTimeout",
            "60s",
            case.worst,
        ] {
            assert!(logs.lines_with(part) >= 1, "{}: {part}", case.name);
        }
        let grace = logs.lines_with("the default grace period of Kubernetes");
        assert_eq!(grace, case.warned, "{}", case.name);
        let zero = logs.lines_with("the drain delay is 0");
        assert_eq!(zero, case.noted, "{}", case.name);
    }
}

/// A relay process that ends with the test, however the test ends.
struct Relay(std::process::Child);

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// `/startupz` is 200 while the first look of a source still runs; `/readyz` waits for it.
#[tokio::test]
async fn startupz_answers_200_while_a_source_has_not_ended_its_first_look() {
    let api = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
    // far past the ceiling of the wait below: the start does not fail first
    let silent = Silent::new(&api, "10m");
    let _relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", silent.config())
            .env("AK", ACCESS_KEY)
            .env("SK", SECRET_KEY)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let started = wait_until(
        Duration::from_millis(20),
        Duration::from_secs(120),
        async || {
            let answer = client.get(format!("http://{api}/startupz")).send().await;
            answer.is_ok_and(|answer| answer.status() == 200)
        },
    )
    .await;
    assert!(started, "/startupz never answered 200");
    let ready = client
        .get(format!("http://{api}/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), 503);
    // the look has not ended: a 200 of `/startupz` after it would read `flag-source-unread` here
    assert_eq!(
        ready.text().await.unwrap(),
        r#"{"reason":"waiting-for-flag-sets","ready":false}"#
    );
}

/// The `startTimeout` value of each line of the bound, with the time at which it was logged.
#[derive(Clone, Default)]
struct BoundLines(
    Arc<Mutex<Vec<(tokio::time::Instant, String)>>>,
    /// The `sources` of those lines.
    Arc<Mutex<Vec<String>>>,
    /// The `causes` of those lines.
    Arc<Mutex<Vec<String>>>,
);

impl<S: Subscriber> Layer<S> for BoundLines {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        // the start line names the bound too, at `info`
        if *event.metadata().level() == tracing::Level::ERROR {
            event.record(&mut self.clone());
        }
    }
}

impl Visit for BoundLines {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "sources" {
            self.1.lock().unwrap().push(format!("{value:?}"));
        }
        if field.name() == "causes" {
            self.2.lock().unwrap().push(format!("{value:?}"));
        }
        if field.name() == "startTimeout" {
            let line = (tokio::time::Instant::now(), format!("{value:?}"));
            self.0.lock().unwrap().push(line);
        }
    }
}

/// In process on the paused clock of tokio, where the time that passes is the time of the timers: the line of the bound
/// is logged at the configured value, neither before it nor at the default, however slow the machine is.
#[tokio::test(start_paused = true)]
async fn the_start_bound_fires_at_the_configured_value_and_not_before() {
    // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
    install_logs();
    let lines = BoundLines::default();
    // of this thread only, which is the whole paused runtime; it comes before the global logger of the relay
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
    let silent = Silent::naming(
        &format!("127.0.0.1:{}", semaffore_testhelpers::free_port()),
        CONFIGURED,
        SET_SOURCE,
    );
    let started = tokio::time::Instant::now();
    let result = Box::pin(run_with(
        &silent.config(),
        &Overrides::default(),
        &Variables::default(),
        Arc::new(|name: &str| match name {
            "AK" => Some(ACCESS_KEY.to_owned()),
            "SK" => Some(SECRET_KEY.to_owned()),
            _ => None,
        }),
    ))
    .await;
    assert!(matches!(result, Err(RunError::StartTimeout)), "{result:?}");
    let lines = lines.0.lock().unwrap().clone();
    let [(at, value)] = lines.as_slice() else {
        panic!("one line of the bound: {lines:?}");
    };
    assert_eq!(value, "1.2s");
    let after = at.duration_since(started);
    // the timers of tokio have a step of one millisecond
    assert!(
        (BOUND..=BOUND + Duration::from_millis(5)).contains(&after),
        "{after:?}"
    );
}

/// semaphore `Consumer.noteTimeout`: the line of the bound names each flag set source that was never read, as its
/// connection and place.
#[tokio::test(start_paused = true)]
async fn the_line_of_the_start_bound_names_the_source_that_never_answered() {
    // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
    install_logs();
    let lines = BoundLines::default();
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
    let silent = Silent::naming(
        &format!("127.0.0.1:{}", semaffore_testhelpers::free_port()),
        CONFIGURED,
        SET_SOURCE,
    );
    let result = Box::pin(run_with(
        &silent.config(),
        &Overrides::default(),
        &Variables::default(),
        Arc::new(|name: &str| match name {
            "AK" => Some(ACCESS_KEY.to_owned()),
            "SK" => Some(SECRET_KEY.to_owned()),
            _ => None,
        }),
    ))
    .await;
    assert!(matches!(result, Err(RunError::StartTimeout)), "{result:?}");
    assert_eq!(*lines.1.lock().unwrap(), [r#"["s/sets/"]"#]);
    // a list of objects, as semaphore logs it
    assert_eq!(
        *lines.2.lock().unwrap(),
        [
            r#"[{"source":"s/sets/","reason":"timeout","detail":"the read took longer than the start deadline allowed"}]"#
        ]
    );
}

/// semaphore `maxWaiting`: the line of the bound lists the causes of 10 sources and no more.
#[tokio::test(start_paused = true)]
async fn the_line_of_the_start_bound_lists_at_most_10_causes() {
    // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
    install_logs();
    let lines = BoundLines::default();
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
    let sources: Vec<String> = (10..22)
        .map(|i| format!("{{connection: s, prefix: p{i}/}}"))
        .collect();
    let silent = Silent::naming(
        &format!("127.0.0.1:{}", semaffore_testhelpers::free_port()),
        CONFIGURED,
        &format!("flagSets: {{sources: [{}]}}", sources.join(", ")),
    );
    let result = Box::pin(run_with(
        &silent.config(),
        &Overrides::default(),
        &Variables::default(),
        Arc::new(|name: &str| match name {
            "AK" => Some(ACCESS_KEY.to_owned()),
            "SK" => Some(SECRET_KEY.to_owned()),
            _ => None,
        }),
    ))
    .await;
    assert!(matches!(result, Err(RunError::StartTimeout)), "{result:?}");
    let causes = lines.2.lock().unwrap().clone();
    let [causes] = causes.as_slice() else {
        panic!("one line of the bound: {causes:?}");
    };
    let causes: Vec<serde_json::Value> = serde_json::from_str(causes).unwrap();
    let named: Vec<&str> = causes.iter().filter_map(|c| c["source"].as_str()).collect();
    let want: Vec<String> = (10..20).map(|i| format!("s/p{i}/")).collect();
    assert_eq!(named, want);
}

/// semaphore `Consumer.expire`: the `flags` block is in no never-read list, so a block whose read never answers does not
/// fail the start. The relay is ready, `degraded`, at the bound; `/info` says that the bound passed and names the block.
/// Run against semaphore `main`.
#[tokio::test]
async fn a_block_that_never_answers_leaves_the_relay_ready_and_degraded_at_the_timeout() {
    let api = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
    let ops = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
    let silent = Silent::new(&api, CONFIGURED);
    let config = std::fs::read_to_string(silent.config()).unwrap();
    std::fs::write(
        silent.config(),
        format!("{config}    - {{name: ops, role: ops, address: \"{ops}\"}}\n"),
    )
    .unwrap();
    let mut relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", silent.config())
            .env("AK", ACCESS_KEY)
            .env("SK", SECRET_KEY)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let mut body = String::new();
    let mut exited = None;
    let ended = wait_until(
        Duration::from_millis(20),
        Duration::from_secs(120),
        async || {
            exited = relay.0.try_wait().unwrap();
            let Ok(answer) = client.get(format!("http://{api}/readyz")).send().await else {
                return exited.is_some();
            };
            let ready = answer.status() == 200;
            body = answer.text().await.unwrap_or_default();
            ready || exited.is_some()
        },
    )
    .await;
    assert!(ended && exited.is_none(), "{exited:?} {body}");
    assert_eq!(body, r#"{"state":"degraded","ready":true}"#);
    for path in ["startupz", "livez"] {
        let answer = client.get(format!("http://{api}/{path}")).send().await;
        assert_eq!(answer.unwrap().status(), 200, "{path}");
    }
    let info = client.get(format!("http://{ops}/info")).send().await;
    let info = info.unwrap().text().await.unwrap();
    for part in [
        r#""startTimedOut":true"#,
        r#""invalid":[{"file":"the flags section of the bootstrap file","reason":"flags s/a.yaml: the read took longer than the start deadline allowed","keptPrevious":false}]"#,
        r#""invalidCount":1"#,
    ] {
        assert!(info.contains(part), "{part}: {info}");
    }
}
