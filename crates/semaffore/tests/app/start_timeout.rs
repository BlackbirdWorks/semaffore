//! `startTimeout` with a flag source that never answers: the start fails at the bound with one error line, as
//! semaphore's does. The line names the bound that was in force, so a configured value that is ignored shows.

use base64::Engine as _;
use futures_util::StreamExt as _;
use parking_lot::Mutex;
use semaffore_testhelpers::word_of;
use std::fmt::Debug;
use std::fs::File;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rstest::rstest;
use semaffore::app::{Bounds, RunError, run_with, tell_bounds};
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::{capture_logs, install_logs, wait_until, within_test_timeout};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

/// The made-up credentials of the S3 connection, as words.
const ACCESS_KEY: &str = "test access";
const PLAIN_SAMPLE: &str = "test sample";

/// A value as `fromEnvB64` reads it.
fn encoded(words: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(word_of(words))
}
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
            semaffore_testhelpers::fill(include_str!("../fixtures/start_timeout_01.txt"))
                .replace("@start_timeout@", start_timeout)
                .replace("@port@", &port.to_string())
                .replace("@named@", named)
                .replace("@api@", api),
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
#[rstest]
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
        .env("AK", encoded(ACCESS_KEY))
        .env("SK", encoded(PLAIN_SAMPLE))
        .stdin(Stdio::null())
        .stderr(out.try_clone().unwrap())
        .stdout(out)
        .spawn()
        .unwrap();
    // a far ceiling, not an assertion of speed: a start that never ends must fail here and leave no process
    let mut status = None;
    let ended = wait_until(Duration::from_millis(20), async || {
        status = relay.try_wait().unwrap();
        status.is_some()
    })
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

/// An embedded run leaves its caller's runtime running, so a socket it took before its start failed has to be ended
/// by the run itself.
#[rstest]
#[tokio::test]
async fn a_failed_start_of_an_embedded_run_ends_the_websockets_it_took() {
    install_logs();
    let port = semaffore_testhelpers::free_port();
    let dir = tempfile::tempdir().unwrap();
    for folder in ["flags", "flagsets"] {
        std::fs::create_dir(dir.path().join(folder)).unwrap();
    }
    let flag = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    std::fs::write(dir.path().join("flags/main.yaml"), flag).unwrap();
    let key = word_of(MARKER_KEY);
    let set = format!("name: a\napiKeys: [{key}]\nflags:\n  - key: flags/main.yaml\n");
    std::fs::write(dir.path().join("flagsets/a.yaml"), set).unwrap();
    let named = format!(
        "  c: {{type: file, path: {}}}\nflagSets: {{sources: [{{connection: s, prefix: sets/}}, \
         {{connection: c, prefix: flagsets/}}]}}",
        dir.path().display()
    );
    let silent = Silent::naming(&format!("127.0.0.1:{port}"), "3s", &named);
    let text = std::fs::read_to_string(silent.config()).unwrap().replace(
        "server:\n",
        "server:\n  streams: {websocket: {enabled: true}}\n",
    );
    std::fs::write(silent.config(), text).unwrap();
    let var = |name: &str| {
        let words = if name == "AK" {
            ACCESS_KEY
        } else {
            PLAIN_SAMPLE
        };
        Some(encoded(words))
    };
    let config = silent.config();
    let (overrides, variables) = (Overrides::default(), Variables::default());
    let run = run_with(&config, &overrides, &variables, Arc::new(var));
    let (ran, closed) = tokio::join!(
        run,
        within_test_timeout("the close frame", close_code_of_a_socket(port, &key))
    );
    assert!(matches!(ran, Err(RunError::StartTimeout)), "{ran:?}");
    assert_eq!(closed.unwrap(), Some(CloseCode::Away));
}

/// Open a change stream as soon as the relay takes one, and give the code it is closed with.
async fn close_code_of_a_socket(port: u16, key: &str) -> Option<CloseCode> {
    let mut open = None;
    let opened = wait_until(Duration::from_millis(20), async || {
        let url = format!("ws://127.0.0.1:{port}/stream/v1/ws/flag/change");
        let mut request = url.into_client_request().unwrap();
        request
            .headers_mut()
            .insert("x-api-key", key.parse().unwrap());
        let Ok(stream) = TcpStream::connect(("127.0.0.1", port)).await else {
            return false;
        };
        open = tokio_tungstenite::client_async(request, stream).await.ok();
        open.is_some()
    });
    assert!(opened.await, "no stream was taken");
    let (mut socket, _) = open.unwrap();
    while let Some(Ok(message)) = socket.next().await {
        if let Message::Close(frame) = message {
            return frame.map(|frame| frame.code);
        }
    }
    None
}

/// Run the relay on `silent` until it ends by itself and give its exit code and log.
async fn run_to_its_end(silent: &Silent, access: &str) -> (Option<i32>, String) {
    let log = silent.dir.path().join("relay.log");
    let out = File::create(&log).unwrap();
    let mut relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", silent.config())
            .env("AK", access)
            .env("SK", encoded(PLAIN_SAMPLE))
            .stdin(Stdio::null())
            .stderr(out.try_clone().unwrap())
            .stdout(out)
            .spawn()
            .unwrap(),
    );
    let mut status = None;
    let ended = wait_until(Duration::from_millis(20), async || {
        status = relay.0.try_wait().unwrap();
        status.is_some()
    })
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

/// The made-up marker, as words: the environment gives it as `fromEnvB64` reads it.
const MARKER_KEY: &str = "marker value";

/// Semaphore `noteTimeout`: the line of the bound names each unread source with its cause. The start lines and the line
/// of the bound hold no other content of the bootstrap file and no value of the environment.
#[rstest]
#[case::a_source_that_never_answers(
    false,
    CONFIGURED,
    ["s/a/", "timeout", "the read took longer than the start deadline allowed"]
)]
// one attempt, so the failure is told at once; the rest of the bound is room for a slow machine
#[case::a_source_that_fails(true, "3s", ["causes", "s/a/", "unavailable"])]
#[tokio::test]
async fn the_line_of_the_bound_names_each_unread_source_and_its_cause(
    // the endpoint refuses the connection; else it takes it and never answers
    #[case] refused: bool,
    #[case] start_timeout: &str,
    #[case] want: [&str; 3],
) {
    let api = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
    // a source of `flagSets.sources`: the `flags` block is never one of the unread sources of the line
    let mut silent = Silent::naming(
        &api,
        start_timeout,
        "flagSets: {sources: [{connection: s, prefix: a/}]}",
    );
    if refused {
        silent.endpoint = None;
        let config = std::fs::read_to_string(silent.config()).unwrap();
        let once = config.replace("bucket: b,", "bucket: b, retry: {maxAttempts: 1},");
        std::fs::write(silent.config(), once).unwrap();
    }
    let (code, text) = run_to_its_end(&silent, &encoded(MARKER_KEY)).await;
    assert_eq!(code, Some(1), "{text}");
    let bound = line(&text, LINE);
    for part in want {
        assert!(bound.contains(part), "{part}: {bound}");
    }
    assert_eq!(text.matches("relay: starting").count(), 1, "{text}");
    let start = line(&text, "relay: starting");
    for part in [
        r#""drainDelay":"0ns""#,
        r#""shutdownTimeout":"15s""#,
        r#""drainTimeout":"0ns""#,
        r#""worstCaseStop":"23s""#,
    ] {
        assert!(start.contains(part), "{part}: {start}");
    }
    let zero = line(&text, "the drain delay is 0");
    for told in [bound, start, zero] {
        for marker in [
            "marker",
            &word_of(MARKER_KEY),
            &encoded(MARKER_KEY),
            &encoded(PLAIN_SAMPLE),
            "127.0.0.1",
            "us-east-1",
        ] {
            assert!(!told.contains(marker), "{marker}: {told}");
        }
    }
}

mod tell_bounds {
    use super::{Bounds, Duration, capture_logs, rstest, tell_bounds};

    /// The start line has the bounds and their sum; the warning is for a sum over 30 s, the note for no drain delay.
    /// `stages` are the drain delay, shutdown timeout and exporter drain timeout, in seconds.
    #[rstest]
    #[case::the_defaults([0, 15, 0], "23s", 0, 1)]
    #[case::thirty_seconds_is_inside_the_grace_period([2, 10, 10], "30s", 0, 0)]
    // the last wait of the runtime for blocked threads takes this one over
    #[case::two_fifteen_and_ten_seconds([2, 15, 10], "35s", 1, 0)]
    #[case::over_thirty_seconds([3, 10, 10], "31s", 1, 0)]
    fn the_start_lines_say_how_long_a_stop_can_take(
        #[case] stages: [u64; 3],
        #[case] worst: &str,
        #[case] warned: usize,
        #[case] noted: usize,
    ) {
        let logs = capture_logs();
        let [delay, timeout, drain] = stages.map(Duration::from_secs);
        tell_bounds(Bounds {
            start_timeout: Duration::from_secs(60),
            drain_delay: delay,
            shutdown_timeout: timeout,
            drain_timeout: drain,
        });
        for part in [semaffore_http::VERSION, "startTimeout", "60s", worst] {
            assert!(logs.lines_with(part) >= 1, "{part}");
        }
        let grace = logs.lines_with("the default grace period of Kubernetes");
        assert_eq!(grace, warned);
        assert_eq!(logs.lines_with("the drain delay is 0"), noted);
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
#[rstest]
#[tokio::test]
async fn startupz_answers_200_while_a_source_has_not_ended_its_first_look() {
    let api = format!("127.0.0.1:{}", semaffore_testhelpers::free_port());
    // far past the ceiling of the wait below: the start does not fail first
    let silent = Silent::new(&api, "10m");
    let _relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", silent.config())
            .env("AK", encoded(ACCESS_KEY))
            .env("SK", encoded(PLAIN_SAMPLE))
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let started = wait_until(Duration::from_millis(20), async || {
        let answer = client.get(format!("http://{api}/startupz")).send().await;
        answer.is_ok_and(|answer| answer.status() == 200)
    })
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
            self.1.lock().push(format!("{value:?}"));
        }
        if field.name() == "causes" {
            self.2.lock().push(format!("{value:?}"));
        }
        if field.name() == "startTimeout" {
            let line = (tokio::time::Instant::now(), format!("{value:?}"));
            self.0.lock().push(line);
        }
    }
}

mod run_with {
    use super::{
        ACCESS_KEY, Arc, BOUND, BoundLines, CONFIGURED, Duration, Overrides, PLAIN_SAMPLE,
        RunError, Silent, Variables, encoded, install_logs, rstest, run_with,
    };
    use tracing_subscriber::layer::SubscriberExt as _;

    /// In process on the paused clock of tokio, where the time that passes is the time of the timers: the line of the bound
    /// is logged at the configured value, neither before it nor at the default, however slow the machine is. As semaphore
    /// `Consumer.noteTimeout`, it names each flag set source that was never read, as its connection and place; as
    /// `maxWaiting`, it lists the causes of 10 sources and no more.
    #[rstest]
    #[case::one_source_is_named(1, 1, Some(r#"["s/sets/"]"#))]
    #[case::at_most_10_causes_of_12_sources(12, 10, None)]
    #[tokio::test(start_paused = true)]
    async fn the_start_bound_fires_at_the_configured_value_and_not_before(
        #[case] sources: usize,
        #[case] listed: usize,
        #[case] want_sources: Option<&str>,
    ) {
        // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
        install_logs();
        let lines = BoundLines::default();
        // of this thread only, which is the whole paused runtime; it comes before the global logger of the relay
        let _capture =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
        let prefixes: Vec<String> = if sources == 1 {
            vec!["sets/".to_owned()]
        } else {
            (10..).take(sources).map(|i| format!("p{i}/")).collect()
        };
        let named: Vec<String> = prefixes
            .iter()
            .map(|prefix| format!("{{connection: s, prefix: {prefix}}}"))
            .collect();
        let silent = Silent::naming(
            &format!("127.0.0.1:{}", semaffore_testhelpers::free_port()),
            CONFIGURED,
            &format!("flagSets: {{sources: [{}]}}", named.join(", ")),
        );
        let started = tokio::time::Instant::now();
        let result = Box::pin(run_with(
            &silent.config(),
            &Overrides::default(),
            &Variables::default(),
            Arc::new(|name: &str| match name {
                "AK" => Some(encoded(ACCESS_KEY)),
                "SK" => Some(encoded(PLAIN_SAMPLE)),
                _ => None,
            }),
        ))
        .await;
        assert!(matches!(result, Err(RunError::StartTimeout)), "{result:?}");
        let bounds = lines.0.lock().clone();
        let [(at, value)] = bounds.as_slice() else {
            panic!("one line of the bound: {bounds:?}");
        };
        assert_eq!(value, "1.2s");
        let after = at.duration_since(started);
        // the timers of tokio have a step of one millisecond
        assert!(
            (BOUND..=BOUND.saturating_add(Duration::from_millis(5))).contains(&after),
            "{after:?}"
        );
        if let Some(want) = want_sources {
            assert_eq!(*lines.1.lock(), [want]);
        }
        let causes = lines.2.lock().clone();
        let [causes] = causes.as_slice() else {
            panic!("one line of the bound: {causes:?}");
        };
        // a list of objects, as semaphore logs it
        let want: Vec<String> = prefixes
        .iter()
        .take(listed)
        .map(|prefix| {
            format!(
                r#"{{"source":"s/{prefix}","reason":"timeout","detail":"the read took longer than the start deadline allowed"}}"#
            )
        })
        .collect();
        assert_eq!(*causes, format!("[{}]", want.join(",")));
    }
}

/// semaphore `Consumer.expire`: the `flags` block is in no never-read list, so a block whose read never answers does not
/// fail the start. The relay is ready, `degraded`, at the bound; `/info` says that the bound passed and names the block.
/// Run against semaphore `main`.
#[rstest]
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
            .env("AK", encoded(ACCESS_KEY))
            .env("SK", encoded(PLAIN_SAMPLE))
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let mut body = String::new();
    let mut exited = None;
    let ended = wait_until(Duration::from_millis(20), async || {
        exited = relay.0.try_wait().unwrap();
        let Ok(answer) = client.get(format!("http://{api}/readyz")).send().await else {
            return exited.is_some();
        };
        let ready = answer.status() == 200;
        body = answer.text().await.unwrap_or_default();
        ready || exited.is_some()
    })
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
