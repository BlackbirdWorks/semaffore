//! The panic hook of the relay, which is process-wide: the one row of this binary.

use semaffore_testhelpers::word_of;
use std::convert::Infallible;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::response::Response;
use rstest::rstest;
use semaffore::app::log_panics;
use semaffore::logs;
use semaffore::reload::{ReloadFile, ReloadTarget, Reloader};
use semaffore_config::{LogFormat, Overrides};
use semaffore_core::{Registry, ReloadedPlaces, Status, guarded, guarded_call};
use semaffore_http::{AppState, MainService, Settings};
use semaffore_testhelpers::{FixedClock, LogBuffer};
use tower::{ServiceExt, service_fn};

/// A targeting key that a client sent.
const TARGETING_KEY_WORDS: &str = "marker in the panic text";
/// The API key of a flag set file that is being parsed.
const PLAIN_SAMPLE: &str = "zq new unseen 44";
/// The admin key of a bootstrap file that is read again.
const ADMIN_KEY_WORDS: &str = "zq new admin 58";

/// What the log tells of a panic: whether it has the place, whether it has the line of the catch, and whether it has
/// any of the message.
#[derive(Debug, PartialEq)]
struct Told {
    location: bool,
    caught: bool,
    message: bool,
}

fn told(log: &LogBuffer, catch_line: &str, quoted: &str) -> Told {
    let text = log.text();
    let told = Told {
        location: text.contains("panic_log.rs:"),
        caught: text.contains(catch_line),
        message: text.contains("cannot use") || text.contains(quoted),
    };
    log.clear();
    told
}

/// The statuses of a request whose handler panics and of the one after it.
async fn panicking_request() -> (u16, u16) {
    let state = AppState {
        registry: Arc::new(Registry::default()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
        settings: Arc::new(Settings::default()),
    };
    let inner = service_fn(|request: Request| async move {
        assert!(
            request.uri().path() != "/boom",
            "cannot use targeting key {}",
            word_of(TARGETING_KEY_WORDS)
        );
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let service = MainService::keyed(inner, &state);
    let status = async |path: &str| {
        let request = Request::builder().uri(path).body(Body::empty()).unwrap();
        let answer = service.clone().oneshot(request).await;
        answer.map_or(0, |response| response.status().as_u16())
    };
    (status("/boom").await, status("/fine").await)
}

/// A bootstrap reload whose message quotes the admin key.
async fn panicking_reload() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let yaml = "version: 2\nconnections:\n  fs: {type: file, path: flags}\n\
        flags: {sources: [{connection: fs, key: a.json}]}\n\
        auth: {adminKeys: [{fromEnv: ADMIN}]}\n";
    std::fs::write(file.path(), yaml).unwrap();
    let running = semaffore_testhelpers::bootstrap(yaml).unwrap();
    let (sources, _places) = tokio::sync::watch::channel(ReloadedPlaces::default());
    let mut reloader = Reloader::new(
        ReloadFile {
            config: Arc::from(file.path()),
            overrides: Arc::new(Overrides::default()),
            running: Arc::new(running),
            var: Arc::new(|_: &str| panic!("cannot use admin key {}", word_of(ADMIN_KEY_WORDS))),
        },
        ReloadTarget {
            sources,
            registry: Arc::new(Registry::default()),
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
        },
    );
    reloader.reload().await;
}

mod log_panics {
    use super::{
        ADMIN_KEY_WORDS, LogBuffer, LogFormat, PLAIN_SAMPLE, TARGETING_KEY_WORDS, Told, guarded,
        guarded_call, log_panics, logs, panicking_reload, panicking_request, rstest, told, word_of,
    };
    use tracing_subscriber::layer::SubscriberExt as _;

    #[rstest]
    #[tokio::test]
    async fn every_panic_is_logged_with_its_location_and_never_with_its_message() {
        let log = LogBuffer::default();
        let subscriber =
            tracing_subscriber::registry().with(logs::layer(LogFormat::Json, log.clone()));
        let _logging = tracing::subscriber::set_default(subscriber);
        log_panics();

        let statuses = panicking_request().await;
        let request = told(
            &log,
            "a request handler panicked",
            &word_of(TARGETING_KEY_WORDS),
        );

        let parse = guarded_call("the parse of the row", || {
            panic!("cannot use apiKeys {}", word_of(PLAIN_SAMPLE))
        });
        assert_eq!(parse, None::<()>);
        let parse = told(&log, "the parse of the row", &word_of(PLAIN_SAMPLE));

        panicking_reload().await;
        let reload = told(&log, "background task panicked", &word_of(ADMIN_KEY_WORDS));

        let after = guarded("the round after", async { 7 }).await;

        // the hook of the test harness again, so that a row that differs is printed
        drop(std::panic::take_hook());
        let want = || Told {
            location: true,
            caught: true,
            message: false,
        };
        assert_eq!(
            (statuses, request, parse, reload, after),
            ((500, 200), want(), want(), want(), Some(7))
        );
    }
}
