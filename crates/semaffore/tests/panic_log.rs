//! The panic hook of the relay, which is process-wide, and the panic lines of a log built as the relay builds it: the
//! one row of this binary.
#![cfg(test)]

use std::convert::Infallible;
use std::panic::resume_unwind;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore::app::log_panics;
use semaffore::logs;
use semaffore_config::{ApiKey, LogFormat, Secret};
use semaffore_core::{
    FlagSetState, Registry, RuleFailureLog, Scrubber, Snapshot, Status, decode_base64, guarded_call,
};
use semaffore_http::{AppState, MainService, Settings};
use semaffore_testhelpers::{FixedClock, LogBuffer};
use tower::{ServiceExt, service_fn};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;

/// `zq-valkey-pass-91`
const VALKEY_PASSWORD_B64: &str = "enEtdmFsa2V5LXBhc3MtOTE=";
/// `zq/s3+secret=Key`
const S3_SECRET_B64: &str = "enEvczMrc2VjcmV0PUtleQ==";
/// `zq-flagset-key-07`
const API_KEY_B64: &str = "enEtZmxhZ3NldC1rZXktMDc=";
/// `zq-rotated-old-1`
const BEFORE_ROTATION_B64: &str = "enEtcm90YXRlZC1vbGQtMQ==";
/// `zq-rotated-new-2`
const AFTER_ROTATION_B64: &str = "enEtcm90YXRlZC1uZXctMg==";
/// `zq p@ss/w:rd`
const URL_PASSWORD_B64: &str = "enEgcEBzcy93OnJk";
/// `zq p@ss/w:rd`, percent-encoded
const URL_PASSWORD_ENCODED_B64: &str = "enElMjBwJTQwc3MlMkZ3JTNBcmQ=";
/// `zq"quo\te-pw`
const QUOTED_PASSWORD_B64: &str = "enEicXVvXHRlLXB3";
/// `zq-basic-pass-33`
const HEADER_PASSWORD_B64: &str = "enEtYmFzaWMtcGFzcy0zMw==";
/// `zq5ab`, five bytes
const SHORT_B64: &str = "enE1YWI=";
/// `zq-recovery-pass-5`
const HANDLER_PASSWORD_B64: &str = "enEtcmVjb3ZlcnktcGFzcy01";

fn plain(base64: &str) -> String {
    decode_base64(base64).unwrap()
}

/// The value of a secret reference, resolved as the adapters resolve theirs.
async fn configured(scrubber: &Scrubber, reference: serde_json::Value, variable: &str) {
    let secret: Secret = serde_json::from_value(reference).unwrap();
    let got = scrubber
        .resolve(Some(&secret), |_| Some(variable.to_owned()))
        .await;
    assert!(matches!(got, Ok(Some(_))));
    // a reference holds where the value is, never the value
    assert!(variable.is_empty() || !format!("{secret:?}").contains(variable));
}

/// What a relay with these secrets holds.
async fn scrubber() -> Scrubber {
    let scrubber = Scrubber::default();
    for password in [
        VALKEY_PASSWORD_B64,
        URL_PASSWORD_B64,
        QUOTED_PASSWORD_B64,
        HEADER_PASSWORD_B64,
        SHORT_B64,
        HANDLER_PASSWORD_B64,
    ] {
        let reference = serde_json::json!({"fromEnv": "V"});
        configured(&scrubber, reference, &plain(password)).await;
    }
    let reference = serde_json::json!({"fromEnvB64": "V"});
    configured(&scrubber, reference, S3_SECRET_B64).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    for password in [BEFORE_ROTATION_B64, AFTER_ROTATION_B64] {
        std::fs::write(file.path(), plain(password)).unwrap();
        let reference = serde_json::json!({"fromFile": file.path()});
        configured(&scrubber, reference, "").await;
    }
    let registry = Registry::new();
    registry.scrub_keys_with(scrubber.clone());
    registry.store(Snapshot::new(vec![FlagSetState::shared(
        "a".to_owned(),
        vec![ApiKey::from(plain(API_KEY_B64))],
        Default::default(),
        "1".to_owned(),
        Arc::new(RuleFailureLog::new(Arc::default())),
    )]));
    scrubber
}

/// A URL with `password` in it, put together so that no line here reads as one.
fn url_with(password: &str) -> String {
    let scheme = "redis://";
    format!("{scheme}u:{password}@h:1/0")
}

/// A panic text and the text the log has for it.
struct Case {
    name: &'static str,
    said: String,
    want: String,
}

fn cases() -> Vec<Case> {
    let header = STANDARD.encode(plain(HEADER_PASSWORD_B64));
    let short = plain(SHORT_B64);
    let case = |name, said: String, want: &str| Case {
        name,
        said,
        want: want.to_owned(),
    };
    vec![
        case(
            "the valkey password",
            format!("login with {} refused", plain(VALKEY_PASSWORD_B64)),
            "login with [redacted] refused",
        ),
        case(
            "an S3 secret key, twice",
            format!("{0}{0} is wrong", plain(S3_SECRET_B64)),
            "[redacted][redacted] is wrong",
        ),
        case(
            "a flag set API key",
            format!("key {} of set a", plain(API_KEY_B64)),
            "key [redacted] of set a",
        ),
        case(
            "a password file before and after a rotation",
            format!(
                "was {} is {}",
                plain(BEFORE_ROTATION_B64),
                plain(AFTER_ROTATION_B64)
            ),
            "was [redacted] is [redacted]",
        ),
        case(
            "percent-encoded in a URL",
            url_with(&plain(URL_PASSWORD_ENCODED_B64)),
            &url_with("[redacted]"),
        ),
        case(
            "as Debug prints it",
            format!("{:?}", plain(QUOTED_PASSWORD_B64)),
            "\"[redacted]\"",
        ),
        case(
            "as it is, with a quote and a backslash",
            format!("is {}", plain(QUOTED_PASSWORD_B64)),
            "is [redacted]",
        ),
        case(
            "in base64",
            format!("header {header} sent"),
            "header [redacted] sent",
        ),
        case(
            "a value under six bytes",
            format!("word {short} stays"),
            &format!("word {short} stays"),
        ),
        case(
            "a text without a secret",
            "index 9 of 3: \"é\" %20 \\n".to_owned(),
            "index 9 of 3: \"é\" %20 \\n",
        ),
    ]
}

/// The message as the line of `format` writes its field `panic`.
fn field(format: LogFormat, message: &str) -> String {
    match format {
        LogFormat::Json => format!("\"panic\":{}", serde_json::to_string(message).unwrap()),
        LogFormat::Text => format!("panic={message:?}"),
    }
}

/// Two logs of the same events: the stock one, and the one the relay builds.
fn two_logs(format: LogFormat, scrubber: &Scrubber) -> (LogBuffer, LogBuffer, DefaultGuard) {
    let (stock, relay) = (LogBuffer::default(), LogBuffer::default());
    let writer = logs::Scrubbing::new(scrubber.clone(), relay.clone());
    let subscriber = tracing_subscriber::registry()
        .with(logs::layer(format, stock.clone()))
        .with(logs::layer(format, writer));
    let guard = tracing::subscriber::set_default(subscriber);
    (stock, relay, guard)
}

/// The lines without their time, which each log reads for itself.
fn untimed(log: &LogBuffer) -> Vec<String> {
    log.text()
        .lines()
        .map(|line| line.split_once('Z').unwrap().1.to_owned())
        .collect()
}

/// The panic of a handler, which the HTTP layer recovers.
async fn panicking_request() {
    let state = AppState {
        registry: Arc::new(Registry::new()),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
        settings: Arc::new(Settings::default()),
    };
    let inner = service_fn(|_request: Request| async {
        if true {
            resume_unwind(Box::new(format!(
                "store refused {}",
                plain(HANDLER_PASSWORD_B64)
            )));
        }
        Ok::<Response, Infallible>(Response::new(Body::empty()))
    });
    let service = MainService::keyed(inner, &state);
    let answer = service.oneshot(Request::new(Body::empty())).await;
    assert!(answer.is_ok_and(|response| response.status().is_server_error()));
}

/// What one log format told: whether the lines without a secret are the stock ones, the counts of the ordinary panic,
/// for each case the lines with the wanted field and all lines, and what the line of the handler holds.
type Told = (
    bool,
    [usize; 5],
    Vec<(&'static str, usize, usize)>,
    (bool, bool),
);

async fn told(format: LogFormat, scrubber: &Scrubber) -> Told {
    let (stock, relay, _guard) = two_logs(format, scrubber);

    tracing::info!(said = "a \"b\" é", count = 2, "an ordinary line");
    let caught = guarded_call("the task of the row", || panic!("an ordinary panic"));
    assert_eq!(caught, None::<()>);
    let unchanged = untimed(&relay) == untimed(&stock);
    let text = relay.text();
    let lines = |needle: &str| text.lines().filter(|line| line.contains(needle)).count();
    let ordinary = [
        lines("ERROR"),
        lines("panic_log.rs:"),
        lines("a background task panicked; it goes on"),
        lines("the task of the row"),
        // the line of the hook and the line of the task
        lines(&field(format, "an ordinary panic")),
    ];

    let mut rows = Vec::new();
    for case in cases() {
        relay.clear();
        let caught = guarded_call("the row", || resume_unwind(Box::new(case.said.clone())));
        assert_eq!(caught, None::<()>, "{}", case.name);
        let caught = guarded_call("the row", || panic!("{}", case.said));
        assert_eq!(caught, None::<()>, "{}", case.name);
        let told = relay.text();
        // the line of the first task, and the lines of the hook and of the task of the second
        let wanted = told
            .lines()
            .filter(|line| line.contains(&field(format, &case.want)))
            .count();
        rows.push((case.name, wanted, told.lines().count()));
    }

    relay.clear();
    panicking_request().await;
    let handler = (
        relay
            .text()
            .contains(&field(format, "store refused [redacted]")),
        relay.text().contains(&plain(HANDLER_PASSWORD_B64)),
    );
    (unchanged, ordinary, rows, handler)
}

#[tokio::test]
async fn a_panic_is_logged_with_its_message_and_no_configured_secret() {
    log_panics();
    let scrubber = scrubber().await;
    let got = [
        told(LogFormat::Json, &scrubber).await,
        told(LogFormat::Text, &scrubber).await,
    ];
    // the hook of the test harness again, so that a row that differs is printed
    drop(std::panic::take_hook());
    let want = || -> Told {
        (
            true,
            [2, 1, 1, 1, 2],
            cases().iter().map(|case| (case.name, 3, 3)).collect(),
            (true, false),
        )
    };
    assert_eq!(got, [want(), want()]);
}
