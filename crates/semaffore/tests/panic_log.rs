//! The panic hook of the relay, which is process-wide: the one row of this binary.
#![cfg(test)]

use base64::Engine as _;
use semaffore::app::log_panics;
use semaffore_config::Secret;
use semaffore_core::{decode_base64, guarded_call, resolve_secret_with};
use semaffore_testhelpers::capture_logs;

/// `marker-in-the-panic-text`
const MARKER_B64: &str = "bWFya2VyLWluLXRoZS1wYW5pYy10ZXh0";
/// `zq-hook-pass-44`
const PASSWORD_B64: &str = "enEtaG9vay1wYXNzLTQ0";

#[tokio::test]
async fn a_panic_in_a_task_is_logged_with_its_location_name_and_message() {
    let log = capture_logs();
    log_panics();
    let marker = base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .unwrap();
    let marker = String::from_utf8(marker).unwrap();
    let password = decode_base64(PASSWORD_B64).unwrap();
    let secret: Secret = serde_json::from_value(serde_json::json!({"fromEnv": "V"})).unwrap();
    let got = resolve_secret_with(Some(&secret), |_| Some(password.clone())).await;
    assert!(matches!(got, Ok(Some(_))));
    // a reference holds where the value is, never the value
    assert!(!format!("{secret:?}").contains(&password));
    let caught = guarded_call("the task of the row", || panic!("{marker} {password}"));
    assert_eq!(caught, None::<()>);
    assert_eq!(
        (
            log.lines_with("ERROR"),
            log.lines_with("panic_log.rs:"),
            log.lines_with("a background task panicked; it goes on"),
            log.lines_with("the task of the row"),
            // the line of the hook and the line of the task
            log.lines_with(&format!("{marker} [redacted]")),
            log.lines_with(&password)
        ),
        (2, 1, 1, 1, 2, 0)
    );
}
