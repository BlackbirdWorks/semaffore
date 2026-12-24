//! The panic hook of the relay, which is process-wide: the one row of this binary.
#![cfg(test)]

use base64::Engine as _;
use semaffore::app::log_panics;
use semaffore_core::guard::guarded_call;
use semaffore_testhelpers::capture_logs;

/// `marker-in-the-panic-text`: stands for request or file content that a panic text could hold.
const MARKER_B64: &str = "bWFya2VyLWluLXRoZS1wYW5pYy10ZXh0";

#[test]
fn a_panic_in_a_task_is_logged_with_its_location_and_name_and_without_its_text() {
    let log = capture_logs();
    log_panics();
    let marker = base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .unwrap();
    let marker = String::from_utf8(marker).unwrap();
    let caught = guarded_call("the task of the row", || panic!("{marker}"));
    assert_eq!(caught, None::<()>);
    assert_eq!(
        (
            log.lines_with("ERROR"),
            log.lines_with("panic_log.rs:"),
            log.lines_with("a background task panicked; it goes on"),
            log.lines_with("the task of the row"),
            log.lines_with(&marker)
        ),
        (2, 1, 1, 1, 0)
    );
}
