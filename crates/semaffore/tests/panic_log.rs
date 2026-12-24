//! The panic hook of the relay, which is process-wide: the one row of this binary.
#![cfg(test)]

use semaffore::app::log_panics;
use semaffore_testhelpers::capture_logs;

/// Stands for request or file content that a panic text could hold.
const MARKER: &str = "marker-in-the-panic-text";

#[test]
fn a_panic_is_one_line_with_its_location_and_without_its_text() {
    let log = capture_logs();
    log_panics();
    let caught = std::panic::catch_unwind(|| panic!("{MARKER}"));
    assert!(caught.is_err());
    assert_eq!(
        (
            log.lines_with("ERROR"),
            log.lines_with("panic_log.rs:"),
            log.lines_with(MARKER)
        ),
        (1, 1, 0)
    );
}
