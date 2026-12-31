//! The export timeout follows `OTEL_EXPORTER_OTLP_TIMEOUT` and the variable of the signal, as the Go exporters read them.
#![cfg(test)]

use std::time::Duration;

use rstest::rstest;
use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, export_timeout};

#[rstest]
#[case::none_set(None, None, DEFAULT_EXPORT_TIMEOUT)]
#[case::the_general_one(None, Some("2500"), Duration::from_millis(2500))]
#[case::the_signal_wins(Some("300"), Some("2500"), Duration::from_millis(300))]
#[case::unreadable_signal_value_falls_to_the_general_one(
    Some("3s"),
    Some("2500"),
    Duration::from_millis(2500)
)]
#[case::nothing_readable_is_the_default(Some("abc"), Some("-5"), DEFAULT_EXPORT_TIMEOUT)]
#[case::zero_is_ignored(Some("0"), None, DEFAULT_EXPORT_TIMEOUT)]
fn the_export_timeout_is_resolved_as_the_standard_variables_say(
    #[case] signal: Option<&str>,
    #[case] general: Option<&str>,
    #[case] want: Duration,
) {
    assert_eq!(export_timeout(signal, general), want);
}
