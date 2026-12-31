//! `app::log_filter`: which targets log at which level.

use rstest::rstest;
use semaffore::app;
use tracing::Level;

#[rstest]
#[case::a_crate_of_the_relay_logs_at_the_level(Level::DEBUG, "semaffore_core", Level::DEBUG, true)]
#[case::a_crate_of_the_relay_logs_nothing_below_it(
    Level::WARN,
    "semaffore_core",
    Level::INFO,
    false
)]
#[case::the_usage_crate_logs_at_the_level(Level::DEBUG, "semaffore_usage", Level::DEBUG, true)]
#[case::the_segments_crate_logs_at_the_level(
    Level::DEBUG,
    "semaffore_segments",
    Level::DEBUG,
    true
)]
#[case::the_loader_crate_logs_at_the_level(Level::DEBUG, "semaffore_loader", Level::DEBUG, true)]
#[case::a_client_library_is_held_at_warn(Level::DEBUG, "hyper", Level::INFO, false)]
#[case::a_client_library_still_warns(Level::DEBUG, "hyper", Level::WARN, true)]
#[case::a_client_library_follows_a_stricter_level(Level::ERROR, "hyper", Level::WARN, false)]
#[case::the_aws_sdk_does_not_warn(Level::TRACE, "aws_config", Level::WARN, false)]
#[case::the_aws_sdk_tells_its_errors(Level::TRACE, "aws_config", Level::ERROR, true)]
#[case::the_exporter_library_does_not_warn(Level::TRACE, "opentelemetry-otlp", Level::WARN, false)]
#[case::the_exporter_library_tells_its_errors(
    Level::TRACE,
    "opentelemetry-otlp",
    Level::ERROR,
    true
)]
fn log_filter(
    #[case] level: Level,
    #[case] target: &str,
    #[case] event: Level,
    #[case] want: bool,
) {
    assert_eq!(app::log_filter(level).would_enable(target, &event), want);
}
