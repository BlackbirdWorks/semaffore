//! `Variables` holds collector URLs that can carry credentials: its `Debug` shows names only.

#![cfg(test)]

use rstest::rstest;
use semaffore_otel::Variables;

#[rstest]
#[case::no_variable_is_set(&[], "{}")]
#[case::an_endpoint(
    &["OTEL_EXPORTER_OTLP_ENDPOINT"],
    r#"{"OTEL_EXPORTER_OTLP_ENDPOINT"}"#
)]
#[case::two_endpoints(
    &["OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
    r#"{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"}"#
)]
#[case::a_certificate_path(
    &["OTEL_EXPORTER_OTLP_CERTIFICATE"],
    r#"{"OTEL_EXPORTER_OTLP_CERTIFICATE"}"#
)]
fn debug_shows_the_names_and_never_a_value(#[case] set: &[&str], #[case] want: &str) {
    let variables = Variables::read(|name| {
        set.contains(&name)
            .then(|| "https://marker.invalid:4318".to_owned())
    });
    assert_eq!(format!("{variables:?}"), want);
}
