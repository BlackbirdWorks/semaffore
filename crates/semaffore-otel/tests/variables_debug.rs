//! `Variables` holds collector URLs that can carry credentials: its `Debug` shows names only.

#![cfg(test)]

use semaffore_otel::Variables;

#[test]
fn debug_shows_the_names_and_never_a_value() {
    let variables = Variables::read(|name| {
        (name == "OTEL_EXPORTER_OTLP_ENDPOINT").then(|| "https://marker.invalid:4318".to_owned())
    });
    assert_eq!(
        format!("{variables:?}"),
        r#"{"OTEL_EXPORTER_OTLP_ENDPOINT"}"#
    );
}
