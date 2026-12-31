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
fn variables_debug(#[case] set: &[&str], #[case] want: &str) {
    let variables = Variables::read(|name| {
        set.contains(&name)
            .then(|| "https://marker.invalid:4318".to_owned())
    });
    assert_eq!(format!("{variables:?}"), want);
}

#[rstest]
#[case::a_name_of_the_list("OTEL_SERVICE_NAME", Some("relay"))]
#[case::a_name_outside_the_list("OTEL_NOT_A_NAME", None)]
fn read(#[case] name: &str, #[case] want: Option<&str>) {
    let variables = Variables::read(|_| Some("relay".to_owned()));
    assert_eq!(variables.get(name), want);
}

#[rstest]
#[case::a_value(Some("relay"), Some("relay"))]
#[case::set_and_empty(Some(""), None)]
#[case::not_set(None, None)]
fn get(#[case] value: Option<&str>, #[case] want: Option<&str>) {
    let variables = Variables::read(|name| {
        value
            .filter(|_| name == "OTEL_SERVICE_NAME")
            .map(str::to_owned)
    });
    assert_eq!(variables.get("OTEL_SERVICE_NAME"), want);
}
