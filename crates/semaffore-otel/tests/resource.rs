//! Tests for OpenTelemetry resource construction, detector attributes, precedence, and privacy.
#![cfg(test)]

use base64::Engine;
use opentelemetry::Key;
use rstest::rstest;
use semaffore_otel::{Variables, build_resource, parse_resource_attributes};

fn decode(text: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn attr(res: &opentelemetry_sdk::Resource, key: &str) -> Option<String> {
    res.get(&Key::new(key.to_owned()))
        .map(|value| value.to_string())
}

#[rstest]
#[case::empty_input("", &[])]
#[case::percent_encoded_value_and_trimmed_spaces(
    "team=core%20api, region = eu , empty_key",
    &[("team", "core api"), ("region", "eu")]
)]
#[case::missing_key_skipped("=val,env=prod", &[("env", "prod")])]
fn parse_resource_attributes_decodes_and_skips_empty_keys(
    #[case] raw: &str,
    #[case] want: &[(&str, &str)],
) {
    let want: Vec<(String, String)> = want
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    assert_eq!(parse_resource_attributes(raw), want);
}

#[rstest]
#[case::defaults_when_nothing_is_set(None, &[], "semaffore", &[])]
#[case::otel_resource_attributes_sets_service_name_and_percent_decoded_attrs(
    None,
    &[("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs,team=a%20b,region=eu")],
    "from-attrs",
    &[("team", "a b"), ("region", "eu")]
)]
#[case::otel_service_name_overrides_otel_resource_attributes(
    None,
    &[
        ("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs,env=qa"),
        ("OTEL_SERVICE_NAME", "from-service-var"),
    ],
    "from-service-var",
    &[("env", "qa")]
)]
#[case::bootstrap_service_name_wins_over_otel_service_name(
    Some("from-bootstrap"),
    &[
        ("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs,region=us"),
        ("OTEL_SERVICE_NAME", "from-service-var"),
    ],
    "from-bootstrap",
    &[("region", "us")]
)]
fn resource_attributes_and_precedence(
    #[case] bootstrap: Option<&str>,
    #[case] env: &[(&str, &str)],
    #[case] service: &str,
    #[case] extra: &[(&str, &str)],
) {
    let res = build_resource(bootstrap, "9.8.7", &vars(env));
    let fixed = [
        ("service.name", service),
        ("service.version", "9.8.7"),
        ("telemetry.sdk.name", "opentelemetry"),
        ("telemetry.sdk.language", "rust"),
        ("process.runtime.name", "rustc"),
    ];
    for (key, value) in fixed.iter().chain(extra) {
        assert_eq!(attr(&res, key).as_deref(), Some(*value), "{key}");
    }
    for key in ["os.type", "process.pid", "process.executable.name"] {
        assert!(attr(&res, key).is_some(), "{key}");
    }
}

#[rstest]
#[case::headers_only(Some("relay"), false)]
#[case::headers_and_endpoint_token(None, true)]
fn resource_attributes_never_expose_command_args_or_secrets(
    #[case] service: Option<&str>,
    #[case] include_endpoint: bool,
) {
    let secret_header = decode("c2VjcmV0LWhlYWRlci12YWx1ZQ==");
    let secret_endpoint = decode("c2VjcmV0LWVuZHBvaW50LXRva2Vu");
    let header_pair = format!("x-api-key={secret_header}");
    let endpoint_url = format!("https://collector.invalid:4318?token={secret_endpoint}");
    let mut pairs = vec![("OTEL_EXPORTER_OTLP_HEADERS", header_pair.as_str())];
    if include_endpoint {
        pairs.push(("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint_url.as_str()));
    }
    let variables = vars(&pairs);
    let res = build_resource(service, "1.0.0", &variables);
    assert_eq!(attr(&res, "process.command_args"), None);
    assert_eq!(attr(&res, "process.command_line"), None);
    let shown: String = res
        .iter()
        .map(|(key, value)| format!("{key}={value}\n"))
        .chain([format!("{variables:?}")])
        .collect();
    assert!(!shown.contains(&secret_header), "a header leaks");
    assert!(!shown.contains(&secret_endpoint), "the endpoint leaks");
}
