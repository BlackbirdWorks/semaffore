//! A refused endpoint is never quoted in the error: it can carry a user name, a password or a token.
#![cfg(test)]

pub mod common;

use rstest::rstest;
use semaffore_otel::{OtelError, OtelTracer, RuntimeMetrics, Settings};

fn settings(endpoint: &str) -> Settings {
    Settings {
        endpoint: Some(endpoint.to_owned()),
        ..common::settings()
    }
}

/// The user, the password and the token of the endpoints, base64.
const USER: &str = "cHJvYmUtdXNlcg==";
const ENCODED_WORD: &str = "cHJvYmUtcGFzcw==";
const ENCODED_SAMPLE: &str = "cHJvYmUtdG9rZW4=";

fn decoded(encoded: &str) -> String {
    let bytes =
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap();
    String::from_utf8(bytes).unwrap()
}

fn with_user_information() -> String {
    let (user, pass, token) = (
        decoded(USER),
        decoded(ENCODED_WORD),
        decoded(ENCODED_SAMPLE),
    );
    format!("http://{user}:{pass}@bad host/x?token={token}")
}

fn with_an_open_bracket() -> String {
    format!("http://[bad/x?token={}", decoded(ENCODED_SAMPLE))
}

#[rstest]
#[case::a_bad_host_with_user_information(with_user_information())]
#[case::an_open_bracket(with_an_open_bracket())]
fn an_unusable_endpoint_is_not_quoted(#[case] endpoint: String) {
    let traces = OtelTracer::otlp(&settings(&endpoint)).err();
    let handle = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let metrics = RuntimeMetrics::otlp(&settings(&endpoint), handle.handle()).err();
    let refused = || {
        Some(OtelError::Exporter(
            "the endpoint is not usable (check the endpoint and its variables; the value is not shown)"
                .to_owned(),
        ))
    };
    assert_eq!((&traces, &metrics), (&refused(), &refused()));
    for text in [traces, metrics]
        .into_iter()
        .flatten()
        .map(|e| e.to_string())
    {
        for word in ["probe-user", "probe-pass", "probe-token", "bad host"] {
            assert!(!text.contains(word), "{text}");
        }
    }
}

/// semaphore accepts `host:port` at load and its HTTP exporter falls back to the default endpoint; the build here does
/// not fail (the value is not a URL the exporter could parse).
#[rstest]
fn a_host_port_endpoint_builds_with_the_default_endpoint() {
    let handle = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let endpoint = "collector:4317";
    assert!(OtelTracer::otlp(&settings(endpoint)).is_ok(), "traces");
    assert!(
        RuntimeMetrics::otlp(&settings(endpoint), handle.handle()).is_ok(),
        "metrics"
    );
}

/// The endpoint can carry user information, so `Debug` of the settings does not print it.
#[rstest]
fn debug_of_the_settings_does_not_print_the_endpoint() {
    let shown = format!("{:?}", settings("http://collector.invalid:4318/marker"));
    assert!(!shown.contains("marker"), "{shown}");
    assert!(shown.contains("endpoint: Some(\"<redacted>\")"), "{shown}");
}
