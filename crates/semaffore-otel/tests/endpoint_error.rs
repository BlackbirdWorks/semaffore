//! A refused endpoint is never quoted in the error: it can carry a user name, a password or a token.
#![cfg(test)]

use semaffore_otel::{OtelTracer, RuntimeMetrics, Settings};

fn settings(endpoint: &str) -> Settings {
    Settings {
        endpoint: Some(endpoint.to_owned()),
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: semaffore_otel::Variables::default(),
    }
}

#[test]
fn an_unusable_endpoint_is_not_quoted() {
    let rows = [
        "http://probe-user:probe-pass@bad host/x?token=probe-token",
        "http://[bad/x?token=probe-token",
    ];
    for endpoint in rows {
        let traces = OtelTracer::otlp(&settings(endpoint)).err();
        let handle = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let metrics = RuntimeMetrics::otlp(&settings(endpoint), handle.handle()).err();
        for text in [traces, metrics]
            .into_iter()
            .flatten()
            .map(|e| e.to_string())
        {
            for word in ["probe-user", "probe-pass", "probe-token", "bad host"] {
                assert!(!text.contains(word), "{endpoint}: {text}");
            }
        }
    }
}

/// semaphore accepts `host:port` at load and its HTTP exporter falls back to the default endpoint; the build here does
/// not fail (the value is not a URL the exporter could parse).
#[test]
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
#[test]
fn debug_of_the_settings_does_not_print_the_endpoint() {
    let shown = format!("{:?}", settings("http://collector.invalid:4318/marker"));
    assert!(!shown.contains("marker"), "{shown}");
    assert!(shown.contains("endpoint: Some(\"<redacted>\")"), "{shown}");
}
