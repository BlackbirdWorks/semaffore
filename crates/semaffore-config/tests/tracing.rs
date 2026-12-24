//! The `observability.tracing` keys: what is accepted, what is refused (Go `validator.observability`).

use semaffore_config::{Bootstrap, ConfigError};

fn read(tracing: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nobservability:\n  tracing:\n{tracing}"
    ))
}

#[test]
fn tracing_keys_table() {
    let rows = [
        (
            "    otlpEndpoint: \"http://localhost:4318\"\n    sampler: parentbased_traceidratio\n    trustedCaller: true\n",
            None,
        ),
        (
            "    otlpEndpoint: \"https://collector.example:4318/base\"\n    serviceName: relay\n    skipPaths: [\"/\", \"/internal/*\"]\n",
            None,
        ),
        ("    otlpEndpoint: \"collector:4317\"\n", None),
        (
            "    otlpEndpoint: \"collector:04317\"\n",
            Some("observability.tracing.otlpEndpoint"),
        ),
        (
            "    otlpEndpoint: \"collector:+4317\"\n",
            Some("observability.tracing.otlpEndpoint"),
        ),
        (
            "    otlpEndpoint: \"user@collector:4317\"\n",
            Some("observability.tracing.otlpEndpoint"),
        ),
        (
            "    otlpEndpoint: \"http://user@collector:4318\"\n",
            Some("observability.tracing.otlpEndpoint"),
        ),
        (
            "    otlpEndpoint: \"http://collector:0\"\n",
            Some("observability.tracing.otlpEndpoint"),
        ),
        (
            "    skipPaths: [\"/ok\", \"nope\"]\n",
            Some("observability.tracing.skipPaths[1]"),
        ),
        ("    spanAttributes: {requestHeaders: [x-tenant]}\n", None),
        (
            "    spanAttributes: {requestHeaders: [x-a, Cookie]}\n",
            Some("observability.tracing.spanAttributes.requestHeaders[1]"),
        ),
        (
            "    spanAttributes: {requestHeaders: [\"x-*\"]}\n",
            Some("observability.tracing.spanAttributes.requestHeaders[0]"),
        ),
        (
            "    spanAttributes: {requestHeaders: [X-Internal], refusedHeaders: [x-internal]}\n",
            Some("observability.tracing.spanAttributes.requestHeaders[0]"),
        ),
        (
            "    spanAttributes: {refusedHeaders: [\"a b\"]}\n",
            Some("observability.tracing.spanAttributes.refusedHeaders[0]"),
        ),
        (
            "    spanAttributes: {flagMetadata: [team, \"\"]}\n",
            Some("observability.tracing.spanAttributes.flagMetadata[1]"),
        ),
        ("    sampler: jaeger_remote\n", Some("yaml")),
    ];
    for (document, refused) in rows {
        let result = read(document);
        match refused {
            None => assert!(result.is_ok(), "{document}"),
            Some(path) => {
                let error = result.expect_err(document);
                if path != "yaml" {
                    assert!(error.to_string().contains(path), "{document}: {error}");
                }
            }
        }
    }
}

/// The endpoint can carry user information: `Debug` of the block, and so of the whole document, does not print it.
#[test]
fn debug_does_not_print_the_endpoint() {
    let document =
        read("    otlpEndpoint: \"http://collector.invalid:4318/marker\"\n").expect("accepted");
    let shown = format!("{document:?}");
    assert!(!shown.contains("marker"), "{shown}");
    assert!(
        shown.contains("otlp_endpoint: Some(\"<redacted>\")"),
        "{shown}"
    );
}
