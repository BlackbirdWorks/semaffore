//! The `observability.tracing` keys: what is accepted, what is refused (Go `validator.observability`).

use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError};

fn read(tracing: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nobservability:\n  tracing:\n{tracing}"
    ))
}

#[rstest]
#[case::every_sampler_key(
    "    otlpEndpoint: \"http://localhost:4318\"\n    sampler: parentbased_traceidratio\n    trustedCaller: true\n",
    None
)]
#[case::a_url_a_name_and_skip_paths(
    "    otlpEndpoint: \"https://collector.example:4318/base\"\n    serviceName: relay\n    skipPaths: [\"/\", \"/internal/*\"]\n",
    None
)]
#[case::a_host_and_port("    otlpEndpoint: \"collector:4317\"\n", None)]
#[case::a_port_with_a_leading_zero(
    "    otlpEndpoint: \"collector:04317\"\n",
    Some("observability.tracing.otlpEndpoint")
)]
#[case::a_port_with_a_sign(
    "    otlpEndpoint: \"collector:+4317\"\n",
    Some("observability.tracing.otlpEndpoint")
)]
#[case::a_host_and_port_with_a_user(
    "    otlpEndpoint: \"user@collector:4317\"\n",
    Some("observability.tracing.otlpEndpoint")
)]
#[case::a_url_with_a_user(
    "    otlpEndpoint: \"http://user@collector:4318\"\n",
    Some("observability.tracing.otlpEndpoint")
)]
#[case::port_zero(
    "    otlpEndpoint: \"http://collector:0\"\n",
    Some("observability.tracing.otlpEndpoint")
)]
#[case::a_skip_path_with_no_slash(
    "    skipPaths: [\"/ok\", \"nope\"]\n",
    Some("observability.tracing.skipPaths[1]")
)]
#[case::a_request_header("    spanAttributes: {requestHeaders: [x-tenant]}\n", None)]
#[case::the_cookie_header(
    "    spanAttributes: {requestHeaders: [x-a, Cookie]}\n",
    Some("observability.tracing.spanAttributes.requestHeaders[1]")
)]
#[case::the_tag_that_a_client_holds(
    "    spanAttributes: {requestHeaders: [x-a, If-None-Match]}\n",
    Some("observability.tracing.spanAttributes.requestHeaders[1]")
)]
#[case::a_header_with_a_wildcard(
    "    spanAttributes: {requestHeaders: [\"x-*\"]}\n",
    Some("observability.tracing.spanAttributes.requestHeaders[0]")
)]
#[case::a_header_that_is_refused(
    "    spanAttributes: {requestHeaders: [X-Internal], refusedHeaders: [x-internal]}\n",
    Some("observability.tracing.spanAttributes.requestHeaders[0]")
)]
#[case::a_refused_header_that_is_no_name(
    "    spanAttributes: {refusedHeaders: [\"a b\"]}\n",
    Some("observability.tracing.spanAttributes.refusedHeaders[0]")
)]
#[case::an_empty_metadata_name(
    "    spanAttributes: {flagMetadata: [team, \"\"]}\n",
    Some("observability.tracing.spanAttributes.flagMetadata[1]")
)]
#[case::an_unknown_sampler("    sampler: jaeger_remote\n", Some("yaml"))]
fn from_yaml_with_tracing_keys_table(#[case] document: &str, #[case] refused: Option<&str>) {
    let result = read(document);
    match refused {
        None => assert!(result.is_ok(), "{result:?}"),
        Some(path) => {
            let error = result.expect_err(document);
            if path != "yaml" {
                assert!(error.to_string().contains(path), "{error}");
            }
        }
    }
}

/// The endpoint can carry user information: `Debug` of the block, and so of the whole document, does not print it.
#[rstest]
fn from_yaml_with_debug_does_not_print_the_endpoint() {
    let document =
        read("    otlpEndpoint: \"http://collector.invalid:4318/marker\"\n").expect("accepted");
    let shown = format!("{document:?}");
    assert!(!shown.contains("marker"), "{shown}");
    assert!(
        shown.contains("otlp_endpoint: Some(\"<redacted>\")"),
        "{shown}"
    );
}
