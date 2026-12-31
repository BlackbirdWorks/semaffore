//! Telemetry settings never stop the relay: a bad CA file or exporter is one `error` line and the relay serves without
//! telemetry, and a setting that is not supported is named in one `warn` line, never with a value that can be a secret.
//!
//! Each row starts the relay on a taken port: the start reaches the listener, which fails, so the row needs no signal.
#![cfg(test)]

use std::net::TcpListener;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore::app::{RunError, run_with};
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::capture_logs;

/// A credential-looking value, kept base64 as the repository rules ask.
const ENCODED_SAMPLE: &str = "Y29sbGVjdG9yLXRva2Vu";

fn token() -> String {
    String::from_utf8(STANDARD.decode(ENCODED_SAMPLE).unwrap()).unwrap()
}

/// Start the relay with these variables and give what it told.
async fn started(dir: &Path, tracing: &str, env: &[(&str, String)]) -> String {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = taken.local_addr().unwrap();
    let config = dir.join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nobservability:\n  tracing: {tracing}\nserver:\n  listeners:\n    - {{name: api, address: \"{busy}\"}}\n",
            dir.display()
        ),
    )
    .unwrap();
    let variables = Variables::read(|variable| {
        env.iter()
            .find(|(key, _)| *key == variable)
            .map(|(_, value)| value.clone())
    });
    let logs = capture_logs();
    let result = Box::pin(run_with(
        &config,
        &Overrides::default(),
        &variables,
        std::sync::Arc::new(|_: &str| None),
    ))
    .await;
    assert!(
        matches!(result, Err(RunError::Listen { role: "main", .. })),
        "the relay did not reach its listener: {result:?}"
    );
    logs.text()
}

fn workspace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    // reqwest with rustls parses PEM inside ClientBuilder::build and ignores input without a certificate block.
    std::fs::write(
        dir.path().join("bad.pem"),
        "-----BEGIN CERTIFICATE-----\nnot-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    dir
}

/// The tracing block of the rows whose exporter can be built.
const ENDPOINT: &str = "{otlpEndpoint: \"http://127.0.0.1:1\"}";

/// The relay's own lines of a level.
fn lines<'a>(logs: &'a str, level: &str) -> Vec<&'a str> {
    logs.lines()
        .filter(|line| line.contains(&format!(" {level} semaffore")))
        .collect()
}

#[rstest]
#[case::missing_certificate_file(
    ENDPOINT,
    Some("missing.pem"),
    "OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read"
)]
#[case::malformed_pem_certificate(ENDPOINT, Some("bad.pem"), "building the HTTP client failed")]
#[case::endpoint_that_is_no_url("{}", None, "the endpoint is not usable")]
#[tokio::test]
async fn an_exporter_that_cannot_be_built_is_one_error_and_the_relay_serves(
    #[case] tracing: &str,
    #[case] certificate: Option<&str>,
    #[case] cause: &str,
) {
    let dir = workspace();
    let env = certificate.map_or_else(
        || {
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://user:{}@bad host", token()),
            )
        },
        |file| {
            (
                "OTEL_EXPORTER_OTLP_CERTIFICATE",
                dir.path().join(file).display().to_string(),
            )
        },
    );

    let logs = started(dir.path(), tracing, &[env]).await;

    let errors = lines(&logs, "ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains(cause), "{errors:?}");
    assert!(errors[0].contains("traces and metrics"), "{errors:?}");
    assert_eq!(
        logs.lines()
            .filter(|line| line.contains("OpenTelemetry enabled=false"))
            .count(),
        1,
        "the start line says telemetry is off: {logs}"
    );
    for secret in [token(), "bad host".to_owned(), "not-base64".to_owned()] {
        assert!(!logs.contains(&secret), "{logs}");
    }
}

/// One row of [`a_setting_that_is_not_supported_is_named_once`].
struct Unsupported {
    variable: &'static str,
    value: String,
    /// What stands in the line after the name of the variable: the value, for a protocol or exporter kind.
    told: Option<&'static str>,
    /// The sampler that reads the variable, set beside it.
    sampler: Option<&'static str>,
}

fn row(variable: &'static str, value: String, told: Option<&'static str>) -> Unsupported {
    Unsupported {
        variable,
        value,
        told,
        sampler: None,
    }
}

/// A setting that is named without its value.
fn plain(variable: &'static str, value: &str) -> Unsupported {
    row(variable, value.to_owned(), None)
}

/// A protocol or exporter kind, which is named with its value.
fn kind(variable: &'static str, value: &'static str) -> Unsupported {
    row(variable, value.to_owned(), Some(value))
}

/// A token alone, with nothing that marks it as one.
fn bare(variable: &'static str) -> Unsupported {
    row(variable, token(), Some("not a known value"))
}

/// A secret pasted into a kind, as part of an address.
fn pasted(variable: &'static str) -> Unsupported {
    let value = format!("https://user:{}@collector", token());
    row(variable, value, Some("not a known value"))
}

/// An argument that `sampler` cannot use as its ratio.
fn ratio(sampler: &'static str, value: String) -> Unsupported {
    Unsupported {
        sampler: Some(sampler),
        ..row("OTEL_TRACES_SAMPLER_ARG", value, None)
    }
}

#[rstest]
#[case::protocol_grpc(kind("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"))]
#[case::traces_protocol_json(kind("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/json"))]
#[case::metrics_protocol_grpc(kind("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc"))]
#[case::traces_exporter_console(kind("OTEL_TRACES_EXPORTER", "console"))]
#[case::metrics_exporter_prometheus(kind("OTEL_METRICS_EXPORTER", "prometheus"))]
#[case::a_secret_pasted_into_the_protocol(pasted("OTEL_EXPORTER_OTLP_PROTOCOL"))]
#[case::a_token_as_the_protocol(bare("OTEL_EXPORTER_OTLP_PROTOCOL"))]
#[case::a_token_as_the_traces_protocol(bare("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"))]
#[case::a_token_as_the_metrics_protocol(bare("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"))]
#[case::a_token_as_the_traces_exporter(bare("OTEL_TRACES_EXPORTER"))]
#[case::a_token_as_the_metrics_exporter(bare("OTEL_METRICS_EXPORTER"))]
#[case::traces_certificate(plain("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", &token()))]
#[case::metrics_certificate(plain("OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", &token()))]
#[case::client_certificate(plain("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", &token()))]
#[case::traces_client_certificate(plain("OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE", &token()))]
#[case::metrics_client_certificate(plain("OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE", &token()))]
#[case::client_key(plain("OTEL_EXPORTER_OTLP_CLIENT_KEY", &token()))]
#[case::traces_client_key(plain("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY", &token()))]
#[case::metrics_client_key(plain("OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY", &token()))]
#[case::insecure(plain("OTEL_EXPORTER_OTLP_INSECURE", "true"))]
#[case::traces_insecure(plain("OTEL_EXPORTER_OTLP_TRACES_INSECURE", "true"))]
#[case::metrics_insecure(plain("OTEL_EXPORTER_OTLP_METRICS_INSECURE", "true"))]
#[case::compression(plain("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip"))]
#[case::traces_compression(plain("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "gzip"))]
#[case::metrics_compression(plain("OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "gzip"))]
#[case::metrics_producers(plain("OTEL_METRICS_PRODUCERS", "prometheus"))]
#[case::sampler_jaeger_remote(plain("OTEL_TRACES_SAMPLER", "jaeger_remote"))]
#[case::propagator_jaeger(plain("OTEL_PROPAGATORS", "tracecontext,jaeger"))]
#[case::a_ratio_that_is_no_number(ratio("traceidratio", "abc".to_owned()))]
#[case::a_ratio_above_1(ratio("parentbased_traceidratio", "1.5".to_owned()))]
#[case::a_token_as_the_ratio(ratio("traceidratio", token()))]
#[tokio::test]
async fn a_setting_that_is_not_supported_is_named_once(#[case] case: Unsupported) {
    let dir = workspace();
    let mut env = vec![(case.variable, case.value.clone())];
    env.extend(
        case.sampler
            .map(|name| ("OTEL_TRACES_SAMPLER", name.to_owned())),
    );

    let logs = started(dir.path(), ENDPOINT, &env).await;

    let got: Vec<&str> = lines(&logs, "WARN")
        .into_iter()
        .filter_map(|line| line.split_once("unsupported ").map(|(_, rest)| rest))
        .collect();
    let want = match case.told {
        Some(told) => format!(
            "OpenTelemetry setting variable=\"{}\" value=\"{told}\"",
            case.variable
        ),
        None => format!("OpenTelemetry setting variable=\"{}\"", case.variable),
    };
    assert_eq!(got, [want], "{logs}");
    assert!(!logs.contains(&token()), "{logs}");
}

#[rstest]
#[tokio::test]
async fn supported_settings_are_not_named() {
    let dir = workspace();
    let env = [
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf".to_owned()),
        ("OTEL_TRACES_EXPORTER", "otlp".to_owned()),
        ("OTEL_METRICS_EXPORTER", "none".to_owned()),
        ("OTEL_EXPORTER_OTLP_COMPRESSION", "none".to_owned()),
        ("OTEL_EXPORTER_OTLP_INSECURE", "false".to_owned()),
        ("OTEL_TRACES_SAMPLER", "always_off".to_owned()),
        // this sampler has no ratio, so nothing reads the argument
        ("OTEL_TRACES_SAMPLER_ARG", "abc".to_owned()),
        ("OTEL_PROPAGATORS", "b3, baggage".to_owned()),
    ];
    let logs = started(dir.path(), ENDPOINT, &env).await;
    assert!(!logs.contains("unsupported "), "{logs}");
}

/// The sampler variables are told in the start line, so only known words and numbers are written there.
#[rstest]
#[case::a_token_as_the_sampler(None, "traces.sampler_configured=\"not a known value\"")]
#[case::a_token_as_the_ratio(
    Some("traceidratio"),
    "traces.sampler_configured=\"traceidratio(not a known value)\""
)]
#[tokio::test]
async fn a_sampler_setting_is_never_told_as_it_is_written(
    #[case] sampler: Option<&str>,
    #[case] told: &str,
) {
    let env = sampler.map_or_else(
        || vec![("OTEL_TRACES_SAMPLER", token())],
        |sampler| {
            vec![
                ("OTEL_TRACES_SAMPLER", sampler.to_owned()),
                ("OTEL_TRACES_SAMPLER_ARG", token()),
            ]
        },
    );
    let dir = workspace();

    let logs = started(dir.path(), ENDPOINT, &env).await;

    assert!(logs.contains(told), "{logs}");
    assert!(!logs.contains(&token()), "{logs}");
}
