//! Telemetry settings never stop the relay: a bad CA file or exporter is one `error` line and the relay serves without
//! telemetry, and a setting that is not supported is named in one `warn` line, never with a value that can be a secret.
//!
//! Each row starts the relay on a taken port: the start reaches the listener, which fails, so the row needs no signal.
#![cfg(test)]

use std::net::TcpListener;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use semaffore::app::{RunError, run_with};
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::capture_logs;

/// A credential-looking value, kept base64 as the repository rules ask.
const TOKEN_BASE64: &str = "Y29sbGVjdG9yLXRva2Vu";

fn token() -> String {
    String::from_utf8(STANDARD.decode(TOKEN_BASE64).unwrap()).unwrap()
}

/// Start the relay with these variables and give what it told.
async fn started(name: &str, dir: &Path, tracing: &str, env: &[(&str, String)]) -> String {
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
        "{name}: the relay did not reach its listener: {result:?}"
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

/// The relay's own lines of a level.
fn lines<'a>(logs: &'a str, level: &str) -> Vec<&'a str> {
    logs.lines()
        .filter(|line| line.contains(&format!(" {level} semaffore")))
        .collect()
}

#[tokio::test]
async fn an_exporter_that_cannot_be_built_is_one_error_and_the_relay_serves() {
    struct Case {
        name: &'static str,
        tracing: &'static str,
        env: Vec<(&'static str, String)>,
        cause: &'static str,
    }
    let dir = workspace();
    let file_endpoint = "{otlpEndpoint: \"http://127.0.0.1:1\"}";
    let certificate = |file: &str| {
        vec![(
            "OTEL_EXPORTER_OTLP_CERTIFICATE",
            dir.path().join(file).display().to_string(),
        )]
    };
    let cases = [
        Case {
            name: "missing certificate file",
            tracing: file_endpoint,
            env: certificate("missing.pem"),
            cause: "OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read",
        },
        Case {
            name: "malformed PEM certificate",
            tracing: file_endpoint,
            env: certificate("bad.pem"),
            cause: "building the HTTP client failed",
        },
        Case {
            name: "endpoint that is no URL",
            tracing: "{}",
            env: vec![(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://user:{}@bad host", token()),
            )],
            cause: "the endpoint is not usable",
        },
    ];

    for case in cases {
        let logs = started(case.name, dir.path(), case.tracing, &case.env).await;
        let errors = lines(&logs, "ERROR");
        assert_eq!(errors.len(), 1, "{}: {errors:?}", case.name);
        assert!(errors[0].contains(case.cause), "{}: {errors:?}", case.name);
        assert!(
            errors[0].contains("traces and metrics"),
            "{}: {errors:?}",
            case.name
        );
        assert_eq!(
            logs.lines()
                .filter(|line| line.contains("OpenTelemetry enabled=false"))
                .count(),
            1,
            "{}: the start line says telemetry is off: {logs}",
            case.name
        );
        for secret in [token(), "bad host".to_owned(), "not-base64".to_owned()] {
            assert!(!logs.contains(&secret), "{}: {logs}", case.name);
        }
    }
}

/// One row of [`a_setting_that_is_not_supported_is_named_once`].
struct UnsupportedCase {
    name: &'static str,
    variable: &'static str,
    value: String,
    /// What stands in the line after the name of the variable: the value, for a protocol or exporter kind.
    told: Option<&'static str>,
    /// The sampler that reads the variable, set beside it.
    sampler: Option<&'static str>,
}

fn unsupported_cases(secret: &str) -> Vec<UnsupportedCase> {
    let plain = |variable: &'static str, value: &str| UnsupportedCase {
        name: variable,
        variable,
        value: value.to_owned(),
        told: None,
        sampler: None,
    };
    let kind = |variable: &'static str, value: &'static str| UnsupportedCase {
        name: variable,
        variable,
        value: value.to_owned(),
        told: Some(value),
        sampler: None,
    };
    // a token alone, with nothing that marks it as one
    let bare = |variable: &'static str| UnsupportedCase {
        name: variable,
        variable,
        value: token(),
        told: Some("not a known value"),
        sampler: None,
    };
    let ratio = |name: &'static str, sampler: &'static str, value: String| UnsupportedCase {
        name,
        variable: "OTEL_TRACES_SAMPLER_ARG",
        value,
        told: None,
        sampler: Some(sampler),
    };
    vec![
        kind("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
        kind("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/json"),
        kind("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc"),
        kind("OTEL_TRACES_EXPORTER", "console"),
        kind("OTEL_METRICS_EXPORTER", "prometheus"),
        UnsupportedCase {
            name: "a secret pasted into the protocol",
            variable: "OTEL_EXPORTER_OTLP_PROTOCOL",
            value: format!("https://user:{secret}@collector"),
            told: Some("not a known value"),
            sampler: None,
        },
        bare("OTEL_EXPORTER_OTLP_PROTOCOL"),
        bare("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"),
        bare("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"),
        bare("OTEL_TRACES_EXPORTER"),
        bare("OTEL_METRICS_EXPORTER"),
        plain("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", secret),
        plain("OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", secret),
        plain("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", secret),
        plain("OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE", secret),
        plain("OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE", secret),
        plain("OTEL_EXPORTER_OTLP_CLIENT_KEY", secret),
        plain("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY", secret),
        plain("OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY", secret),
        plain("OTEL_EXPORTER_OTLP_INSECURE", "true"),
        plain("OTEL_EXPORTER_OTLP_TRACES_INSECURE", "true"),
        plain("OTEL_EXPORTER_OTLP_METRICS_INSECURE", "true"),
        plain("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip"),
        plain("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "gzip"),
        plain("OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "gzip"),
        plain("OTEL_METRICS_PRODUCERS", "prometheus"),
        plain("OTEL_TRACES_SAMPLER", "jaeger_remote"),
        plain("OTEL_PROPAGATORS", "tracecontext,jaeger"),
        ratio(
            "a ratio that is no number",
            "traceidratio",
            "abc".to_owned(),
        ),
        ratio(
            "a ratio above 1",
            "parentbased_traceidratio",
            "1.5".to_owned(),
        ),
        ratio("a token as the ratio", "traceidratio", token()),
    ]
}

#[tokio::test]
async fn a_setting_that_is_not_supported_is_named_once() {
    let secret = token();
    let dir = workspace();

    for case in unsupported_cases(&secret) {
        let mut env = vec![(case.variable, case.value.clone())];
        env.extend(
            case.sampler
                .map(|name| ("OTEL_TRACES_SAMPLER", name.to_owned())),
        );
        let logs = started(
            case.name,
            dir.path(),
            "{otlpEndpoint: \"http://127.0.0.1:1\"}",
            &env,
        )
        .await;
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
        assert_eq!(got, [want], "{}: {logs}", case.name);
        assert!(!logs.contains(&secret), "{}: {logs}", case.name);
    }
}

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
    let logs = started(
        "supported",
        dir.path(),
        "{otlpEndpoint: \"http://127.0.0.1:1\"}",
        &env,
    )
    .await;
    assert!(!logs.contains("unsupported "), "{logs}");
}

/// The sampler variables are told in the start line, so only known words and numbers are written there.
#[tokio::test]
async fn a_sampler_setting_is_never_told_as_it_is_written() {
    struct Case {
        name: &'static str,
        env: Vec<(&'static str, String)>,
        told: &'static str,
    }
    let cases = [
        Case {
            name: "a token as the sampler",
            env: vec![("OTEL_TRACES_SAMPLER", token())],
            told: "traces.sampler_configured=\"not a known value\"",
        },
        Case {
            name: "a token as the ratio",
            env: vec![
                ("OTEL_TRACES_SAMPLER", "traceidratio".to_owned()),
                ("OTEL_TRACES_SAMPLER_ARG", token()),
            ],
            told: "traces.sampler_configured=\"traceidratio(not a known value)\"",
        },
    ];
    let dir = workspace();

    for case in cases {
        let logs = started(
            case.name,
            dir.path(),
            "{otlpEndpoint: \"http://127.0.0.1:1\"}",
            &case.env,
        )
        .await;
        assert!(logs.contains(case.told), "{}: {logs}", case.name);
        assert!(!logs.contains(&token()), "{}: {logs}", case.name);
    }
}
