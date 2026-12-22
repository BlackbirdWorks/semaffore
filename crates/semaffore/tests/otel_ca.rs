//! `OTEL_EXPORTER_OTLP_CERTIFICATE` is read from the injected `Variables` rather than the process environment.
#![cfg(test)]

use std::net::TcpListener;

use semaffore::app::{RunError, run_with};
use semaffore::wire::WireError;
use semaffore_config::Overrides;
use semaffore_otel::Variables;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn otel_ca_certificate_is_read_from_variables() {
    struct Case {
        name: &'static str,
        path: String,
        want: &'static str,
    }

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    let bad_pem = dir.path().join("bad.pem");
    // reqwest with rustls parses PEM inside ClientBuilder::build and ignores input without a certificate block.
    std::fs::write(
        &bad_pem,
        "-----BEGIN CERTIFICATE-----\nnot-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    // Hold the listener port so a regression that skips telemetry errors fails fast on bind.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = taken.local_addr().unwrap().to_string();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nobservability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"{busy}\"}}\n",
            dir.path().display()
        ),
    )
    .unwrap();

    let cases = [
        Case {
            name: "missing certificate file",
            path: dir.path().join("missing.pem").display().to_string(),
            want: "OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read",
        },
        Case {
            name: "malformed PEM certificate",
            path: bad_pem.display().to_string(),
            want: "building the OTLP exporter: building the HTTP client failed",
        },
    ];

    for case in cases {
        let variables = Variables::read(|name| {
            (name == "OTEL_EXPORTER_OTLP_CERTIFICATE").then(|| case.path.clone())
        });
        let result = Box::pin(run_with(
            &config,
            &Overrides::default(),
            &variables,
            std::sync::Arc::new(|_: &str| None),
        ))
        .await;
        let Err(RunError::Wire(WireError::Telemetry(message))) = result else {
            panic!(
                "{}: expected WireError::Telemetry, got {result:?}",
                case.name
            );
        };
        assert_eq!(message, case.want, "{}", case.name);
    }

    drop(taken);
}
