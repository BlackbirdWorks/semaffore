//! `/info` `openTelemetry` against what the Go relay answered for the same settings (recorded from a real run of it):
//! the same field names, types and omissions, and the same values. The one value that differs is `propagators`: this
//! relay sends `traceparent` and `tracestate` and no baggage, and says so.
#![cfg(test)]

use semaffore::describe::describe;
use semaffore_config::Bootstrap;

#[test]
fn open_telemetry_is_described_as_semaphore_describes_it() {
    struct Case {
        name: &'static str,
        tracing: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "the file sets endpoint, service and sampler",
            tracing: "tracing: {otlpEndpoint: \"http://127.0.0.1:1/x?token=zz\", serviceName: svc, sampler: traceidratio}",
            env: &[("OTEL_TRACES_SAMPLER_ARG", "0.5")],
            want: include_str!("fixtures/info_otel_bootstrap.json"),
        },
        Case {
            name: "the environment sets endpoint and service",
            tracing: "tracing: {}",
            env: &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
                ("OTEL_SERVICE_NAME", "envsvc"),
            ],
            want: include_str!("fixtures/info_otel_environment.json"),
        },
        Case {
            name: "nothing is configured",
            tracing: "tracing: {}",
            env: &[],
            want: include_str!("fixtures/info_otel_off.json"),
        },
    ];
    for case in cases {
        let yaml = format!(
            "version: 2\nconnections:\n  c: {{type: file, path: x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  {}\n",
            case.tracing
        );
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let tracing = bootstrap.observability.tracing.as_ref();
        let getenv = |name: &str| {
            case.env
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        };
        let on = (
            semaffore_otel::signal_on(
                tracing,
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "OTEL_TRACES_EXPORTER",
            ) || !case.env.is_empty(),
            !case.env.is_empty() || case.tracing.contains("otlpEndpoint"),
        );
        let got = serde_json::to_value(describe(tracing, on, &getenv)).unwrap();
        let mut want: serde_json::Value = serde_json::from_str(case.want).unwrap();
        if let Some(propagators) = want.get_mut("propagators") {
            *propagators = serde_json::json!(["traceparent", "tracestate"]);
        }
        assert_eq!(got, want, "{}", case.name);
    }
}
