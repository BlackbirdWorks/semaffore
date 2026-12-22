//! `Variables` holds collector URLs that can carry credentials: its `Debug` shows names only.

#![cfg(test)]

use semaffore_otel::Variables;

#[test]
fn debug_shows_the_names_and_never_a_value() {
    struct Case {
        name: &'static str,
        input: &'static [&'static str],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "no variable is set",
            input: &[],
            want: "{}",
        },
        Case {
            name: "an endpoint",
            input: &["OTEL_EXPORTER_OTLP_ENDPOINT"],
            want: r#"{"OTEL_EXPORTER_OTLP_ENDPOINT"}"#,
        },
        Case {
            name: "two endpoints",
            input: &[
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            ],
            want: r#"{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"}"#,
        },
        Case {
            name: "a certificate path",
            input: &["OTEL_EXPORTER_OTLP_CERTIFICATE"],
            want: r#"{"OTEL_EXPORTER_OTLP_CERTIFICATE"}"#,
        },
    ];
    for case in cases {
        let variables = Variables::read(|name| {
            case.input
                .contains(&name)
                .then(|| "https://marker.invalid:4318".to_owned())
        });
        assert_eq!(format!("{variables:?}"), case.want, "{}", case.name);
    }
}
