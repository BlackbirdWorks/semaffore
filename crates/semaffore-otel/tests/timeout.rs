//! The export timeout follows `OTEL_EXPORTER_OTLP_TIMEOUT` and the variable of the signal, as the Go exporters read them.
#![cfg(test)]

use std::time::Duration;

use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, export_timeout};

#[test]
fn the_export_timeout_is_resolved_as_the_standard_variables_say() {
    struct Case {
        name: &'static str,
        signal: Option<&'static str>,
        general: Option<&'static str>,
        want: Duration,
    }
    let cases = [
        Case {
            name: "none set",
            signal: None,
            general: None,
            want: DEFAULT_EXPORT_TIMEOUT,
        },
        Case {
            name: "the general one",
            signal: None,
            general: Some("2500"),
            want: Duration::from_millis(2500),
        },
        Case {
            name: "the signal wins",
            signal: Some("300"),
            general: Some("2500"),
            want: Duration::from_millis(300),
        },
        Case {
            name: "unreadable signal value falls to the general one",
            signal: Some("3s"),
            general: Some("2500"),
            want: Duration::from_millis(2500),
        },
        Case {
            name: "nothing readable is the default",
            signal: Some("abc"),
            general: Some("-5"),
            want: DEFAULT_EXPORT_TIMEOUT,
        },
        Case {
            name: "zero is ignored",
            signal: Some("0"),
            general: None,
            want: DEFAULT_EXPORT_TIMEOUT,
        },
    ];
    for case in cases {
        assert_eq!(
            export_timeout(case.signal, case.general),
            case.want,
            "{}",
            case.name
        );
    }
}
