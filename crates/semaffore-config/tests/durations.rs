//! Durations, read as Go's `time.ParseDuration` reads them. The wanted nanoseconds are what that function gave.

use semaffore_config::{Duration, ScalarError};

#[test]
fn a_duration_reads_as_go_reads_it() {
    struct Case {
        name: &'static str,
        text: &'static str,
        want: Result<u128, ScalarError>,
    }
    const REFUSED: Result<u128, ScalarError> = Err(ScalarError::Duration);
    let cases = [
        Case {
            name: "small unit first",
            text: "30s1m",
            want: Ok(90_000_000_000),
        },
        Case {
            name: "a part below a nanosecond is cut",
            text: "1.0000000019s",
            want: Ok(1_000_000_001),
        },
        Case {
            name: "the largest duration",
            text: "9223372036854775807ns",
            want: Ok(9_223_372_036_854_775_807),
        },
        Case {
            name: "one past the largest",
            text: "9223372036854775808ns",
            want: REFUSED,
        },
        Case {
            name: "past the largest in hours",
            text: "4000000h",
            want: REFUSED,
        },
        Case {
            name: "zero",
            text: "0s",
            want: REFUSED,
        },
        Case {
            name: "no unit",
            text: "30",
            want: REFUSED,
        },
    ];
    for case in cases {
        let got = case
            .text
            .parse::<Duration>()
            .map(|duration| duration.get().as_nanos());
        assert_eq!(got, case.want, "{}", case.name);
    }
}
