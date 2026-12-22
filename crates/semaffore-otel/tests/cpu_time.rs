//! Tests for CPU time counter parsing (`procfs`) and 64-bit tick conversion.
#![cfg(test)]

use semaffore_otel::{parse_cpu_seconds, ticks_to_f64};

/// Build a valid 52-field Linux `/proc/self/stat` line with the given command name and CPU ticks.
fn stat_line(comm: &str, utime: u64, stime: u64) -> String {
    // Fields after `) state`: ppid..cmajflt (10 fields), utime, stime, then 37 trailing fields.
    let prefix = "1 1 1 0 -1 0 0 0 0 0";
    let tail = ["0"; 37].join(" ");
    format!("1234 ({comm}) S {prefix} {utime} {stime} {tail}")
}

#[test]
fn ticks_to_f64_converts_64_bit_counters_in_two_halves() {
    struct Case {
        name: &'static str,
        input: u64,
        want: f64,
    }
    let cases = [
        Case {
            name: "zero",
            input: 0,
            want: 0.0,
        },
        Case {
            name: "one",
            input: 1,
            want: 1.0,
        },
        Case {
            name: "hundred",
            input: 100,
            want: 100.0,
        },
        Case {
            name: "u32 max",
            input: u64::from(u32::MAX),
            want: 4_294_967_295.0,
        },
        Case {
            name: "high bit set",
            input: 1_u64 << 32,
            want: 4_294_967_296.0,
        },
        Case {
            name: "high and low halves",
            input: (1_u64 << 32) | 0x01f4,
            want: 4_294_967_796.0,
        },
        Case {
            name: "multiple high bits and low bits",
            input: (3_u64 << 32) | 0x002a,
            want: 12_884_901_930.0,
        },
    ];
    for case in cases {
        assert_eq!(
            ticks_to_f64(case.input).to_bits(),
            case.want.to_bits(),
            "{}",
            case.name
        );
    }
}

struct CpuCase {
    name: &'static str,
    text: String,
    hz: u64,
    want: Option<(f64, f64)>,
}

fn cpu_cases() -> Vec<CpuCase> {
    let high_user = (1_u64 << 32) + 200;
    let high_sys = (2_u64 << 32) + 400;
    vec![
        CpuCase {
            name: "plain command at 100 Hz",
            text: stat_line("semaffore", 150, 25),
            hz: 100,
            want: Some((1.5, 0.25)),
        },
        CpuCase {
            name: "command with spaces at 100 Hz",
            text: stat_line("my relay worker", 300, 75),
            hz: 100,
            want: Some((3.0, 0.75)),
        },
        CpuCase {
            name: "command with spaces and nested closing parens",
            text: stat_line("relay (v2) worker) extra", 450, 125),
            hz: 100,
            want: Some((4.5, 1.25)),
        },
        CpuCase {
            name: "250 Hz kernel tick rate",
            text: stat_line("semaffore", 500, 125),
            hz: 250,
            want: Some((2.0, 0.5)),
        },
        CpuCase {
            name: "1000 Hz kernel tick rate",
            text: stat_line("semaffore", 1250, 50),
            hz: 1000,
            want: Some((1.25, 0.05)),
        },
        CpuCase {
            name: "64-bit counters above u32 max",
            text: stat_line("semaffore", high_user, high_sys),
            hz: 100,
            want: Some((42_949_674.96, 85_899_349.92)),
        },
        CpuCase {
            name: "zero tick rate returns None",
            text: stat_line("semaffore", 150, 25),
            hz: 0,
            want: None,
        },
        CpuCase {
            name: "truncated stat text returns None",
            text: "1234 (semaffore) S 1 2".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "truncated at closing parenthesis",
            text: "42 (x)".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "truncated with trailing space after closing parenthesis",
            text: "42 (x) ".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "missing pid before opening parenthesis",
            text: "(x) S 1 1 1 0 -1 0 0 0 0 0 150 25".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "missing space before opening parenthesis",
            text: "42(x) S 1 1 1 0 -1 0 0 0 0 0 150 25".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "inverted parentheses",
            text: "42 )x( S 1 1 1 0 -1 0 0 0 0 0 150 25".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "missing space after closing parenthesis with multibyte suffix",
            text: "42 (x)é".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "multibyte char before opening parenthesis",
            text: "é(x) S 1".to_owned(),
            hz: 100,
            want: None,
        },
        CpuCase {
            name: "missing closing parenthesis",
            text: "42 (x S 1 1 1".to_owned(),
            hz: 100,
            want: None,
        },
    ]
}

#[test]
fn parse_cpu_seconds_handles_proc_stat_lines() {
    for case in cpu_cases() {
        let got = parse_cpu_seconds(&case.text, case.hz);
        match (got, case.want) {
            (Some((got_u, got_s)), Some((want_u, want_s))) => {
                assert!(
                    (got_u - want_u).abs() <= 1e-6 && (got_s - want_s).abs() <= 1e-6,
                    "{}: got {:?}, want {:?}",
                    case.name,
                    got,
                    case.want
                );
            }
            (got, want) => assert_eq!(got, want, "{}", case.name),
        }
    }
}

proptest::proptest! {
    #[test]
    fn parse_cpu_seconds_never_panics_on_arbitrary_input(
        text in ".*",
        framed in "[0-9 ()S\\té\\n]{0,64}",
        hz in proptest::prelude::any::<u64>(),
    ) {
        let got = parse_cpu_seconds(&text, hz);
        if hz == 0 {
            proptest::prop_assert_eq!(got, None);
        }
        let framed_got = parse_cpu_seconds(&framed, hz);
        if hz == 0 {
            proptest::prop_assert_eq!(framed_got, None);
        }
    }
}
