//! The factor of the time bounds of a test that starts the relay binary. A build instrumented by a sanitizer starts and
//! stops many times slower than a plain one, so the nightly jobs of those builds set `SEMAFFORE_TEST_SLOW`; the bounds
//! stay bounds, only longer. Read here, in the test harness only, never in the relay.

use std::time::Duration;

/// The factor from `SEMAFFORE_TEST_SLOW`: a whole number from 1; unset, empty, zero or not a number gives 1.
///
/// ```
/// assert!(semaffore_testhelpers::slow_factor() >= 1);
/// ```
#[must_use]
pub fn slow_factor() -> u32 {
    // the one read of the environment below `main`: a test binary has no `main` of ours to hand the value in
    slow_factor_from(|name| std::env::var(name).ok())
}

/// [`slow_factor`] with `var` giving the value of an environment variable.
///
/// ```
/// assert_eq!(semaffore_testhelpers::slow_factor_from(|_| Some("5".to_owned())), 5);
/// ```
#[must_use]
pub fn slow_factor_from(var: impl FnOnce(&str) -> Option<String>) -> u32 {
    factor_of(var("SEMAFFORE_TEST_SLOW").as_deref())
}

fn factor_of(value: Option<&str>) -> u32 {
    value
        .and_then(|value| value.trim().parse::<u32>().ok())
        .map_or(1, |factor| factor.max(1))
}

/// `bound` times [`slow_factor`].
///
/// ```
/// use std::time::Duration;
///
/// let bound = Duration::from_secs(5);
/// assert_eq!(
///     semaffore_testhelpers::scaled(bound),
///     bound * semaffore_testhelpers::slow_factor()
/// );
/// ```
#[must_use]
pub fn scaled(bound: Duration) -> Duration {
    times(bound, slow_factor())
}

const fn times(bound: Duration, factor: u32) -> Duration {
    bound.saturating_mul(factor)
}

// In the source: the environment of a test cannot be set, so the rules are reached through the private functions.
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{factor_of, times};

    #[test]
    fn the_factor_is_a_whole_number_from_one() {
        struct Case {
            name: &'static str,
            input: Option<&'static str>,
            want: u32,
        }
        let cases = [
            Case {
                name: "unset",
                input: None,
                want: 1,
            },
            Case {
                name: "empty",
                input: Some(""),
                want: 1,
            },
            Case {
                name: "not a number",
                input: Some("slow"),
                want: 1,
            },
            Case {
                name: "negative",
                input: Some("-2"),
                want: 1,
            },
            Case {
                name: "a fraction",
                input: Some("2.5"),
                want: 1,
            },
            Case {
                name: "zero",
                input: Some("0"),
                want: 1,
            },
            Case {
                name: "a factor",
                input: Some("5"),
                want: 5,
            },
            Case {
                name: "spaces around",
                input: Some(" 10\n"),
                want: 10,
            },
        ];
        for case in cases {
            assert_eq!(factor_of(case.input), case.want, "{}", case.name);
        }
    }

    #[test]
    fn a_bound_is_multiplied_and_saturates() {
        struct Case {
            name: &'static str,
            input: (Duration, u32),
            want: Duration,
        }
        let cases = [
            Case {
                name: "factor one",
                input: (Duration::from_secs(5), 1),
                want: Duration::from_secs(5),
            },
            Case {
                name: "a factor",
                input: (Duration::from_millis(1500), 10),
                want: Duration::from_secs(15),
            },
            Case {
                name: "past the largest duration",
                input: (Duration::MAX, 2),
                want: Duration::MAX,
            },
        ];
        for case in cases {
            let (bound, factor) = case.input;
            assert_eq!(times(bound, factor), case.want, "{}", case.name);
        }
    }
}
