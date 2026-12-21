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
    std::env::var("SEMAFFORE_TEST_SLOW")
        .ok()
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
    bound.saturating_mul(slow_factor())
}
