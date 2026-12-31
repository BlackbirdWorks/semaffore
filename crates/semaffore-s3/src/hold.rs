//! The wait that S3 asks one connection for with `Retry-After` (semaphore `storekit.Hold`, `RetryAfterAt`).

use std::time::{Duration, SystemTime};

use jiff::{SignedDuration, Timestamp};
use semaffore_core::Asked;

/// The deadline of the wait, on the elapsed clock of the source.
#[derive(Debug, Default)]
pub(crate) struct Hold {
    until: Duration,
    /// The end as it is told, fixed when the wait is kept: worked out again at each look it can differ by a second
    /// from the last, and one wait would be warned of twice.
    told: Timestamp,
}

impl Hold {
    /// Keeps a wait of an answer that arrived at `arrived`: a later end extends it, an earlier one never shortens it.
    pub(crate) fn extend(&mut self, arrived: Duration, wait: Duration, wall: Timestamp) {
        let end = arrived.saturating_add(wait);
        if !wait.is_zero() && end > self.until {
            self.until = end;
            self.told = until(wall, wait);
        }
    }

    /// What is left of the wait at `now`; `None` when nothing is held.
    pub(crate) fn asked(&self, now: Duration) -> Option<Asked> {
        let left = self.until.checked_sub(now).filter(|left| !left.is_zero())?;
        Some(Asked {
            left,
            until: self.told,
        })
    }
}

/// Whether an answer is a throttling one: only such an answer holds the connection.
pub(crate) fn throttles(code: Option<&str>, status: Option<u16>) -> bool {
    matches!(status, Some(429 | 503))
        || matches!(
            code,
            Some("SlowDown" | "Throttling" | "ThrottlingException" | "RequestLimitExceeded")
        )
}

/// The wait of a `Retry-After` value, seconds or an HTTP date; zero for anything else. No upper limit.
pub(crate) fn wait_of(value: &str, now: Timestamp) -> Duration {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        // digits that do not fit are the longest wait
        return Duration::from_secs(value.parse().unwrap_or(u64::MAX));
    }
    httpdate::parse_http_date(value)
        .ok()
        .zip(SystemTime::try_from(now).ok())
        .and_then(|(date, now)| date.duration_since(now).ok())
        .unwrap_or_default()
}

/// The time at which a wait of `left` ends, in whole seconds as it is told: the end is cut to the second, not the two
/// parts of it, which would tell an end a second early.
fn until(now: Timestamp, left: Duration) -> Timestamp {
    SignedDuration::try_from(left)
        .ok()
        .and_then(|left| now.checked_add(left).ok())
        .and_then(|end| Timestamp::from_second(end.as_second()).ok())
        .unwrap_or(Timestamp::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use jiff::Timestamp;
    use rstest::rstest;

    use super::{Hold, wait_of};

    /// The end told for a wait that arrives half a second into a minute.
    #[rstest]
    #[case::a_date("Thu, 01 Jan 1970 00:01:00 GMT", 60)]
    #[case::seconds("59", 59)]
    fn the_end_told_is_cut_once(#[case] retry_after: &str, #[case] want: i64) {
        let wall = Timestamp::from_millisecond(500).unwrap();
        let mut hold = Hold::default();
        hold.extend(Duration::ZERO, wait_of(retry_after, wall), wall);
        let told = hold.asked(Duration::ZERO).map(|asked| asked.until);
        assert_eq!(told, Timestamp::from_second(want).ok());
    }
}
