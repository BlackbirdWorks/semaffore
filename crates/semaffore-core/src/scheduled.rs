//! The changes that time makes, with no change of any file: a scheduled step that became due, or an experimentation
//! window that opened or closed. Port of semaphore `flagruntime/schedule.go`.
//!
//! A [`Schedule`] is ticked by one task. Each tick looks only at the flags that have dates, and costs one search for a
//! flag set with no date since the tick before.

use std::sync::OnceLock;
use std::time::Duration;

use jiff::Timestamp;
use radix_fmt::radix_36;
use semaffore_eval::schedule::{boundaries, depends_on_date};

use crate::state::{FlagSetState, Registry};

/// How often the relay looks at the clock (semaphore `scheduleTick`).
pub const SCHEDULE_TICK: Duration = Duration::from_secs(1);

const NANOS: i128 = 1_000_000_000;

/// The dated flags of a flag set, found once. A copy of a flag set, which may be changed, has none.
#[derive(Debug, Default)]
pub(crate) struct Dates(OnceLock<Dated>);

#[derive(Debug, Default)]
pub(crate) struct Dated {
    /// The keys of the flags that have dates.
    pub(crate) keys: Box<[String]>,
    /// Their dates in nanoseconds since the epoch, in order, each once.
    bounds: Box<[i128]>,
}

impl Clone for Dates {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for Dates {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl FlagSetState {
    pub(crate) fn dated(&self) -> &Dated {
        self.dates.0.get_or_init(|| {
            let dated = self
                .flags
                .iter()
                .filter(|(_, flag)| depends_on_date(flag.flag()));
            let mut bounds: Vec<i128> = dated
                .clone()
                .flat_map(|(_, flag)| boundaries(flag.flag()))
                .collect();
            bounds.sort_unstable();
            bounds.dedup();
            Dated {
                keys: dated.map(|(key, _)| key.clone()).collect(),
                bounds: bounds.into(),
            }
        })
    }

    /// Whether a date of the flag set lies in `[from, to]`.
    pub(crate) fn due_in(&self, from: i128, to: i128) -> bool {
        let bounds = &self.dated().bounds;
        let first = bounds.partition_point(|date| *date < from);
        bounds.get(first).is_some_and(|date| *date <= to)
    }

    /// The text of the latest date of the flag set that is not after `at`; none when no date has passed (semaphore
    /// `FlagSet.Stamp`). It depends on the content and the time alone, so every replica gives the same.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::state::{FlagSetState, Snapshot};
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Default::default(),
    /// );
    /// assert_eq!(set.stamp(jiff::Timestamp::MAX), None);
    /// ```
    #[must_use]
    pub fn stamp(&self, at: Timestamp) -> Option<String> {
        self.last_date(at).map(stamp_of)
    }

    /// The date of [`Self::stamp`] in nanoseconds since the epoch, which orders two stamps of one publication.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::state::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Default::default(),
    /// );
    /// assert_eq!(set.last_date(jiff::Timestamp::MAX), None);
    /// ```
    #[must_use]
    pub fn last_date(&self, at: Timestamp) -> Option<i128> {
        let bounds = &self.dated().bounds;
        let passed = bounds.partition_point(|date| *date <= at.as_nanosecond());
        let last = passed.checked_sub(1).and_then(|last| bounds.get(last));
        last.copied()
    }
}

/// The text of a date: its nanoseconds since the epoch in base 36; outside 64 bits, its seconds and nanoseconds behind a
/// `~` (semaphore `stampOf`).
///
/// ```
/// use semaffore_core::scheduled::stamp_of;
///
/// assert_eq!(stamp_of(36), "10");
/// ```
#[must_use]
pub fn stamp_of(nanos: i128) -> String {
    if let Ok(count) = i64::try_from(nanos) {
        return base36(count);
    }
    let seconds = i64::try_from(nanos.div_euclid(NANOS)).unwrap_or(i64::MAX);
    let rest = i64::try_from(nanos.rem_euclid(NANOS)).unwrap_or(0);
    format!("~{}.{}", base36(seconds), base36(rest))
}

/// As Go's `strconv.FormatInt(number, 36)`: the crate alone writes a negative number as its two's complement.
fn base36(number: i64) -> String {
    let sign = if number < 0 { "-" } else { "" };
    format!("{sign}{}", radix_36(number.unsigned_abs()))
}

/// The ticks of one task: the time of the last one.
#[derive(Debug, Default)]
pub struct Schedule {
    last: Option<i128>,
}

impl Schedule {
    /// Tell the sink of `registry` what time changed since the tick before; the number of flag sets with a change. The
    /// first tick only records its time. A tick whose time is not after the last one does nothing and keeps that time,
    /// so a clock that moves back and forth tells a step once.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::scheduled::Schedule;
    /// use semaffore_core::state::Registry;
    ///
    /// let mut schedule = Schedule::default();
    /// assert_eq!(schedule.tick(&Registry::new(), jiff::Timestamp::UNIX_EPOCH), 0);
    /// ```
    pub fn tick(&mut self, registry: &Registry, now: Timestamp) -> usize {
        let now = now.as_nanosecond();
        let from = self.last;
        if from.is_some_and(|from| now <= from) {
            return 0;
        }
        self.last = Some(now);
        from.map_or(0, |from| registry.tell_dated(from, now))
    }
}
