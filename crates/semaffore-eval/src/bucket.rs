//! The bucketing hash and the percentage arithmetic (port of `evalcore/hash.go` and `flagdef/percentage_plan.go`).

use num_traits::ToPrimitive;
use semaffore_config::Variations;
use std::collections::BTreeMap;

const FNV_OFFSET: u32 = 2_166_136_261;
const FNV_PRIME: u32 = 16_777_619;

/// Buckets per percent point: percentages are scaled by 1000.
pub const MULTIPLIER: f64 = 1000.0;

/// FNV-1a (32 bit) over the flag key then the bucketing key, modulo `modulus` (0 gives 0).
///
/// # Examples
///
/// ```
/// use semaffore_eval::bucket::hash;
///
/// assert!(hash("flag-a", "user-1", 100) < 100);
/// assert_eq!(hash("flag-a", "user-1", 0), 0);
/// ```
#[must_use]
pub fn hash(flag_key: &str, bucketing_key: &str, modulus: u32) -> u32 {
    fold(fold(FNV_OFFSET, flag_key), bucketing_key)
        .checked_rem(modulus)
        .unwrap_or(0)
}

/// The FNV-1a (32 bit) state after `text`, from `state`.
fn fold(mut state: u32, text: &str) -> u32 {
    for byte in text.bytes() {
        state ^= u32::from(byte);
        state = state.wrapping_mul(FNV_PRIME);
    }
    state
}

/// The hash state of a flag key, made once when the flag is loaded.
///
/// With it an evaluation hashes the bucketing key alone. It holds its key: asked about another one it hashes that one,
/// so a bucket is always that of [`hash`].
///
/// # Examples
///
/// ```
/// use semaffore_eval::bucket::{KeyState, hash};
///
/// let state = KeyState::new("flag-a");
/// assert_eq!(state.hash("flag-a", "user-1", 100), hash("flag-a", "user-1", 100));
/// assert_eq!(state.hash("flag-b", "user-1", 100), hash("flag-b", "user-1", 100));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyState {
    key: Box<str>,
    state: u32,
}

impl KeyState {
    /// The state after `flag_key`.
    #[must_use]
    pub fn new(flag_key: &str) -> Self {
        Self {
            key: flag_key.into(),
            state: fold(FNV_OFFSET, flag_key),
        }
    }

    /// [`hash`] of `(flag_key, bucketing_key)`.
    #[must_use]
    pub fn hash(&self, flag_key: &str, bucketing_key: &str, modulus: u32) -> u32 {
        let start = if *self.key == *flag_key {
            self.state
        } else {
            fold(FNV_OFFSET, flag_key)
        };
        fold(start, bucketing_key).checked_rem(modulus).unwrap_or(0)
    }
}

/// A float cut to `u32` the way Go does for in-range values; NaN and negative values give 0, large values and
/// positive infinity saturate at `u32::MAX`.
#[must_use]
pub fn trunc_u32(value: f64) -> u32 {
    let saturated = if value > 0.0 { u32::MAX } else { 0 };
    value.to_u32().unwrap_or(saturated)
}

/// The variation of a percentage rollout: `None` when no variation has a share.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use semaffore_eval::bucket::percentage_variation;
///
/// let shares = BTreeMap::from([("off".to_owned(), 0.0), ("on".to_owned(), 100.0)]);
/// assert_eq!(percentage_variation(&shares, "flag-a", "user-1"), Some("on"));
/// assert_eq!(percentage_variation(&BTreeMap::new(), "flag-a", "user-1"), None);
/// ```
#[must_use]
pub fn percentage_variation<'a>(
    percentages: &'a BTreeMap<String, f64>,
    flag_key: &str,
    bucketing_key: &str,
) -> Option<&'a str> {
    let shares = percentages.iter().map(|(name, pct)| (name.as_str(), *pct));
    let plan = PercentagePlan::new(shares, None);
    let place = plan.serving_place((flag_key, None), bucketing_key)?;
    percentages.keys().rev().nth(place).map(String::as_str)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PercentageEntry {
    start: u32,
    end: u32,
    name: Box<str>,
    index: Option<usize>,
}

/// The buckets of a percentage rollout, summed and cut once (semaphore `flagdef/percentage_plan.go`). The places are
/// those of the names walked last to first, as semaphore does. Each entry stores the bucket range, variation name, and
/// pre-resolved position in the flag's [`Variations`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PercentagePlan {
    modulus: u32,
    entries: Box<[PercentageEntry]>,
    /// The place of the last name with a share above zero.
    last: Option<usize>,
}

impl PercentagePlan {
    pub(crate) fn new<'a>(
        percentages: impl DoubleEndedIterator<Item = (&'a str, f64)> + ExactSizeIterator + Clone,
        variations: Option<&Variations>,
    ) -> Self {
        let mut sum = 0.0_f64;
        for (_, pct) in percentages.clone().rev() {
            sum += pct;
        }
        let mut start = 0.0_f64;
        let mut last = None;
        let entries = percentages
            .rev()
            .enumerate()
            .map(|(place, (name, pct))| {
                // two rounded steps, as semaphore: a fused `mul_add` can move a bucket edge
                let width = pct * MULTIPLIER;
                let end = start + width;
                let range = (trunc_u32(start), trunc_u32(end));
                if pct > 0.0 {
                    last = Some(place);
                }
                start = end;
                let index = variations.and_then(|v| v.position(name));
                PercentageEntry {
                    start: range.0,
                    end: range.1,
                    name: name.into(),
                    index,
                }
            })
            .collect();
        Self {
            modulus: trunc_u32(sum * MULTIPLIER),
            entries,
            last,
        }
    }

    fn serving_place(
        &self,
        (flag_key, state): (&str, Option<&KeyState>),
        bucketing_key: &str,
    ) -> Option<usize> {
        let hash = state.map_or_else(
            || hash(flag_key, bucketing_key, self.modulus),
            |state| state.hash(flag_key, bucketing_key, self.modulus),
        );
        self.entries
            .iter()
            .position(|entry| entry.start <= hash && entry.end > hash)
            .or(self.last)
    }

    /// The variation name, its pre-resolved position and the place in the plan served for `(flag_key, bucketing_key)`.
    /// `state` is the held state of the flag key, if any.
    pub(crate) fn serving(
        &self,
        flag: (&str, Option<&KeyState>),
        bucketing_key: &str,
    ) -> Option<(&str, Option<usize>, usize)> {
        let place = self.serving_place(flag, bucketing_key)?;
        self.entries
            .get(place)
            .map(|entry| (entry.name.as_ref(), entry.index, place))
    }
}
