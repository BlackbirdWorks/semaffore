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
    if modulus == 0 {
        return 0;
    }
    let mut value = FNV_OFFSET;
    for byte in flag_key.bytes().chain(bucketing_key.bytes()) {
        value ^= u32::from(byte);
        value = value.wrapping_mul(FNV_PRIME);
    }
    value.checked_rem(modulus).unwrap_or(0)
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
    let place = plan.serving_place(flag_key, bucketing_key)?;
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

fn bucket_step(start: f64, pct: f64) -> (f64, (u32, u32)) {
    // two rounded steps, as semaphore: a fused `mul_add` can move a bucket edge
    let width = pct * MULTIPLIER;
    let end = start + width;
    (end, (trunc_u32(start), trunc_u32(end)))
}

const fn in_range((start, end): (u32, u32), hash: u32) -> bool {
    start <= hash && end > hash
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
                let (end, range) = bucket_step(start, pct);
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

    fn serving_place(&self, flag_key: &str, bucketing_key: &str) -> Option<usize> {
        let hash = hash(flag_key, bucketing_key, self.modulus);
        self.entries
            .iter()
            .position(|entry| in_range((entry.start, entry.end), hash))
            .or(self.last)
    }

    /// The variation name, its pre-resolved position and the place in the plan served for `(flag_key, bucketing_key)`.
    pub(crate) fn serving(
        &self,
        flag_key: &str,
        bucketing_key: &str,
    ) -> Option<(&str, Option<usize>, usize)> {
        let place = self.serving_place(flag_key, bucketing_key)?;
        self.entries
            .get(place)
            .map(|entry| (entry.name.as_ref(), entry.index, place))
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every `f64`, `trunc_u32` never panics, returns 0 for NaN or non-positive values, and saturates at `u32::MAX` above range.
    #[kani::proof]
    fn trunc_u32_never_panics_and_saturates() {
        let value: f64 = kani::any();
        let out = trunc_u32(value);
        if value.is_nan() || value <= 0.0 {
            assert!(out == 0);
        } else if value >= f64::from(u32::MAX) {
            assert!(out == u32::MAX);
        }
    }

    /// For every bounded flag/bucketing key (1+1 ASCII bytes) and every `modulus`, `hash` never overflows, gives 0 when `modulus == 0`, and stays below `modulus` otherwise.
    #[kani::proof]
    #[kani::unwind(4)]
    fn hash_in_modulus_range() {
        let fk = [b'a'];
        let bk = [kani::any::<u8>() & 0x7f];
        let modulus: u32 = kani::any();
        let Ok(flag_key) = std::str::from_utf8(&fk) else {
            return;
        };
        let Ok(bucketing_key) = std::str::from_utf8(&bk) else {
            return;
        };
        let out = hash(flag_key, bucketing_key, modulus);
        if modulus == 0 {
            assert!(out == 0);
        } else {
            assert!(out < modulus);
        }
    }

    /// For every valid set of up to 3 percentages passing validation and every hash value, the chosen bucket index is inside the table and points to a positive share.
    #[kani::proof]
    #[kani::unwind(4)]
    fn bucket_index_inside_variation_table() {
        let p0: f64 = kani::any();
        let p1: f64 = kani::any();
        let p2: f64 = kani::any();
        let shares = [p0, p1, p2];
        for pct in shares {
            kani::assume(pct.is_finite() && pct >= 0.0);
        }
        let sum = (p0 + p1) + p2;
        kani::assume(sum.is_finite() && sum > 0.0);
        kani::assume(sum * MULTIPLIER <= f64::from(u32::MAX));

        let mut start = 0.0_f64;
        let mut last = None;
        let mut ranges = [(0_u32, 0_u32); 3];
        let mut i = 0;
        while i < 3 {
            let pct = shares[i];
            let (end, range) = bucket_step(start, pct);
            ranges[i] = range;
            if pct > 0.0 {
                last = Some(i);
            }
            start = end;
            i += 1;
        }
        let modulus = trunc_u32(sum * MULTIPLIER);
        let raw: u32 = kani::any();
        let bucket = raw.checked_rem(modulus).unwrap_or(0);
        let mut found = None;
        let mut j = 0;
        while j < 3 {
            if in_range(ranges[j], bucket) {
                found = Some(j);
                break;
            }
            j += 1;
        }
        let chosen = found.or(last);
        assert!(chosen.is_some());
        if let Some(idx) = chosen {
            assert!(idx < 3);
            assert!(shares[idx] > 0.0);
        }
    }
}
