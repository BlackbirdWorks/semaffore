//! The bucketing hash and the percentage arithmetic (port of `evalcore/hash.go` and `flagdef/percentage_plan.go`).

use num_traits::ToPrimitive;
use semaffore_config::Variations;
use std::collections::BTreeMap;

const FNV_OFFSET: u32 = 2_166_136_261;
const FNV_PRIME: u32 = 16_777_619;

/// Buckets per percent point: percentages are scaled by 1000.
pub const MULTIPLIER: f64 = 1000.0;

/// FNV-1a (32 bit) prefix over the flag key, to be finished with [`hash_from`].
pub(crate) fn fnv1a_prefix(flag_key: &str) -> u32 {
    let mut value = FNV_OFFSET;
    for byte in flag_key.bytes() {
        value ^= u32::from(byte);
        value = value.wrapping_mul(FNV_PRIME);
    }
    value
}

/// Finish an FNV-1a (32 bit) hash from `prefix` over the bucketing key, modulo `modulus` (0 gives 0).
pub(crate) fn hash_from(prefix: u32, bucketing_key: &str, modulus: u32) -> u32 {
    if modulus == 0 {
        return 0;
    }
    let mut value = prefix;
    for byte in bucketing_key.bytes() {
        value ^= u32::from(byte);
        value = value.wrapping_mul(FNV_PRIME);
    }
    value.checked_rem(modulus).unwrap_or(0)
}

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
    hash_from(fnv1a_prefix(flag_key), bucketing_key, modulus)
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
    if percentages.is_empty() {
        return None;
    }
    let sum: f64 = percentages.values().rev().copied().sum();
    let bucket = hash(flag_key, bucketing_key, trunc_u32(sum * MULTIPLIER));
    let mut start = 0.0_f64;
    let mut last = None;
    for (name, &pct) in percentages.iter().rev() {
        // two rounded steps, as semaphore: a fused `mul_add` can move a bucket edge
        let width = pct * MULTIPLIER;
        let end = start + width;
        if trunc_u32(start) <= bucket && trunc_u32(end) > bucket {
            return Some(name.as_str());
        }
        if pct > 0.0 {
            last = Some(name.as_str());
        }
        start = end;
    }
    last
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

/// The modulus of a plan: the shares, given in walk order, summed and cut once.
#[inline]
fn modulus_of(shares: impl Iterator<Item = f64>) -> u32 {
    let mut sum = 0.0_f64;
    for pct in shares {
        sum += pct;
    }
    trunc_u32(sum * MULTIPLIER)
}

/// What the walk over the shares carries from one name to the next.
#[derive(Default)]
struct Walk {
    start: f64,
    /// The place of the last name with a share above zero.
    last: Option<usize>,
}

impl Walk {
    /// The bucket range of the name at `place`.
    #[inline]
    fn take(&mut self, place: usize, pct: f64) -> (u32, u32) {
        let (end, range) = bucket_step(self.start, pct);
        if pct > 0.0 {
            self.last = Some(place);
        }
        self.start = end;
        range
    }
}

/// The place of the first range that holds `hash`, else `last`.
#[inline]
fn place_of(
    mut ranges: impl Iterator<Item = (u32, u32)>,
    hash: u32,
    last: Option<usize>,
) -> Option<usize> {
    ranges.position(|range| in_range(range, hash)).or(last)
}

impl PercentagePlan {
    pub(crate) fn new<'a>(
        percentages: impl DoubleEndedIterator<Item = (&'a str, f64)> + ExactSizeIterator + Clone,
        variations: Option<&Variations>,
    ) -> Self {
        let modulus = modulus_of(percentages.clone().rev().map(|(_, pct)| pct));
        let mut walk = Walk::default();
        let entries = percentages
            .rev()
            .enumerate()
            .map(|(place, (name, pct))| {
                let (start, end) = walk.take(place, pct);
                let index = variations.and_then(|v| v.position(name));
                PercentageEntry {
                    start,
                    end,
                    name: name.into(),
                    index,
                }
            })
            .collect();
        Self {
            modulus,
            entries,
            last: walk.last,
        }
    }

    fn serving_place(&self, flag_key_hash: u32, bucketing_key: &str) -> Option<usize> {
        let hash = hash_from(flag_key_hash, bucketing_key, self.modulus);
        let ranges = self.entries.iter().map(|entry| (entry.start, entry.end));
        place_of(ranges, hash, self.last)
    }

    /// The variation name, its pre-resolved position and the place in the plan served for `(flag_key_hash, bucketing_key)`.
    pub(crate) fn serving(
        &self,
        flag_key_hash: u32,
        bucketing_key: &str,
    ) -> Option<(&str, Option<usize>, usize)> {
        let place = self.serving_place(flag_key_hash, bucketing_key)?;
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

    /// For the flag key `a`, every one-byte ASCII bucketing key and every `modulus`, `hash` never overflows, gives 0 when `modulus == 0`, and stays below `modulus` otherwise.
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

        let mut walk = Walk::default();
        let mut ranges = [(0_u32, 0_u32); 3];
        let mut i = 0;
        while i < 3 {
            ranges[i] = walk.take(i, shares[i]);
            i += 1;
        }
        let modulus = modulus_of(shares.into_iter());
        let raw: u32 = kani::any();
        let bucket = raw.checked_rem(modulus).unwrap_or(0);
        let chosen = place_of(ranges.into_iter(), bucket, walk.last);
        assert!(chosen.is_some());
        if let Some(idx) = chosen {
            assert!(idx < 3);
            assert!(shares[idx] > 0.0);
        }
    }
}
