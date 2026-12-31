//! Embedded fixtures shared by tests across workspace crates.

/// A minimal flag file defining one flag `f` with variation `a: 1`.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::SINGLE_FLAG.contains("defaultRule: {variation: a}"));
/// ```
pub const SINGLE_FLAG: &str = include_str!("../fixtures/single_flag.yaml");

/// A segments block with one lookup segment `s` on connection `c` and `lru.hold` disabled.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::SEGMENTS_LOOKUP_NO_HOLD.contains("hold: false"));
/// ```
pub const SEGMENTS_LOOKUP_NO_HOLD: &str = include_str!("../fixtures/segments_lookup_no_hold.yaml");

/// A segments block with one lookup segment `beta` on connection `v`.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::SEGMENTS_BETA_LOOKUP.contains("name: beta"));
/// ```
pub const SEGMENTS_BETA_LOOKUP: &str = include_str!("../fixtures/segments_beta_lookup.yaml");

/// A complete empty `Segments` document (`apiVersion: semaphore/v1`).
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::SEGMENTS_EMPTY.contains("segments: []"));
/// ```
pub const SEGMENTS_EMPTY: &str = include_str!("../fixtures/segments_empty.yaml");

/// A flag file with unknown keys at flag, default rule, and targeting rule levels.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::UNKNOWN_FIELDS_FLAG.contains("bogusFlag: 1"));
/// ```
pub const UNKNOWN_FIELDS_FLAG: &str = include_str!("../fixtures/unknown_fields_flag.yaml");

/// The property names of the models of `/info` in semaphore's `openapi.json`, `ConfigInfo` and `FlagSourceInfo`.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::golden_info_model().contains("ConfigInfo"));
/// ```
#[must_use]
pub const fn golden_info_model() -> &'static str {
    include_str!("../fixtures/golden/info_model.json")
}

/// The flag file that semaphore's engine evaluated for [`golden_eval_rows`].
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::golden_eval_flags().contains("defaultRule"));
/// ```
#[must_use]
pub const fn golden_eval_flags() -> &'static str {
    include_str!("../fixtures/golden/eval/flags.yaml")
}

/// The contexts of [`golden_eval_rows`], one JSON object a line.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::golden_eval_contexts().lines().count() > 1);
/// ```
#[must_use]
pub const fn golden_eval_contexts() -> &'static str {
    include_str!("../fixtures/golden/eval/contexts.jsonl")
}

/// What semaphore's engine answered, one JSON object a line.
///
/// ```
/// assert!(semaffore_testhelpers::fixtures::golden_eval_rows().lines().count() > 1000);
/// ```
#[must_use]
pub const fn golden_eval_rows() -> &'static str {
    include_str!("../fixtures/golden/eval/eval.jsonl")
}
