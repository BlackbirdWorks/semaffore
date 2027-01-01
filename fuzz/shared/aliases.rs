//! Texts whose aliases cost the fuzz build more than libFuzzer gives one input.

use serde::de::IgnoredAny;
use serde_saphyr::{Error, Options};

/// Under a second for one read in the instrumented build.
const MAX_REPLAYED_EVENTS: usize = 20_000;

/// The bounds of the reader of `semaffore_config::yaml`, with a far smaller replay limit.
fn options() -> Options {
    serde_saphyr::options! {
        with_snippet: false,
        alias_limits: serde_saphyr::alias_limits! {
            max_total_replayed_events: MAX_REPLAYED_EVENTS,
        },
        budget: serde_saphyr::budget! {
            max_aliases: 200_000,
            max_merge_keys: 200_000,
            max_recorded_anchor_events: 100_000,
            enforce_alias_anchor_ratio: false,
        },
    }
}

/// `text` makes its aliases replay more than [`MAX_REPLAYED_EVENTS`] events. The relay bounds that work itself and
/// stays fast enough; `AddressSanitizer` makes it over 40 times slower, and a target reads its input several times.
#[must_use]
pub(crate) fn replay_much(text: &str) -> bool {
    // no alias, nothing to replay
    if !text.contains('*') {
        return false;
    }
    serde_saphyr::from_str_with_options::<IgnoredAny>(text, options())
        .err()
        .is_some_and(|error| {
            matches!(
                error.original_error(),
                Error::AliasReplayLimitExceeded { .. }
            )
        })
}
